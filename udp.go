package main

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"runtime"
	"syscall"
)

var (
	loopback        = netip.MustParseAddr("127.0.0.1")
	subnetBroadcast = netip.MustParseAddr("127.255.255.255")
)

func (c Config) peer(id int) netip.AddrPort {
	return netip.AddrPortFrom(loopback, uint16(c.Port+id))
}

func (c Config) groupAddr(group int) netip.AddrPort {
	ip := netip.AddrFrom4([4]byte{239, 255, byte(group >> 8), byte(group)})
	return netip.AddrPortFrom(ip, uint16(c.Port+c.Nodes+group))
}

func (c Config) broadcastAddr() netip.AddrPort {
	return netip.AddrPortFrom(subnetBroadcast, uint16(c.Port+c.Nodes))
}

func reuse(_, _ string, raw syscall.RawConn) error {
	var err error
	if e := raw.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
	}); e != nil {
		return e
	}
	return err
}

func listenBroadcast(c Config) (*net.UDPConn, error) {
	lc := net.ListenConfig{Control: reuse}
	addr := netip.AddrPortFrom(netip.IPv4Unspecified(), c.broadcastAddr().Port())
	conn, err := lc.ListenPacket(context.Background(), "udp4", addr.String())
	if err != nil {
		return nil, err
	}
	return conn.(*net.UDPConn), nil
}

func multicastInterface() (*net.Interface, error) {
	name := "lo"
	if runtime.GOOS == "darwin" {
		name = "lo0"
	}
	return net.InterfaceByName(name)
}

func enableMulticast(conn *net.UDPConn) error {
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var sockErr error
	err = raw.Control(func(fd uintptr) {
		sockErr = syscall.SetsockoptInet4Addr(int(fd), syscall.IPPROTO_IP, syscall.IP_MULTICAST_IF, loopback.As4())
	})
	if err != nil {
		return err
	}
	return sockErr
}

func (r runConfig) listen(id int) (*net.UDPConn, error) {
	if id != 0 {
		switch r.Protocol {
		case multi:
			iface, err := multicastInterface()
			if err != nil {
				return nil, err
			}
			addr := r.groupAddr((id - 1) / r.Group)
			return net.ListenMulticastUDP("udp4", iface, net.UDPAddrFromAddrPort(addr))
		case broadcast:
			return listenBroadcast(r.Config)
		}
	}
	conn, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(r.peer(id)))
	if err != nil {
		return nil, err
	}
	if id == 0 && r.Protocol == multi {
		if err := enableMulticast(conn); err != nil {
			return nil, errors.Join(err, conn.Close())
		}
	}
	return conn, nil
}
