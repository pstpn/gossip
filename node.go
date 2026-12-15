package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/netip"
	"time"
)

const (
	request    byte = 1
	data       byte = 2
	header          = 9
	maxPayload      = 1200
)

type runConfig struct {
	Config
	Protocol string
	Seed     int64
	Token    uint64
	Message  string
}

type counters struct {
	Sent, Received, Dropped, Requests int
}

type event struct {
	Kind   string
	From   int
	At     int64
	Digest [32]byte
	Stats  counters
}

type packet struct {
	from  netip.AddrPort
	bytes []byte
	err   error
}

type node struct {
	runConfig
	id          int
	conn        *net.UDPConn
	peers, loss *rand.Rand
	stats       counters
	message     []byte
	pool        []int
}

func (n *node) frame(kind byte, payload string) []byte {
	buf := make([]byte, header+len(payload))
	binary.BigEndian.PutUint64(buf, n.Token)
	buf[8] = kind
	copy(buf[header:], payload)
	return buf
}

func (n *node) send(dst netip.AddrPort, buf []byte) error {
	if _, err := n.conn.WriteToUDPAddrPort(buf, dst); err != nil {
		return err
	}
	n.stats.Sent++
	if buf[8] == request {
		n.stats.Requests++
	}
	return nil
}

func (n *node) tick(first bool) error {
	if n.id == 0 && n.Isolate && !first {
		return nil
	}
	switch n.Protocol {
	case single, multi, broadcast:
		if n.id != 0 || (!first && n.Once) {
			return nil
		}
		switch n.Protocol {
		case single:
			for i := 1; i < n.Nodes; i++ {
				if err := n.send(n.peer(i), n.message); err != nil {
					return err
				}
			}
		case multi:
			for i := 0; i <= (n.Nodes-2)/n.Group; i++ {
				if err := n.send(n.groupAddr(i), n.message); err != nil {
					return err
				}
			}
		case broadcast:
			return n.send(n.broadcastAddr(), n.message)
		}
		return nil
	}
	if (n.Protocol == push && n.message == nil) || (n.Protocol == pull && n.message != nil) {
		return nil
	}
	buf := n.message
	if buf == nil {
		buf = n.frame(request, "")
	}
	// The pool remains a permutation of all other IDs between ticks.
	for i := 0; i < n.Fanout; i++ {
		j := i + n.peers.Intn(len(n.pool)-i)
		n.pool[i], n.pool[j] = n.pool[j], n.pool[i]
		if err := n.send(n.peer(n.pool[i]), buf); err != nil {
			return err
		}
	}
	return nil
}

func (n *node) accept(p packet, out *json.Encoder) error {
	if len(p.bytes) < header || binary.BigEndian.Uint64(p.bytes) != n.Token || !p.from.Addr().IsLoopback() {
		return nil
	}
	from := int(p.from.Port()) - n.Port
	if from < 0 || from >= n.Nodes || from == n.id {
		return nil
	}
	n.stats.Received++
	if n.loss.Float64() < n.Loss {
		n.stats.Dropped++
		if n.Watch {
			return out.Encode(event{Kind: "drop", From: from})
		}
		return nil
	}
	switch p.bytes[8] {
	case request:
		if n.message != nil && !(n.id == 0 && n.Isolate) && (n.Protocol == pull || n.Protocol == hybrid) {
			return n.send(p.from, n.message)
		}
	case data:
		if n.message == nil && len(p.bytes) > header {
			n.message = p.bytes
			return out.Encode(event{Kind: "delivery", From: from, At: time.Now().UnixNano(), Digest: sha256.Sum256(n.message[header:])})
		}
	}
	return nil
}

func (n *node) receive(in chan<- packet, done <-chan struct{}) {
	for {
		buf := make([]byte, header+maxPayload)
		size, from, err := n.conn.ReadFromUDPAddrPort(buf)
		select {
		case in <- packet{from, buf[:size], err}:
		case <-done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (n *node) serve(start time.Time, stop <-chan struct{}, out *json.Encoder) error {
	in := make(chan packet, 64)
	done := make(chan struct{})
	defer close(done)
	go n.receive(in, done)
	if n.id == 0 {
		n.message = n.frame(data, n.Message)
	}
	for i := 0; i < n.Nodes; i++ {
		if i != n.id {
			n.pool = append(n.pool, i)
		}
	}
	deadline := start.Add(n.Timeout)
	timer := time.NewTimer(time.Until(start))
	defer timer.Stop()
	first := true
	for {
		select {
		case <-stop:
			return nil
		case <-timer.C:
			if time.Now().Before(deadline) {
				if err := n.tick(first); err != nil {
					return err
				}
				first = false
				timer.Reset(n.Interval)
			}
		case p := <-in:
			if p.err != nil {
				return p.err
			}
			if time.Now().Before(deadline) {
				if err := n.accept(p, out); err != nil {
					return err
				}
			}
		}
	}
}

// The control pipe carries the payload only to node zero. Other workers can
// learn it exclusively through a UDP data frame.
func worker(id int, input io.Reader, output io.Writer) error {
	dec, out := json.NewDecoder(input), json.NewEncoder(output)
	for {
		var r runConfig
		if err := dec.Decode(&r); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		conn, err := r.listen(id)
		if err != nil {
			return fmt.Errorf("node %d listen: %w", id, err)
		}
		n := node{runConfig: r, id: id, conn: conn,
			peers: rand.New(rand.NewSource(r.Seed*1009 + int64(id))),
			loss:  rand.New(rand.NewSource(r.Seed*1009 + int64(id) + 1000003))}
		if err := out.Encode(event{Kind: "ready"}); err != nil {
			conn.Close()
			return err
		}
		var start int64
		if err := dec.Decode(&start); err != nil {
			conn.Close()
			return err
		}
		stop := make(chan struct{})
		result := make(chan error, 1)
		go func() { result <- n.serve(time.Unix(0, start), stop, out) }()
		var end string
		err = dec.Decode(&end)
		close(stop)
		serveErr := <-result
		conn.Close()
		if err != nil {
			return err
		}
		if serveErr != nil {
			return serveErr
		}
		if err := out.Encode(event{Kind: "done", Stats: n.stats}); err != nil {
			return err
		}
	}
}
