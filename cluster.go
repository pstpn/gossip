package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	mrand "math/rand"
	"os"
	"os/exec"
	"sort"
	"time"
)

type process struct {
	cmd   *exec.Cmd
	input io.WriteCloser
	enc   *json.Encoder
}

type notification struct {
	event
	id  int
	err error
}

type cluster struct {
	workers []process
	events  chan notification
	closed  chan struct{}
}

func (c *cluster) read(id int, output io.ReadCloser) {
	defer output.Close()
	dec := json.NewDecoder(output)
	for {
		var e event
		err := dec.Decode(&e)
		select {
		case c.events <- notification{e, id, err}:
		case <-c.closed:
			return
		}
		if err != nil {
			return
		}
	}
}

func launch(count int) (*cluster, error) {
	path, err := os.Executable()
	if err != nil {
		return nil, err
	}
	c := &cluster{events: make(chan notification, count*3), closed: make(chan struct{})}
	for id := 0; id < count; id++ {
		cmd := exec.Command(path, "-worker", fmt.Sprint(id))
		cmd.Stderr = os.Stderr
		cmd.Env = append(os.Environ(), "GOMAXPROCS=1")
		in, err := cmd.StdinPipe()
		if err != nil {
			c.close()
			return nil, err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			in.Close()
			c.close()
			return nil, err
		}
		if err := cmd.Start(); err != nil {
			in.Close()
			out.Close()
			c.close()
			return nil, fmt.Errorf("start node %d: %w", id, err)
		}
		c.workers = append(c.workers, process{cmd, in, json.NewEncoder(in)})
		go c.read(id, out)
	}
	return c, nil
}

func (c *cluster) close() {
	close(c.closed)
	for _, p := range c.workers {
		p.input.Close()
	}
	for _, p := range c.workers {
		p.cmd.Wait()
	}
}

type Result struct {
	counters
	Alive, Reached, SourceSent int
	T95, T100                  float64
}

func (c *cluster) trial(config Config, protocol, message string, seed int64) (Result, error) {
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		return Result{}, err
	}
	r := runConfig{Config: config, Protocol: protocol, Seed: seed, Token: binary.BigEndian.Uint64(token[:])}
	expected := sha256.Sum256([]byte(message))
	res := Result{Alive: r.Nodes - r.Failed, T95: -1, T100: -1}
	ids := []int{0}
	// Failed nodes stay in the address book but have no open UDP socket.
	for _, k := range mrand.New(mrand.NewSource(seed)).Perm(r.Nodes - 1)[r.Failed:] {
		ids = append(ids, k+1)
	}
	for _, id := range ids {
		if id == 0 {
			r.Message = message
		} else {
			r.Message = ""
		}
		if err := c.workers[id].enc.Encode(r); err != nil {
			return res, err
		}
	}
	watchdog := time.NewTimer(15 * time.Second)
	defer watchdog.Stop()
	for range ids {
		select {
		case e := <-c.events:
			if e.err != nil || e.Kind != "ready" {
				return res, fmt.Errorf("node %d failed at ready: %v", e.id, e.err)
			}
		case <-watchdog.C:
			return res, fmt.Errorf("node readiness timeout")
		}
	}
	var display *monitor
	var refresh <-chan time.Time
	if r.Watch {
		display = newMonitor(r, ids)
		display.draw(0)
		ticker := time.NewTicker(120 * time.Millisecond)
		defer ticker.Stop()
		refresh = ticker.C
	}
	start := time.Now().Add(10 * time.Millisecond)
	for _, id := range ids {
		if err := c.workers[id].enc.Encode(start.UnixNano()); err != nil {
			return res, err
		}
	}
	times := []int64{0}
	seen := map[int]bool{0: true}
	timeout := time.After(time.Until(start.Add(r.Timeout)))
	stopping := false
	finished := 0
	for finished < len(ids) {
		if !stopping && (len(times) == len(ids) || !time.Now().Before(start.Add(r.Timeout))) {
			for _, id := range ids {
				if err := c.workers[id].enc.Encode("stop"); err != nil {
					return res, err
				}
			}
			stopping = true
			timeout = time.After(10 * time.Second)
		}
		select {
		case e := <-c.events:
			if e.err != nil {
				return res, fmt.Errorf("node %d: %w", e.id, e.err)
			}
			switch e.Kind {
			case "drop":
				display.drop(e.id)
			case "delivery":
				if e.Digest != expected || seen[e.id] {
					return res, fmt.Errorf("unexpected payload or duplicate from node %d", e.id)
				}
				seen[e.id] = true
				elapsed := e.At - start.UnixNano()
				if elapsed < 0 {
					return res, fmt.Errorf("node %d clock moved backwards", e.id)
				}
				if elapsed <= r.Timeout.Nanoseconds() {
					times = append(times, elapsed)
					if display != nil {
						display.deliver(e.From, e.id)
					}
				}
			case "done":
				finished++
				res.Sent += e.Stats.Sent
				res.Received += e.Stats.Received
				res.Dropped += e.Stats.Dropped
				res.Requests += e.Stats.Requests
				if e.id == 0 {
					res.SourceSent = e.Stats.Sent
				}
			default:
				return res, fmt.Errorf("unexpected event %s", e.Kind)
			}
		case <-refresh:
			display.draw(time.Since(start))
		case <-timeout:
			if stopping {
				return res, fmt.Errorf("node shutdown timeout")
			}
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	res.Reached = len(times)
	threshold := (95*res.Alive + 99) / 100
	if len(times) >= threshold {
		res.T95 = float64(times[threshold-1]) / 1e6
	}
	if res.Reached == res.Alive {
		res.T100 = float64(times[len(times)-1]) / 1e6
	}
	if display != nil {
		display.finish(res, time.Since(start))
	}
	return res, nil
}
