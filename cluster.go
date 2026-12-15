package main

import (
	cryptorand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"sync"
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
	readers sync.WaitGroup
}

func (c *cluster) read(id int, output io.ReadCloser) {
	defer c.readers.Done()
	dec := json.NewDecoder(output)
	for {
		var e event
		err := dec.Decode(&e)
		select {
		case c.events <- notification{event: e, id: id, err: err}:
		case <-c.closed:
			// A worker may still be writing when a trial fails.
			_ = output.Close()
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
	c := &cluster{
		workers: make([]process, 0, count),
		events:  make(chan notification, count*3),
		closed:  make(chan struct{}),
	}
	for id := 0; id < count; id++ {
		if err := c.startNode(path, id); err != nil {
			return nil, errors.Join(fmt.Errorf("start node %d: %w", id, err), c.close())
		}
	}
	return c, nil
}

func (c *cluster) startNode(path string, id int) error {
	cmd := exec.Command(path, "-worker", fmt.Sprint(id))
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "GOMAXPROCS=1")
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return errors.Join(err, in.Close())
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	c.workers = append(c.workers, process{cmd: cmd, input: in, enc: json.NewEncoder(in)})
	c.readers.Add(1)
	go c.read(id, out)
	return nil
}

// Signal EOF to every worker before waiting for any one process to exit.
func (c *cluster) close() error {
	close(c.closed)
	var errs []error
	for id, p := range c.workers {
		if err := p.input.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close node %d input: %w", id, err))
		}
	}
	// Wait closes StdoutPipe, so finish the readers first.
	c.readers.Wait()
	for id, p := range c.workers {
		if err := p.cmd.Wait(); err != nil {
			errs = append(errs, fmt.Errorf("wait for node %d: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// Offline peers retain their addresses but do not open sockets for this trial.
func (r runConfig) activeIDs() []int {
	order := rand.New(rand.NewSource(r.Seed)).Perm(r.Nodes - 1)
	ids := make([]int, 1, r.Nodes-r.Failed)
	for _, i := range order[r.Failed:] {
		ids = append(ids, i+1)
	}
	return ids
}

func (c *cluster) prepare(r runConfig, ids []int, message string) error {
	for _, id := range ids {
		cfg := r
		if id == 0 {
			cfg.Message = message
		}
		if err := c.workers[id].enc.Encode(cfg); err != nil {
			return fmt.Errorf("configure node %d: %w", id, err)
		}
	}

	watchdog := time.NewTimer(15 * time.Second)
	defer watchdog.Stop()
	for range ids {
		select {
		case e := <-c.events:
			if e.err != nil {
				return fmt.Errorf("wait for node %d: %w", e.id, e.err)
			}
			if e.Kind != eventReady {
				return fmt.Errorf("node %d: expected ready, got %q", e.id, e.Kind)
			}
		case <-watchdog.C:
			return errors.New("node readiness timeout")
		}
	}
	return nil
}

func (c *cluster) signal(ids []int, command any) error {
	for _, id := range ids {
		if err := c.workers[id].enc.Encode(command); err != nil {
			return fmt.Errorf("signal node %d: %w", id, err)
		}
	}
	return nil
}

func (c *cluster) trial(config Config, protocol, message string, seed int64) (Result, error) {
	var token [8]byte
	if _, err := cryptorand.Read(token[:]); err != nil {
		return Result{}, err
	}
	r := runConfig{Config: config, Protocol: protocol, Seed: seed, Token: binary.BigEndian.Uint64(token[:])}
	ids := r.activeIDs()
	if err := c.prepare(r, ids, message); err != nil {
		return Result{}, err
	}

	obs := newObservation(len(ids), message)
	var refresh <-chan time.Time
	if r.Watch {
		obs.display = newMonitor(r, ids)
		if err := obs.display.draw(0); err != nil {
			return Result{}, err
		}
		ticker := time.NewTicker(120 * time.Millisecond)
		defer ticker.Stop()
		refresh = ticker.C
	}

	// All workers on this host share a wall clock. Leave time to distribute the start.
	obs.start = time.Now().Add(10 * time.Millisecond)
	obs.deadline = obs.start.Add(r.Timeout)
	if err := c.signal(ids, obs.start.UnixNano()); err != nil {
		return Result{}, err
	}
	if err := c.collect(ids, obs, refresh); err != nil {
		return Result{}, err
	}
	result := obs.result()
	if obs.display != nil {
		return result, obs.display.finish(result, time.Since(obs.start))
	}
	return result, nil
}

func (c *cluster) collect(ids []int, obs *observation, refresh <-chan time.Time) error {
	timeout := time.After(time.Until(obs.deadline))
	stopping := false
	for obs.finished < len(ids) {
		if !stopping && (len(obs.times) == len(ids) || !time.Now().Before(obs.deadline)) {
			if err := c.signal(ids, "stop"); err != nil {
				return err
			}
			stopping = true
			timeout = time.After(10 * time.Second)
		}
		select {
		case e := <-c.events:
			if err := obs.record(e); err != nil {
				return err
			}
		case <-refresh:
			if err := obs.display.draw(time.Since(obs.start)); err != nil {
				return err
			}
		case <-timeout:
			if stopping {
				return errors.New("node shutdown timeout")
			}
		}
	}
	return nil
}
