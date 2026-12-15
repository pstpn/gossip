package main

import (
	"bytes"
	"encoding/json"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"
)

// Re-exec the test binary as a real UDP peer, just like the CLI.
func TestMain(m *testing.M) {
	if len(os.Args) == 3 && os.Args[1] == "-worker" {
		id, err := strconv.Atoi(os.Args[2])
		if err != nil || worker(id, os.Stdin, os.Stdout) != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func testCluster(t *testing.T) (*cluster, Config) {
	t.Helper()
	cfg := defaults()
	cfg.Nodes = 12
	cfg.Port = 25100
	cfg.Interval = 10 * time.Millisecond
	cfg.Timeout = 2 * time.Second
	c, err := launch(cfg.Nodes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.close(); err != nil {
			t.Error(err)
		}
	})
	return c, cfg
}

func TestUDPCluster(t *testing.T) {
	c, cfg := testCluster(t)
	for _, p := range algorithms {
		if p == broadcast && runtime.GOOS != "linux" {
			continue
		}
		t.Run(p, func(t *testing.T) {
			conf := cfg
			conf.Once = true
			r, err := c.trial(conf, p, "new value over UDP", 42)
			if err != nil {
				t.Fatal(err)
			}
			if r.Reached != 12 || r.T95 <= 0 || r.T100 < r.T95 || r.Dropped != 0 {
				t.Fatal(r)
			}
			directSends := map[string]int{single: 11, multi: 2, broadcast: 1}
			if want, ok := directSends[p]; ok && (r.Sent != want || r.Received != 11) {
				t.Fatal(r)
			}
			if p == pull && r.Requests == 0 {
				t.Fatal("no pull requests")
			}
		})
	}
}

func TestOfflineReceivers(t *testing.T) {
	c, cfg := testCluster(t)
	cfg.Failed = 4
	r, err := c.trial(cfg, single, "second version", 43)
	if err != nil || r.Alive != 8 || r.Reached != 8 || r.Sent < 11 {
		t.Fatal(r, err)
	}
	cfg.Loss = 1
	cfg.Once = true
	cfg.Timeout = 150 * time.Millisecond
	r, err = c.trial(cfg, single, "never delivered", 44)
	if err != nil || r.Reached != 1 || r.T95 != -1 || r.T100 != -1 || r.Dropped != 7 || r.Sent != 11 {
		t.Fatal(r, err)
	}
	cfg.Isolate = true
	cfg.Loss = 0
	r, err = c.trial(cfg, pull, "no replies", 45)
	if err != nil || r.Reached != 1 || r.Requests == 0 || r.SourceSent != 0 {
		t.Fatal(r, err)
	}
}

func TestDuplicateAndStaleFrames(t *testing.T) {
	n := node{runConfig: runConfig{Config: defaults(), Token: 71}, id: 1, loss: rand.New(rand.NewSource(42))}
	var buf bytes.Buffer
	out := json.NewEncoder(&buf)
	p := packet{from: n.peer(0), bytes: n.frame(data, "old")}
	n.Token++
	if err := n.accept(p, out); err != nil || n.message != nil || buf.Len() != 0 {
		t.Fatal(err)
	}
	p.bytes = n.frame(data, "fresh")
	for i := 0; i < 2; i++ {
		if err := n.accept(p, out); err != nil {
			t.Fatal(err)
		}
	}
	if string(n.message[header:]) != "fresh" || bytes.Count(buf.Bytes(), []byte("delivery")) != 1 {
		t.Fatal(buf.String())
	}
}

func TestMatrix(t *testing.T) {
	groups := 0
	for _, e := range study() {
		if err := e.config.validate(); err != nil {
			t.Fatal(err)
		}
		groups += len(e.protocols)
	}
	if groups != 123 {
		t.Fatal(groups)
	}
}

func TestMonitor(t *testing.T) {
	m := newMonitor(runConfig{Config: Config{Nodes: 5, Failed: 1}}, []int{0, 1, 3, 4})
	var buf bytes.Buffer
	m.out, m.tty = &buf, true
	if err := m.draw(0); err != nil {
		t.Fatal(err)
	}
	m.drop(1)
	m.drop(4)
	m.deliver(0, 1)
	m.deliver(1, 3)
	m.drop(3)
	if err := m.finish(Result{T95: -1, T100: -1}, time.Second); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"S # x # !", "1 -> 3", "T100 missed", "\033[4A"} {
		if !bytes.Contains(buf.Bytes(), []byte(want)) {
			t.Errorf("missing %q in %q", want, buf.String())
		}
	}
	if m.reached != 3 || m.dropped != 3 {
		t.Fatal(m.reached, m.dropped)
	}
}
