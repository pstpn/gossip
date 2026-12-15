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

func TestUDPCluster(t *testing.T) {
	cfg := defaults()
	cfg.Nodes = 12
	cfg.Port = 25100
	cfg.Interval = 10 * time.Millisecond
	cfg.Timeout = 2 * time.Second
	c, err := launch(cfg.Nodes)
	if err != nil {
		t.Fatal(err)
	}
	defer c.close()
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
