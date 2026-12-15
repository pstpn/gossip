package main

import (
	"bytes"
	"encoding/csv"
	"slices"
	"testing"
)

func TestDirectTiming(t *testing.T) {
	for _, tc := range []struct {
		protocol  string
		t95, t100 int
	}{{single, 1890, 1990}, {multi, 190, 200}, {broadcast, 10, 10}} {
		r := simulate(defaults(), tc.protocol, 42)
		if r.T95 != tc.t95 || r.T100 != tc.t100 || r.Sent != 199 || r.SourceSent != 199 {
			t.Errorf("%s: %+v", tc.protocol, r)
		}
	}
}

func TestRoundBoundaries(t *testing.T) {
	c := defaults()
	c.Rounds = 1
	r := simulate(c, push, 42)
	if r.Reached != 4 || r.Sent != 3 {
		t.Fatal(r)
	}
	c.Nodes = 4
	c.Group = 2
	r = simulate(c, pull, 42)
	if r.Reached != 1 || r.Requests != 9 {
		t.Fatal(r)
	}
	c.Rounds = 2
	r = simulate(c, pull, 42)
	if r.T100 != 20 || r.Sent != 21 || r.Requests != 18 || r.SourceSent != 3 {
		t.Fatal(r)
	}
}

func TestNoDelivery(t *testing.T) {
	c := defaults()
	c.Loss = 1
	c.Rounds = 20
	for _, p := range algorithms {
		r := simulate(c, p, 42)
		if r.Reached != 1 || r.Lost != r.Sent || r.T95 != -1 || r.T100 != -1 {
			t.Errorf("%s: %+v", p, r)
		}
	}
}

func TestFailuresAndRetries(t *testing.T) {
	c := defaults()
	c.Failed = 60
	r := simulate(c, broadcast, 42)
	if r.Reached != 140 || r.Unavailable != 60 || r.T100 != 10 {
		t.Fatal(r)
	}
	c.Loss = .3
	c.OnePass = true
	for _, p := range []string{single, multi, broadcast} {
		r = simulate(c, p, 42)
		if r.Sent != 199 || r.Reached+r.Lost+r.Unavailable != 200 || r.T100 != -1 {
			t.Fatal(r)
		}
	}
	c.OnePass = false
	r = simulate(c, broadcast, 42)
	if r.T100 <= 10 || r.Reached != 140 {
		t.Fatal(r)
	}
}

func TestIsolation(t *testing.T) {
	c := defaults()
	c.Isolate = true
	c.Rounds = 50
	if r := simulate(c, multi, 42); r.Reached != 11 || r.Sent != 10 {
		t.Fatal(r)
	}
	if r := simulate(c, pull, 42); r.Reached != 1 || r.SourceSent != 0 {
		t.Fatal(r)
	}
	if r := simulate(c, hybrid, 42); r.T100 < 0 || r.SourceSent != 3 {
		t.Fatal(r)
	}
}

func TestReproducibility(t *testing.T) {
	c := defaults()
	c.Failed = 40
	c.Loss = .35
	for _, p := range algorithms {
		for seed := int64(0); seed < 20; seed++ {
			r := simulate(c, p, seed)
			if r != simulate(c, p, seed) || r.Reached > r.Alive || (r.T100 >= 0 && (r.T95 < 0 || r.T95 > r.T100)) {
				t.Errorf("%s, seed %d: %+v", p, seed, r)
			}
		}
	}
}

func TestMatrix(t *testing.T) {
	var buf bytes.Buffer
	if err := run(&buf, study(), 1, 42); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&buf).ReadAll()
	if err != nil || len(rows) != 142 || !slices.Contains(rows[0], "t100_ms") {
		t.Fatal(err, len(rows))
	}
}

func TestInvalidConfig(t *testing.T) {
	c := defaults()
	c.Failed = c.Nodes - 1
	if c.validate() == nil {
		t.Fatal("only source alive")
	}
	c = defaults()
	c.Fanout = c.Nodes
	if c.validate() == nil {
		t.Fatal("fanout exceeds peer count")
	}
}
