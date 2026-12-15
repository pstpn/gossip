package main

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"time"
)

// Result counts UDP writes separately from received copies. A single broadcast
// can be received by many nodes. Missing delivery times are recorded as -1.
type Result struct {
	counters
	Alive, Reached, SourceSent int
	T95, T100                  float64
}

type observation struct {
	start, deadline time.Time
	expected        [sha256.Size]byte
	seen            map[int]bool
	times           []time.Duration
	totals          Result
	finished        int
	display         *monitor
}

func newObservation(alive int, message string) *observation {
	return &observation{
		expected: sha256.Sum256([]byte(message)),
		seen:     map[int]bool{0: true},
		times:    make([]time.Duration, 1, alive), // The source has the payload at time zero.
		totals:   Result{Alive: alive, T95: -1, T100: -1},
	}
}

func (o *observation) record(e notification) error {
	if e.err != nil {
		return fmt.Errorf("node %d: %w", e.id, e.err)
	}
	switch e.Kind {
	case eventDrop:
		if o.display != nil {
			o.display.drop(e.id)
		}
	case eventDelivery:
		return o.delivery(e)
	case eventDone:
		o.finished++
		o.totals.Sent += e.Stats.Sent
		o.totals.Received += e.Stats.Received
		o.totals.Dropped += e.Stats.Dropped
		o.totals.Requests += e.Stats.Requests
		if e.id == 0 {
			o.totals.SourceSent = e.Stats.Sent
		}
	default:
		return fmt.Errorf("node %d: unexpected event %q", e.id, e.Kind)
	}
	return nil
}

func (o *observation) delivery(e notification) error {
	if e.Digest != o.expected || o.seen[e.id] {
		return fmt.Errorf("unexpected payload or duplicate from node %d", e.id)
	}
	o.seen[e.id] = true
	at := time.Unix(0, e.At)
	if at.Before(o.start) {
		return fmt.Errorf("node %d clock moved backwards", e.id)
	}
	if at.After(o.deadline) {
		return nil
	}
	o.times = append(o.times, at.Sub(o.start))
	if o.display != nil {
		o.display.deliver(e.From, e.id)
	}
	return nil
}

func (o *observation) result() Result {
	// Pipe arrival order can differ from UDP delivery order.
	slices.Sort(o.times)
	r := o.totals
	r.Reached = len(o.times)
	threshold := (95*r.Alive + 99) / 100
	if r.Reached >= threshold {
		r.T95 = float64(o.times[threshold-1]) / float64(time.Millisecond)
	}
	if r.Reached == r.Alive {
		r.T100 = float64(o.times[r.Reached-1]) / float64(time.Millisecond)
	}
	return r
}
