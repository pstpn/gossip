package main

import (
	"errors"
	"math"
	"slices"
	"time"
)

const (
	single    = "singlecast"
	multi     = "multicast"
	broadcast = "broadcast"
	push      = "push"
	pull      = "pull"
	hybrid    = "push-pull"
)

var (
	direct     = []string{single, multi, broadcast}
	gossip     = []string{push, pull, hybrid}
	algorithms = append(slices.Clone(direct), gossip...)
)

// Config defines the network, fault injection and timing for one study case.
type Config struct {
	Nodes, Failed, Fanout, Group int
	Loss                         float64
	Interval, Timeout            time.Duration
	Once, Isolate                bool
	Watch                        bool
	Port                         int
}

func defaults() Config {
	return Config{
		Nodes:    128,
		Group:    10,
		Fanout:   3,
		Interval: 15 * time.Millisecond,
		Timeout:  600 * time.Millisecond,
		Port:     23000,
	}
}

func (c Config) validate() error {
	switch {
	case c.Nodes < 2 || c.Nodes > 512 || c.Failed < 0 || c.Failed > c.Nodes-2:
		return errors.New("expected 2..512 nodes and at least two active nodes")
	case c.Port < 1024 || c.Port > 65535-2*c.Nodes:
		return errors.New("invalid UDP port range")
	case math.IsNaN(c.Loss) || c.Loss < 0 || c.Loss > 1:
		return errors.New("loss must be in [0,1]")
	case c.Fanout < 1 || c.Fanout >= c.Nodes || c.Group < 1:
		return errors.New("expected fanout in [1,nodes-1] and positive group size")
	case c.Interval < time.Millisecond || c.Timeout < time.Millisecond:
		return errors.New("interval and timeout must be at least 1ms")
	}
	return nil
}

type studyCase struct {
	name      string
	config    Config
	protocols []string
}

func study() []studyCase {
	var series []studyCase
	for _, p := range []float64{0, .1, .2, .3, .4, .5} {
		c := defaults()
		c.Loss = p
		series = append(series, studyCase{"loss", c, algorithms})
		c.Once = true
		c.Timeout = 100 * time.Millisecond
		series = append(series, studyCase{"once", c, direct})
	}
	base := defaults()
	base.Loss = .2
	for _, n := range []int{0, 16, 32, 48, 64} {
		c := base
		c.Failed = n
		series = append(series, studyCase{"failures", c, algorithms})
	}
	for _, k := range []int{1, 2, 3, 4, 6} {
		c := base
		c.Fanout = k
		series = append(series, studyCase{"fanout", c, gossip})
	}
	base.Isolate = true
	base.Timeout = 300 * time.Millisecond
	series = append(series, studyCase{"isolation", base, algorithms})
	for _, n := range []int{128, 160, 200} {
		c := defaults()
		c.Nodes = n
		c.Loss = .2
		series = append(series, studyCase{"size", c, algorithms})
	}
	return series
}
