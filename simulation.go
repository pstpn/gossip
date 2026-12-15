package main

import "math/rand"

const (
	single    = "singlecast"
	multi     = "multicast"
	broadcast = "broadcast"
	push      = "push"
	pull      = "pull"
	hybrid    = "push-pull"
)

var algorithms = []string{single, multi, broadcast, push, pull, hybrid}

type Config struct {
	Nodes, Failed, Fanout, Group int
	Loss                         float64
	Rounds, StepMS               int
	OnePass, Isolate             bool
}

type Result struct {
	Alive, Reached                    int
	T95, T100                         int
	Sent, Lost, Unavailable, Requests int
	SourceSent                        int
}

type reply struct{ from, to int }

type network struct {
	Config
	Result
	down, known, incoming []bool
	replies               []reply
	peers, drops          *rand.Rand
}

func newNetwork(c Config, seed int64) *network {
	// Separate streams keep the same failure set across protocols.
	failures := rand.New(rand.NewSource(seed))
	n := &network{
		Config: c,
		Result: Result{Alive: c.Nodes - c.Failed, Reached: 1, T95: -1, T100: -1},
		down:   make([]bool, c.Nodes), known: make([]bool, c.Nodes), incoming: make([]bool, c.Nodes),
		peers: rand.New(rand.NewSource(seed + 1000003)),
		drops: rand.New(rand.NewSource(seed + 2000003)),
	}
	for _, i := range failures.Perm(c.Nodes - 1)[:c.Failed] {
		n.down[i+1] = true
	}
	n.known[0] = true
	return n
}

// A successful request schedules a data packet in the following round.
func (n *network) send(from, to int, request bool, round int) {
	if from == 0 {
		if n.Isolate && round > 1 {
			return
		}
		n.SourceSent++
	}
	n.Sent++
	if request {
		n.Requests++
	}
	if n.drops.Float64() < n.Loss {
		n.Lost++
		return
	}
	if n.down[to] {
		n.Unavailable++
		return
	}
	if request {
		if n.known[to] {
			n.replies = append(n.replies, reply{to, from})
		}
	} else {
		n.incoming[to] = true
	}
}

func (n *network) direct(width, round int) {
	groups := (n.Nodes-2)/width + 1
	first := 1 + ((round-1)%groups)*width
	for i := first; i < min(first+width, n.Nodes); i++ {
		n.send(0, i, false, round)
	}
}

// Partial Fisher-Yates. Restore the shared pool before choosing the next sample.
func (n *network) gossip(protocol string, round int, pool, swaps []int) {
	for _, packet := range n.replies {
		n.send(packet.from, packet.to, false, round)
	}
	n.replies = n.replies[:0]
	for from, has := range n.known {
		if n.down[from] || (has && protocol == pull) || (!has && protocol == push) {
			continue
		}
		for i := range swaps {
			j := i + n.peers.Intn(len(pool)-i)
			swaps[i] = j
			pool[i], pool[j] = pool[j], pool[i]
			to := pool[i]
			if to >= from {
				to++
			}
			n.send(from, to, !has, round)
		}
		for i := len(swaps) - 1; i >= 0; i-- {
			j := swaps[i]
			pool[i], pool[j] = pool[j], pool[i]
		}
	}
}

func simulate(c Config, protocol string, seed int64) Result {
	n := newNetwork(c, seed)
	width := 0
	switch protocol {
	case single:
		width = 1
	case multi:
		width = c.Group
	case broadcast:
		width = c.Nodes - 1
	}
	limit := c.Rounds
	if width > 0 && c.OnePass {
		limit = min(limit, (c.Nodes-2)/width+1)
	}
	pool := make([]int, c.Nodes-1)
	for i := range pool {
		pool[i] = i
	}
	swaps := make([]int, c.Fanout)
	for round := 1; round <= limit; round++ {
		if width > 0 {
			n.direct(width, round)
		} else {
			n.gossip(protocol, round, pool, swaps)
		}
		// Commit simultaneous deliveries only after all senders have acted.
		for i, delivered := range n.incoming {
			if delivered && !n.known[i] {
				n.known[i] = true
				n.Reached++
			}
		}
		clear(n.incoming)
		if n.T95 < 0 && n.Reached*100 >= 95*n.Alive {
			n.T95 = round * c.StepMS
		}
		if n.Reached == n.Alive {
			n.T100 = round * c.StepMS
			break
		}
	}
	return n.Result
}
