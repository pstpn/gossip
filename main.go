package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"slices"
)

func defaults() Config {
	return Config{Nodes: 200, Fanout: 3, Group: 10, Rounds: 1000, StepMS: 10}
}

func (c Config) validate() error {
	switch {
	case c.Nodes < 2 || c.Failed < 0 || c.Failed > c.Nodes-2:
		return fmt.Errorf("need at least two live nodes including the source")
	case math.IsNaN(c.Loss) || c.Loss < 0 || c.Loss > 1:
		return fmt.Errorf("loss must be in [0,1]")
	case c.Fanout < 1 || c.Fanout >= c.Nodes:
		return fmt.Errorf("fanout must be in [1,nodes-1]")
	case c.Group < 1 || c.Group >= c.Nodes:
		return fmt.Errorf("group must be in [1,nodes-1]")
	case c.Rounds < 1 || c.StepMS < 1:
		return fmt.Errorf("rounds and step-ms must be positive")
	}
	return nil
}

type experiment struct {
	name      string
	config    Config
	protocols []string
}

func study() []experiment {
	var experiments []experiment
	for _, p := range []float64{0, .05, .1, .2, .3, .4, .5} {
		c := defaults()
		c.Loss = p
		experiments = append(experiments, experiment{"loss", c, algorithms})
		c.OnePass = true
		experiments = append(experiments, experiment{"once", c, algorithms[:3]})
	}
	base := defaults()
	base.Loss = .2
	for _, failed := range []int{0, 20, 40, 60, 80, 100} {
		c := base
		c.Failed = failed
		experiments = append(experiments, experiment{"failures", c, algorithms})
	}
	for _, nodes := range []int{128, 200, 500} {
		c := base
		c.Nodes = nodes
		experiments = append(experiments, experiment{"size", c, algorithms})
	}
	for _, k := range []int{1, 2, 3, 4, 6, 8} {
		c := base
		c.Fanout = k
		experiments = append(experiments, experiment{"fanout", c, algorithms[3:]})
	}
	base.Isolate = true
	base.Rounds = 100
	return append(experiments, experiment{"isolation", base, algorithms})
}

func run(w io.Writer, experiments []experiment, trials int, seed int64) error {
	out := bufio.NewWriter(w)
	fmt.Fprintln(out, "series,protocol,nodes,failed,loss,fanout,group,rounds,step_ms,one_pass,isolate,seed,alive,reached,t95_ms,t100_ms,sent,lost,unavailable,requests,source_sent")
	for _, e := range experiments {
		c := e.config
		if err := c.validate(); err != nil {
			return err
		}
		for _, p := range e.protocols {
			for i := 0; i < trials; i++ {
				s := seed + int64(i)
				r := simulate(c, p, s)
				_, err := fmt.Fprintf(out, "%s,%s,%d,%d,%g,%d,%d,%d,%d,%t,%t,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n",
					e.name, p, c.Nodes, c.Failed, c.Loss, c.Fanout, c.Group, c.Rounds, c.StepMS, c.OnePass, c.Isolate, s,
					r.Alive, r.Reached, r.T95, r.T100, r.Sent, r.Lost, r.Unavailable, r.Requests, r.SourceSent)
				if err != nil {
					return err
				}
			}
		}
	}
	return out.Flush()
}

func main() {
	c := defaults()
	log.SetFlags(0)
	flag.IntVar(&c.Nodes, "nodes", c.Nodes, "total nodes")
	flag.IntVar(&c.Failed, "failed", 0, "nodes down before start (except source)")
	flag.IntVar(&c.Fanout, "fanout", c.Fanout, "distinct gossip contacts per node")
	flag.IntVar(&c.Group, "group", c.Group, "multicast group size")
	flag.IntVar(&c.Rounds, "rounds", c.Rounds, "round limit")
	flag.IntVar(&c.StepMS, "step-ms", c.StepMS, "simulated milliseconds per round")
	flag.Float64Var(&c.Loss, "loss", 0, "independent loss probability")
	flag.BoolVar(&c.OnePass, "once", false, "disable retries in source-based protocols")
	flag.BoolVar(&c.Isolate, "isolate", false, "stop source transmissions after round one")
	protocol := flag.String("protocol", "all", "all, singlecast, multicast, broadcast, push, pull, push-pull")
	trials := flag.Int("trials", 1, "runs per configuration")
	seed := flag.Int64("seed", 42, "first run seed")
	suite := flag.Bool("study", false, "fixed study matrix, accepts only -trials and -seed")
	flag.Parse()
	if *trials < 1 || flag.NArg() != 0 {
		log.Fatal("expected a positive trial count and no positional arguments")
	}
	protocols := algorithms
	if *protocol != "all" {
		if !slices.Contains(algorithms, *protocol) {
			log.Fatal("unknown protocol")
		}
		protocols = []string{*protocol}
	}
	experiments := []experiment{{"custom", c, protocols}}
	if *suite {
		flag.Visit(func(f *flag.Flag) {
			if f.Name != "study" && f.Name != "seed" && f.Name != "trials" {
				log.Fatalf("-study cannot be combined with -%s", f.Name)
			}
		})
		experiments = study()
	}
	if err := run(os.Stdout, experiments, *trials, *seed); err != nil {
		log.Fatal(err)
	}
}
