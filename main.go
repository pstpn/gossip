package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"runtime"
	"slices"
)

func run(w io.Writer, series []studyCase, trials int, seed int64, message string) error {
	count := 0
	for _, e := range series {
		if runtime.GOOS != "linux" && slices.Contains(e.protocols, broadcast) {
			return fmt.Errorf("loopback broadcast requires Linux, use make run for the full suite or select -protocol push")
		}
		if err := e.config.validate(); err != nil {
			return err
		}
		count = max(count, e.config.Nodes)
	}
	cluster, err := launch(count)
	if err != nil {
		return err
	}
	defer cluster.close()
	fmt.Fprintln(w, "series,protocol,nodes,failed,loss,fanout,group,interval_ms,timeout_ms,one_pass,isolate,seed,alive,reached,t95_ms,t100_ms,sent,received,dropped,requests,source_sent")
	for _, e := range series {
		c := e.config
		for _, p := range e.protocols {
			for i := 0; i < trials; i++ {
				s := seed + int64(i)
				r, err := cluster.trial(c, p, message, s)
				if err != nil {
					return fmt.Errorf("%s %s seed %d: %w", e.name, p, s, err)
				}
				_, err = fmt.Fprintf(w, "%s,%s,%d,%d,%g,%d,%d,%g,%g,%t,%t,%d,%d,%d,%.6f,%.6f,%d,%d,%d,%d,%d\n",
					e.name, p, c.Nodes, c.Failed, c.Loss, c.Fanout, c.Group, c.Interval.Seconds()*1000, c.Timeout.Seconds()*1000, c.Once, c.Isolate, s,
					r.Alive, r.Reached, r.T95, r.T100, r.Sent, r.Received, r.Dropped, r.Requests, r.SourceSent)
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func main() {
	log.SetFlags(0)
	c := defaults()
	id := flag.Int("worker", -1, "internal worker process ID")
	flag.IntVar(&c.Nodes, "nodes", c.Nodes, "total node count")
	flag.IntVar(&c.Failed, "failed", 0, "offline receivers")
	flag.IntVar(&c.Fanout, "fanout", c.Fanout, "gossip contacts per tick")
	flag.IntVar(&c.Group, "group", c.Group, "multicast group size")
	flag.IntVar(&c.Port, "port", c.Port, "first UDP port")
	flag.DurationVar(&c.Interval, "interval", c.Interval, "delay between send cycles")
	flag.DurationVar(&c.Timeout, "timeout", c.Timeout, "observation window")
	flag.Float64Var(&c.Loss, "loss", 0, "probability of discarding a received datagram")
	flag.BoolVar(&c.Once, "once", false, "one sweep for direct protocols")
	flag.BoolVar(&c.Isolate, "isolate", false, "only allow source to send its initial sweep")
	flag.BoolVar(&c.Watch, "watch", false, "show live coverage and drops instead of CSV")
	protocol := flag.String("protocol", "all", "all, singlecast, multicast, broadcast, push, pull, push-pull")
	message := flag.String("message", "config-version=42", "payload sent by node zero")
	trials := flag.Int("trials", 1, "runs per configuration")
	seed := flag.Int64("seed", 42, "first seed")
	suite := flag.Bool("study", false, "fixed study matrix, accepts -trials and -seed")
	flag.Parse()
	if *id >= 0 {
		if err := worker(*id, os.Stdin, os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *trials < 1 || flag.NArg() != 0 || len(*message) == 0 || len(*message) > maxPayload {
		log.Fatal("expected positive trials, 1..1200 message bytes and no positional arguments")
	}
	protocols := algorithms
	if *protocol != "all" {
		if !slices.Contains(algorithms, *protocol) {
			log.Fatal("unknown protocol")
		}
		protocols = []string{*protocol}
	}
	series := []studyCase{{"custom", c, protocols}}
	if *suite {
		flag.Visit(func(f *flag.Flag) {
			if f.Name != "study" && f.Name != "seed" && f.Name != "trials" {
				log.Fatalf("-study cannot be combined with -%s", f.Name)
			}
		})
		series = study()
	}
	var output io.Writer = os.Stdout
	if c.Watch {
		output = io.Discard
	}
	if err := run(output, series, *trials, *seed, *message); err != nil {
		log.Fatal(err)
	}
}
