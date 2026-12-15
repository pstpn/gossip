// Command gossip measures UDP dissemination across independent node processes.
package main

import (
	"errors"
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
	for _, item := range series {
		if runtime.GOOS != "linux" && slices.Contains(item.protocols, broadcast) {
			return errors.New("loopback broadcast requires Linux, use make run or select -protocol push")
		}
		if err := item.config.validate(); err != nil {
			return err
		}
		count = max(count, item.config.Nodes)
	}

	nodes, err := launch(count)
	if err != nil {
		return err
	}
	err = nodes.measure(w, series, trials, seed, message)
	return errors.Join(err, nodes.close())
}

func (c *cluster) measure(w io.Writer, series []studyCase, trials int, seed int64, message string) error {
	const columns = "series,protocol,nodes,failed,loss,fanout,group,interval_ms,timeout_ms,one_pass,isolate," +
		"seed,alive,reached,t95_ms,t100_ms,sent,received,dropped,requests,source_sent"
	if _, err := fmt.Fprintln(w, columns); err != nil {
		return fmt.Errorf("write CSV header: %w", err)
	}

	for _, item := range series {
		for _, protocol := range item.protocols {
			for i := 0; i < trials; i++ {
				trialSeed := seed + int64(i)
				result, err := c.trial(item.config, protocol, message, trialSeed)
				if err != nil {
					return fmt.Errorf("%s %s seed %d: %w", item.name, protocol, trialSeed, err)
				}
				if err := result.writeCSV(w, item, protocol, trialSeed); err != nil {
					return fmt.Errorf("write CSV row: %w", err)
				}
			}
		}
	}
	return nil
}

func (r Result) writeCSV(w io.Writer, item studyCase, protocol string, seed int64) error {
	cfg := item.config
	_, err := fmt.Fprintf(w, "%s,%s,%d,%d,%g,%d,%d,%g,%g,%t,%t,%d,%d,%d,%.6f,%.6f,%d,%d,%d,%d,%d\n",
		item.name, protocol, cfg.Nodes, cfg.Failed, cfg.Loss, cfg.Fanout, cfg.Group,
		cfg.Interval.Seconds()*1000, cfg.Timeout.Seconds()*1000, cfg.Once, cfg.Isolate, seed,
		r.Alive, r.Reached, r.T95, r.T100, r.Sent, r.Received, r.Dropped, r.Requests, r.SourceSent)
	return err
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
