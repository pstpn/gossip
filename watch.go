package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

type monitor struct {
	runConfig
	out                     io.Writer
	cells                   []byte
	reached, dropped, lines int
	last                    string
	tty                     bool
}

func newMonitor(r runConfig, ids []int) *monitor {
	m := &monitor{runConfig: r, out: os.Stderr, reached: 1, cells: bytes.Repeat([]byte{'x'}, r.Nodes)}
	for _, id := range ids {
		m.cells[id] = '.'
	}
	m.cells[0] = 'S'
	info, err := os.Stderr.Stat()
	m.tty = err == nil && info.Mode()&os.ModeCharDevice != 0 && os.Getenv("TERM") != "dumb"
	return m
}

func (m *monitor) drop(id int) {
	m.dropped++
	if m.cells[id] == '.' {
		m.cells[id] = '!'
	}
}

func (m *monitor) deliver(from, to int) {
	m.reached++
	m.cells[to] = '#'
	m.last = fmt.Sprintf("%d -> %d", from, to)
}

func (m *monitor) draw(elapsed time.Duration) error {
	var b strings.Builder
	if m.tty && m.lines > 0 {
		fmt.Fprintf(&b, "\033[%dA", m.lines)
	}
	fmt.Fprintf(&b, "%s   %d nodes   %d offline   %.0f%% loss   %s interval\n",
		m.Protocol, m.Nodes, m.Failed, m.Loss*100, m.Interval)
	fmt.Fprintln(&b, "S source    # received    . waiting    ! dropped, waiting    x offline")
	const cols = 32
	for i := 0; i < m.Nodes; i += cols {
		fmt.Fprintf(&b, "%3d ", i)
		for _, cell := range m.cells[i:min(i+cols, m.Nodes)] {
			fmt.Fprintf(&b, " %c", cell)
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "%6.2fs   reached %3d/%d   drops %6d   last delivery %-10s\n",
		elapsed.Seconds(), m.reached, m.Nodes-m.Failed, m.dropped, m.last)
	m.lines = strings.Count(b.String(), "\n")
	_, err := io.WriteString(m.out, b.String())
	return err
}

func (m *monitor) finish(r Result, elapsed time.Duration) error {
	if err := m.draw(elapsed); err != nil {
		return err
	}
	_, err := fmt.Fprintf(m.out, "Sent %d   requests %d   source sends %d   T95 %s   T100 %s\n",
		r.Sent, r.Requests, r.SourceSent, formatTime(r.T95), formatTime(r.T100))
	return err
}

func formatTime(ms float64) string {
	if ms < 0 {
		return "missed"
	}
	return fmt.Sprintf("%.1fms", ms)
}
