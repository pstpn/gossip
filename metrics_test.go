package main

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"
)

func TestDeliveryOrderAndDeadline(t *testing.T) {
	obs := newObservation(20, "payload")
	obs.start = time.Unix(100, 0)
	obs.deadline = obs.start.Add(19 * time.Millisecond)
	// Events reach the controller in reverse order. Node 19 is the last
	// receiver, exactly at the deadline for this trial.
	for id := 19; id > 0; id-- {
		delivery := notification{
			id: id,
			event: event{
				Kind:   eventDelivery,
				Digest: obs.expected,
				At:     obs.start.Add(time.Duration(id) * time.Millisecond).UnixNano(),
			},
		}
		if err := obs.record(delivery); err != nil {
			t.Fatal(err)
		}
	}
	if got := obs.result(); got.T95 != 18 || got.T100 != 19 || got.Reached != 20 {
		t.Fatalf("unexpected delivery times: %+v", got)
	}
}

func TestLateDelivery(t *testing.T) {
	obs := newObservation(2, "payload")
	obs.start = time.Unix(100, 0)
	obs.deadline = obs.start.Add(time.Second)
	late := notification{id: 1, event: event{
		Kind: eventDelivery, Digest: obs.expected, At: obs.deadline.Add(time.Nanosecond).UnixNano(),
	}}
	if err := obs.record(late); err != nil {
		t.Fatal(err)
	}
	if got := obs.result(); got.T95 != -1 || got.T100 != -1 || got.Reached != 1 {
		t.Fatalf("counted late delivery: %+v", got)
	}
}

func TestCSV(t *testing.T) {
	item := studyCase{name: "loss", config: defaults()}
	r := Result{Alive: 128, Reached: 1, T95: -1, T100: -1}
	var buf bytes.Buffer
	if err := r.writeCSV(&buf, item, push, 42); err != nil {
		t.Fatal(err)
	}
	const want = "loss,push,128,0,0,3,10,15,600,false,false,42,128,1,-1.000000,-1.000000,0,0,0,0,0\n"
	if buf.String() != want {
		t.Fatalf("unexpected row %q", buf.String())
	}

	reader, writer := io.Pipe()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.writeCSV(writer, item, push, 42); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write error: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
}
