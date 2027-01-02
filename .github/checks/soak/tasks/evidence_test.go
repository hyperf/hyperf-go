package main

import (
	"context"
	"errors"
	"testing"
)

func TestWorkerExit(t *testing.T) {
	if workerExit(context.Canceled) != nil {
		t.Fatal("ordinary cancellation")
	}
	failure := errors.New("retire consumer")
	if !errors.Is(workerExit(errors.Join(context.Canceled, failure)), failure) {
		t.Fatal("cleanup failure suppressed")
	}
}

func TestTaskEvidence(t *testing.T) {
	row := observation{
		ID: "1", Before: 10, Seen: 20, JobEnd: dayMS + 18, ResultEnd: -1,
		State: "done", Attempts: "1", Generation: "0", Value: "tea-1",
		Body: `{"id":"1","name":"hf.trace.v1.jobs","payload":{"body":"tea-1"}}`,
	}
	if exclusive {
		row.ResultEnd = resultMS + 17
	}
	if err := row.verify("1", "tea-1"); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*observation){
		"job":        func(r *observation) { r.Body = `{"id":"2","name":"hf.trace.v1.jobs","payload":{"body":"tea-1"}}` },
		"value":      func(r *observation) { r.Value = "" },
		"attempt":    func(r *observation) { r.Attempts = "2" },
		"generation": func(r *observation) { r.Generation = "1" },
		"expiry":     func(r *observation) { r.JobEnd = dayMS },
	} {
		t.Run(name, func(t *testing.T) {
			bad := row
			mutate(&bad)
			if bad.verify("1", "tea-1") == nil {
				t.Fatal("mutation accepted")
			}
		})
	}
}

func TestExpirationOracle(t *testing.T) {
	// Synthetic observations exercise only the checker. No Redis time or TTL
	// is ever changed, and this test supplies no evidence of natural expiration.
	row := observation{ID: "1", Seen: 10, JobEnd: dayMS, ResultEnd: resultMS, State: "done", Value: "tea"}
	only := observation{ID: "1", Seen: dayMS + 1, JobEnd: -2, ResultEnd: resultMS, Value: "tea"}
	gone := observation{ID: "1", Seen: resultMS + 1, JobEnd: -2, ResultEnd: -2}
	for _, v := range []observation{row, only, gone} {
		if err := row.compare(v); err != nil {
			t.Fatal(err)
		}
	}
	early := gone
	early.Seen = only.Seen
	renewed := only
	renewed.ResultEnd++
	stale := only
	stale.Seen = gone.Seen
	for _, v := range []observation{early, renewed, stale} {
		if row.compare(v) == nil {
			t.Fatalf("accepted invalid observation %+v", v)
		}
	}
}
