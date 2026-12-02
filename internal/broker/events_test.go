// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// kinds are the state's events' kinds, newest first.
func kinds(s State) []string {
	var out []string
	for _, e := range s.Events {
		out = append(out, e.Kind)
	}
	return out
}

func TestTheEventsAreKeptWithTheirJobAndPlace(t *testing.T) {
	h := newHarness(t)
	assigned7(t, h)
	h.forge.jobs = nil
	h.forge.tasks = map[int64]int64{555: 7}
	h.advance(300)
	h.slots.slots["ci-1"] = []provider.Slot{finished("ci-1", "ci", "ci-1-ci-1000000-7", 555, 2100, 300)}
	h.tick(t)
	s := h.Snapshot()
	if want := []string{"learned", "assigned"}; !reflect.DeepEqual(kinds(s), want) {
		t.Fatalf("events %v, want %v", kinds(s), want)
	}
	link := "https://forgejo.example.org/alice/app/actions/runs/70/jobs/0"
	learned := s.Events[0]
	want := Event{At: 1_000_300, Kind: "learned", Message: "success: a peak of 2100 MiB in 300 s",
		Host: "ci-1", Container: "ci", Job: &JobRef{ID: 7, RunID: 70, Repo: "alice/app", Name: "test", URL: link},
		Detail: "reserves the host"}
	if !reflect.DeepEqual(learned, want) {
		t.Fatalf("learned %+v, want %+v", learned, want)
	}
	if a := s.Events[1]; a.Job == nil || a.Job.URL != link || a.Detail != "reserves the host, user:alice (ubuntu-latest)" {
		t.Fatalf("assigned %+v", a)
	}
	// The run learned keeps the job's page and its end.
	if len(s.Recent) != 1 || s.Recent[0].URL != link || s.Recent[0].Ended != "success" {
		t.Fatalf("recent %+v", s.Recent)
	}
	if s.EventsHour["assigned"] != 1 || s.EventsDay["learned"] != 1 || s.Started != 1_000_000 {
		t.Fatalf("hour %v, day %v, started %d", s.EventsHour, s.EventsDay, s.Started)
	}
	// An hour on, the last hour has none; a day on, the last day neither.
	h.advance(3600)
	h.tick(t)
	if s := h.Snapshot(); s.EventsHour["assigned"] != 0 || s.EventsDay["assigned"] != 1 {
		t.Fatalf("an hour on: hour %v, day %v", s.EventsHour, s.EventsDay)
	}
	h.advance(day)
	h.tick(t)
	if s := h.Snapshot(); s.EventsDay["assigned"] != 0 || s.Counts["assigned"] != 1 || len(s.Events) != 2 {
		t.Fatalf("a day on: day %v, counts %v, %d events", s.EventsDay, s.Counts, len(s.Events))
	}
}

func TestAFailureIsAnEventWithItsError(t *testing.T) {
	h := newHarness(t)
	h.slots.refuse = errors.New("slot busy")
	assigned7(t, h)
	s := h.Snapshot()
	if len(s.Events) != 1 || s.Events[0].Kind != "failed" || s.Events[0].Message != "the slot did not take the runner" ||
		s.Events[0].Detail != "slot busy" || s.Counts["failed"] != 1 {
		t.Fatalf("events %+v, counts %v", s.Events, s.Counts)
	}
}

func TestOnlyTheLastEventsAreKept(t *testing.T) {
	h := newHarness(t)
	for i := range maxEvents + 5 {
		h.note("released", float64(i), Event{Message: "x"})
	}
	if len(h.events) != maxEvents || h.events[0].At != 5 || h.counts["released"] != maxEvents+5 {
		t.Fatalf("%d events from %d, counted %d", len(h.events), h.events[0].At, h.counts["released"])
	}
}

func TestARunnerShowsTheJobItRuns(t *testing.T) {
	h := newHarness(t)
	assigned7(t, h)
	id := "ci-1-ci-1000000-7"
	h.forge.statuses = map[int64]string{555: "running"}
	h.forge.taskNames = map[int64]string{555: "test"}
	h.advance(20)
	h.slots.slots["ci-1"] = []provider.Slot{{Host: "ci-1", Container: "ci", State: provider.Running,
		Assignment: id, RunningTask: 555, RunningRepo: "alice/app"}}
	h.tick(t)
	a := h.Snapshot().Assignments
	want := &RunningState{Task: 555, Repo: "alice/app", Name: "test", Title: "a run", RunNumber: 555,
		Status: "running", URL: "https://forgejo.example.org/alice/app/actions/runs/70/jobs/0", Since: 1_000_020}
	if len(a) != 1 || a[0].SlotState != provider.Running || !reflect.DeepEqual(a[0].Running, want) {
		t.Fatalf("assignments %+v, running %+v", a, a[0].Running)
	}
	// A task of another name than its jobs' links to its run.
	h.forge.taskNames = map[int64]string{555: "other"}
	h.advance(goneEvery)
	h.tick(t)
	if r := h.Snapshot().Assignments[0].Running; r.URL != "https://forgejo.example.org/alice/app/actions/runs/555" {
		t.Fatalf("running %+v", r)
	}
}

func TestAJobsPagesAreReadOncePerRun(t *testing.T) {
	h := newHarness(t)
	h.forge.jobs = []Job{job(7, runsOn("nothing")), job(8, runsOn("nothing")), job(9, runsOn("nothing"))}
	h.forge.jobs[1].RunID = 70
	h.forge.linkErr = map[int64]bool{90: true}
	h.tick(t)
	h.tick(t)
	if want := []int64{70, 90}; !reflect.DeepEqual(h.forge.linked, want) {
		t.Fatalf("runs read %v, want %v", h.forge.linked, want)
	}
	jobs := h.Snapshot().Jobs
	if jobs[0].URL == "" || jobs[1].URL == "" || jobs[2].URL != "" {
		t.Fatalf("jobs %+v", jobs)
	}
	// A run that failed is read again after linkRetry; the pages of jobs gone are forgotten.
	h.forge.linkErr = nil
	h.advance(linkRetry)
	h.tick(t)
	if !slices.Equal(h.forge.linked, []int64{70, 90, 90}) || h.Snapshot().Jobs[2].URL == "" {
		t.Fatalf("runs read %v", h.forge.linked)
	}
	h.forge.jobs = nil
	h.tick(t)
	if len(h.links) != 0 {
		t.Fatalf("links kept %v", h.links)
	}
}
