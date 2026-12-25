// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"git.ciepiela.org/dawid/forgejo-berth/internal/config"
	"git.ciepiela.org/dawid/forgejo-berth/internal/history"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// The fakes as a Pauser and a Rerunner: the pauses, resumes and reruns asked for.
var (
	pauses  []string
	resumes []string
)

func (f *fakeSlots) Pause(_ context.Context, h config.Host, container string, stop bool) (string, error) {
	pauses = append(pauses, h.Name+"/"+container+map[bool]string{true: " stop", false: ""}[stop])
	return provider.Running, nil
}

func (f *fakeSlots) Resume(_ context.Context, h config.Host, container string) (string, error) {
	resumes = append(resumes, h.Name+"/"+container)
	return provider.Resetting, nil
}

var (
	reruns    []string
	rerunErrs int
)

func (f *fakeForge) Rerun(_ context.Context, repo string, job int64) error {
	if rerunErrs > 0 {
		rerunErrs--
		return errors.New("HTTP 400: the run is not done")
	}
	reruns = append(reruns, repo+"#"+jobString(job))
	return nil
}

func jobString(id int64) string { return string(rune('0' + id)) }

func TestRunNowMakesRoomAndRunsTheStoppedJobAgain(t *testing.T) {
	pauses, resumes, reruns, rerunErrs = nil, nil, nil, 1
	// ci-2 has no slot: the job to run now holds ci-1, where job 7 runs.
	h := newHarness(t)
	assigned7(t, h)
	a := h.assignments()[0]
	// Job 7 runs (task 70) on ci-1; ci-2 has no slot. Job 8 of another repository arrives.
	h.slots.slots["ci-1"] = []provider.Slot{{Host: "ci-1", Container: "ci", State: provider.Running,
		Assignment: a.ID, RunningTask: 70, RunningRepo: "alice/app"}}
	h.forge.jobs = []Job{job(8, repo("alice/other"))}
	// Forgejo says the task runs until the stop ends it.
	h.forge.tasks, h.forge.ends = map[int64]int64{70: 7}, map[int64]string{70: "running"}
	h.advance(10)
	h.tick(t)
	if err := h.RunNow(9, false, "dawid"); !errors.Is(err, ErrNotWaiting) {
		t.Fatalf("RunNow of a job not waiting: %v", err)
	}
	if err := h.RunNow(8, true, "dawid"); err != nil {
		t.Fatal(err)
	}

	// The next look holds ci-1 for it and stops job 7's runner.
	h.advance(10)
	h.tick(t)
	if !reflect.DeepEqual(pauses, []string{"ci-1/ci stop"}) {
		t.Fatalf("paused %v, want ci-1/ci with stop", pauses)
	}
	s := h.Snapshot()
	if len(s.Jobs) != 1 || !s.Jobs[0].RunNow || !s.Jobs[0].MakeRoom || s.Jobs[0].RunNowBy != "dawid" ||
		s.Jobs[0].Outcome != Holding || !reflect.DeepEqual(s.Jobs[0].Stop, []string{a.ID}) {
		t.Fatalf("job 8: %+v", s.Jobs)
	}
	if len(s.Stopped) != 1 || s.Stopped[0].Task != 70 || s.Stopped[0].For.ID != 8 {
		t.Fatalf("stopped %+v", s.Stopped)
	}
	// Stopped once only.
	h.advance(10)
	h.tick(t)
	if len(pauses) != 1 {
		t.Fatalf("paused again: %v", pauses)
	}

	// The slot ends job 7, resets and holds paused: it is resumed, job 7 found and run again
	// (Forgejo refused once: tried at the next look).
	h.slots.slots["ci-1"] = []provider.Slot{{Host: "ci-1", Container: "ci", State: provider.Paused, Paused: true,
		Finished: a.ID, Task: 70, PeakMiB: 900, Seconds: 30}}
	h.forge.ends[70] = "failure"
	h.advance(10)
	h.tick(t)
	if !reflect.DeepEqual(resumes, []string{"ci-1/ci"}) || len(reruns) != 0 {
		t.Fatalf("resumed %v, ran again %v", resumes, reruns)
	}
	h.advance(10)
	h.tick(t)
	if !reflect.DeepEqual(reruns, []string{"alice/app#7"}) {
		t.Fatalf("ran again %v, want job 7", reruns)
	}
	if s := h.Snapshot(); len(s.Stopped) != 0 {
		t.Fatalf("still stopped: %+v", s.Stopped)
	}
	if kept, _ := h.history.Requests(); len(kept) != 1 {
		t.Fatalf("kept %d requests, want the mark alone", len(kept))
	}

	// The slot is ready again: job 8 gets a runner of its repository, alone on ci-1 (no
	// estimate). Then it no longer waits: its mark is done.
	h.slots.slots["ci-1"] = ready("ci-1/ci")
	h.advance(10)
	h.tick(t)
	last := h.forge.registered[len(h.forge.registered)-1]
	if last[0] != "trusted-repo:alice/other" {
		t.Fatalf("registered %v, want a runner of alice/other", h.forge.registered)
	}
	h.forge.jobs = nil
	h.advance(10)
	h.tick(t)
	if kept, _ := h.history.Requests(); len(kept) != 0 {
		t.Fatalf("kept %d requests after the job ran", len(kept))
	}
	c := h.Counts()
	if c["run_now"] != 2 || c["made_room"] != 1 || c["rerun"] != 1 {
		t.Fatalf("counts %v", c)
	}
}

func TestRunNowIsKeptOverARestartAndCanBeTakenBack(t *testing.T) {
	h := newHarness(t)
	h.forge.jobs = []Job{job(8)}
	h.slots.slots = map[string][]provider.Slot{"ci-1": {{Host: "ci-1", Container: "ci", State: provider.Running}}, "ci-2": {}}
	h.tick(t)
	if err := h.RunNow(8, false, ""); err != nil {
		t.Fatal(err)
	}
	hist, err := history.Open(h.path, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hist.Close() })
	again, err := New(testConfig(t), Options{Forge: h.forge, Provider: h.slots, History: hist,
		Log: slog.New(slog.DiscardHandler), Now: func() time.Time { return h.at }})
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := again.Snapshot(); len(s.Jobs) != 1 || !s.Jobs[0].RunNow || s.Jobs[0].Outcome != Holding {
		t.Fatalf("after the restart: %+v", s.Jobs)
	}
	if err := again.CancelRunNow(8, "dawid"); err != nil {
		t.Fatal(err)
	}
	// A request sent twice is taken as once.
	if err := again.CancelRunNow(8, "dawid"); err != nil {
		t.Fatalf("taken back twice: %v", err)
	}
	if err := again.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := again.Snapshot(); s.Jobs[0].RunNow || s.Jobs[0].Outcome == Holding {
		t.Fatalf("taken back: %+v", s.Jobs[0])
	}
}

func TestAShadowBrokerTakesNoRequest(t *testing.T) {
	h := newHarness(t, "shadow: true")
	h.forge.jobs = []Job{job(8)}
	h.slots.slots = map[string][]provider.Slot{"ci-1": {}, "ci-2": {}}
	h.tick(t)
	if err := h.RunNow(8, false, ""); !errors.Is(err, ErrShadow) {
		t.Fatalf("RunNow in shadow mode: %v", err)
	}
}
