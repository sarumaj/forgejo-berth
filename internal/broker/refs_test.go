// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"

	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// refForge is fakeForge that also tells the runs' refs (RunReader); read are the runs read.
type refForge struct {
	*fakeForge
	refs map[int64]string
	read []int64
}

func (f *refForge) Run(_ context.Context, _ string, id int64) (Run, bool, error) {
	f.read = append(f.read, id)
	ref, ok := f.refs[id]
	return Run{ID: id, Ref: ref}, ok, nil
}

// withRefs makes the harness's broker again on a refForge with the runs' refs.
func withRefs(t *testing.T, h *harness, refs map[int64]string) *refForge {
	t.Helper()
	f := &refForge{fakeForge: h.forge, refs: refs}
	b, err := New(h.cfg, Options{Forge: f, Provider: h.slots, History: h.history,
		Log: slog.New(slog.DiscardHandler), Now: func() time.Time { return h.at }})
	if err != nil {
		t.Fatal(err)
	}
	h.Broker = b
	return f
}

func TestTheJobsShowTheirRunsRefs(t *testing.T) {
	h := newHarness(t)
	f := withRefs(t, h, map[int64]string{70: "refs/heads/main", 80: "refs/pull/12/head"})
	h.forge.jobs = []Job{job(7), job(8, runsOn("nothing")), job(9, runsOn("nothing"))}
	h.slots.slots = map[string][]provider.Slot{"ci-1": ready("ci-1/ci"), "ci-2": {}}
	h.tick(t)
	h.tick(t)
	// Each run is read once; one Forgejo does not know (90) only after linkRetry.
	if want := []int64{70, 80, 90}; !slices.Equal(f.read, want) {
		t.Fatalf("runs read %v, want %v", f.read, want)
	}
	s := h.Snapshot()
	if s.Jobs[0].Ref != "refs/heads/main" || s.Jobs[1].Ref != "refs/pull/12/head" || s.Jobs[2].Ref != "" {
		t.Fatalf("jobs %+v", s.Jobs)
	}
	if len(s.Assignments) != 1 || s.Assignments[0].Candidates[0].Ref != "refs/heads/main" {
		t.Fatalf("assignments %+v", s.Assignments)
	}
	if e := s.Events[0]; e.Kind != "assigned" || e.Job.Ref != "refs/heads/main" {
		t.Fatalf("event %+v", e)
	}

	// Job 7 ran: the run learned keeps its ref.
	h.forge.jobs = h.forge.jobs[1:]
	h.forge.tasks = map[int64]int64{555: 7}
	h.slots.slots["ci-1"] = []provider.Slot{finished("ci-1", "ci", s.Assignments[0].ID, 555, 2100, 300)}
	h.tick(t)
	if r := h.Snapshot().Recent; len(r) != 1 || r[0].Ref != "refs/heads/main" {
		t.Fatalf("recent %+v", r)
	}
	if _, kept := h.refs[70]; kept {
		t.Fatalf("the ref of a run no job is of is kept: %v", h.refs)
	}
}

func TestRefName(t *testing.T) {
	for ref, want := range map[string]string{
		"refs/heads/main": "main", "refs/heads/feat/x": "feat/x", "refs/tags/v1.2.0": "v1.2.0",
		"refs/pull/12/head": "#12", "main": "main", "refs/pull//head": "refs/pull//head", "": "",
	} {
		if got := RefName(ref); got != want {
			t.Errorf("RefName(%q) = %q, want %q", ref, got, want)
		}
	}
}

func TestRunNowAskedTwiceIsOnceAndShowsAtOnce(t *testing.T) {
	h := newHarness(t)
	h.forge.jobs = []Job{job(8, runsOn("nothing"))}
	h.tick(t)
	if err := h.RunNow(8, false, "alice"); err != nil {
		t.Fatal(err)
	}
	// Before the next look: the job shows its mark, to be taken; the loop is woken.
	if j := h.Snapshot().Jobs[0]; !j.RunNow || !j.RunNowPending || j.RunNowBy != "alice" {
		t.Fatalf("after asking: %+v", j)
	}
	select {
	case <-h.Wake():
	default:
		t.Fatal("the loop was not woken")
	}
	if err := h.RunNow(8, false, "alice"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.Wake():
		t.Fatal("a request sent twice woke the loop again")
	default:
	}
	h.tick(t)
	if err := h.RunNow(8, false, "bob"); err != nil {
		t.Fatal(err)
	}
	h.tick(t)
	if j := h.Snapshot().Jobs[0]; !j.RunNow || j.RunNowPending || j.RunNowBy != "alice" || h.Counts()["run_now"] != 1 {
		t.Fatalf("asked thrice: %+v, counts %v", j, h.Counts())
	}
	// Make room changes the mark.
	if err := h.RunNow(8, true, "bob"); err != nil {
		t.Fatal(err)
	}
	if j := h.Snapshot().Jobs[0]; !j.MakeRoom || j.RunNowBy != "bob" {
		t.Fatalf("make room: %+v", j)
	}
	// Taken back twice: once, shown at once.
	for range 2 {
		if err := h.CancelRunNow(8, "bob"); err != nil {
			t.Fatal(err)
		}
	}
	if j := h.Snapshot().Jobs[0]; j.RunNow || j.MakeRoom {
		t.Fatalf("taken back: %+v", j)
	}
	h.tick(t)
	// Asked, and taken back (make room was taken back before a look noted it).
	if h.Counts()["run_now"] != 2 {
		t.Fatalf("counts %v, want 2 run_now", h.Counts())
	}
	if err := h.CancelRunNow(99, "bob"); err == nil {
		t.Fatal("a job that does not wait was taken back")
	}
}

func TestARunnersJobShowsItsRunsRefOnlyWhereItsCandidatesAgree(t *testing.T) {
	h := newHarness(t)
	f := withRefs(t, h, map[int64]string{70: "refs/heads/main", 80: "refs/heads/feat"})
	h.forge.jobs = []Job{job(7), job(8)}
	h.slots.slots = map[string][]provider.Slot{"ci-1": ready("ci-1/ci"), "ci-2": {}}
	h.tick(t)
	a := h.Snapshot().Assignments
	if len(a) == 0 || len(a[0].Candidates) < 2 {
		t.Fatalf("assignments %+v", a)
	}
	h.forge.statuses = map[int64]string{555: "running"}
	h.forge.taskNames = map[int64]string{555: "test"}
	h.slots.slots["ci-1"] = []provider.Slot{{Host: "ci-1", Container: "ci", State: provider.Running,
		Assignment: a[0].ID, RunningTask: 555, RunningRepo: "alice/app"}}
	h.advance(20)
	h.tick(t)
	// Two runs of one job name on two refs: the task's own ref (none here), not a guess.
	if r := h.Snapshot().Assignments[0].Running; r == nil || r.Ref != "" {
		t.Fatalf("running %+v", r)
	}
	f.refs[80] = "refs/heads/main"
	delete(h.refs, 80)
	h.advance(linkRetry)
	h.tick(t)
	if r := h.Snapshot().Assignments[0].Running; r == nil || r.Ref != "refs/heads/main" {
		t.Fatalf("running %+v", r)
	}
}
