// SPDX-License-Identifier: GPL-3.0-or-later

package slot

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// taskSystem is a fakeSystem whose runner's journal names its task and repository once its
// job runs; seen is the cycle's state file at each look while the runner is active.
type taskSystem struct {
	*fakeSystem
	dir  string
	repo string
	seen []map[string]any
}

func (s *taskSystem) Task() (int64, string) {
	if !s.current.busy {
		return 0, ""
	}
	return s.task, s.repo
}

func (s *taskSystem) RunnerActive() bool {
	active := s.fakeSystem.RunnerActive()
	if data, err := os.ReadFile(filepath.Join(s.dir, "run/ci.json")); err == nil && active {
		var st map[string]any
		if json.Unmarshal(data, &st) == nil {
			s.seen = append(s.seen, st)
		}
	}
	return active
}

func TestTheRunningTaskIsReportedUntilItsJobEnds(t *testing.T) {
	dir := t.TempDir()
	sys := &taskSystem{fakeSystem: &fakeSystem{clock: newClock(), task: 4242,
		looks: []look{{true, false}, {true, true}, {true, true}, {true, true}, {false, false}}}, dir: dir, repo: "alice/app"}
	c := newCycle(t, dir, sys.fakeSystem, sys.clock.stop(1000))
	c.system = sys
	assign(t, dir, nil)
	a, _ := c.WaitAssignment()
	if !c.Serve(a) {
		t.Fatal("serve failed")
	}
	last := sys.seen[len(sys.seen)-1]
	if last["task"] != 4242.0 || last["repo"] != "alice/app" || last["state"] != "running" {
		t.Fatalf("the state while the job ran: %v", last)
	}
	if st := readCycleState(t, dir); st["task"] != 0.0 || st["repo"] != "" {
		t.Fatalf("the task is still reported after its job: %v", st)
	}
}

func TestAnAbandonedJobIsStoppedWithItsRunner(t *testing.T) {
	dir := t.TempDir()
	sys := &fakeSystem{clock: newClock(), looks: repeat(look{true, true}, 5000), task: 5, peak: 700, stopLooks: 2}
	c := newCycle(t, dir, sys, sys.clock.stop(100000))
	assign(t, dir, nil)
	a, _ := c.WaitAssignment()
	write(t, filepath.Join(dir, "run/ci.abandon"), "ci-1-ci-1-7")
	if !c.Serve(a) {
		t.Fatal("serve failed")
	}
	if !slices.Contains(sys.calls, "stop") || sys.exitedAt.IsZero() {
		t.Fatalf("calls %v", sys.calls)
	}
	// Its job ran, however short: measured, not unused.
	if last := c.Last(); last.Task != 5 || last.Unused {
		t.Fatalf("last %+v", last)
	}
	if exists(filepath.Join(dir, "run/ci.abandon")) {
		t.Fatal("the abandon request is left")
	}
}

func TestAnAbandonOfAnotherAssignmentIsIgnored(t *testing.T) {
	dir := t.TempDir()
	sys := &fakeSystem{clock: newClock(), looks: append(repeat(look{true, true}, 5), look{false, false}), task: 5}
	c := newCycle(t, dir, sys, sys.clock.stop(1000))
	assign(t, dir, nil)
	a, _ := c.WaitAssignment()
	write(t, filepath.Join(dir, "run/ci.abandon"), "ci-1-ci-1-6")
	c.Serve(a)
	if slices.Contains(sys.calls, "stop") {
		t.Fatalf("stopped for another assignment: %v", sys.calls)
	}
}

func TestAStaleAbandonIsDroppedAtTheNextAssignment(t *testing.T) {
	dir := t.TempDir()
	sys := &fakeSystem{clock: newClock()}
	c := newCycle(t, dir, sys, sys.clock.stop(100))
	write(t, filepath.Join(dir, "run/ci.abandon"), "ci-1-ci-1-7")
	assign(t, dir, nil)
	if _, ok := c.WaitAssignment(); !ok || exists(filepath.Join(dir, "run/ci.abandon")) {
		t.Fatal("a stale abandon request was kept for the next assignment")
	}
}

func TestAbandonCommand(t *testing.T) {
	dir := hostDir(t)
	if code, out := command(dir, "abandon ci ci-1-ci-1-7", ""); code != 1 || !strings.Contains(out, "does not hold") {
		t.Fatalf("abandon of a foreign assignment = %d %s", code, out)
	}
	write(t, filepath.Join(dir, "run/ci.json"),
		`{"state": "running", "assignment": "ci-1-ci-1-7", "task": 4242, "repo": "alice/app", "last": {}}`)
	if code, out := command(dir, "abandon ci ci-1-ci-1-7", ""); code != 0 {
		t.Fatalf("abandon = %d %s", code, out)
	}
	if data, _ := os.ReadFile(filepath.Join(dir, "run/ci.abandon")); string(data) != "ci-1-ci-1-7" {
		t.Fatalf("abandon file %q", data)
	}
	code, out := command(dir, "status", "")
	if code != 0 || !strings.Contains(out, `"task":4242`) || !strings.Contains(out, `"repo":"alice/app"`) {
		t.Fatalf("status = %d %s", code, out)
	}
	if code, out := command(dir, "abandon ci ../x", ""); code != 1 || !strings.Contains(out, "usage") {
		t.Fatalf("abandon of a name out of shape = %d %s", code, out)
	}
}
