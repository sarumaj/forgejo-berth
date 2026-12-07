// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// pruneForge extends fakeForge with RunPruner so pruning tests can drive run, PR, branch
// and workflow-history answers directly.
type pruneForge struct {
	*fakeForge
	runs      map[int64]Run
	prs       map[int64]PullRequest
	branches  map[string]bool
	newerRuns map[int64]bool
	runErr    error
	prErr     error
	branchErr error
	newerErr  error
	cancelErr error
	runLooked int
	prLooked  int
	cancelled []int64
}

func newPruneHarness(t *testing.T, extra ...string) (*harness, *pruneForge) {
	t.Helper()
	h := newHarness(t, extra...)
	pf := &pruneForge{
		fakeForge: h.forge,
		runs:      map[int64]Run{},
		prs:       map[int64]PullRequest{},
		branches:  map[string]bool{},
		newerRuns: map[int64]bool{},
	}
	h.Broker.forge = pf
	return h, pf
}

func (p *pruneForge) Run(_ context.Context, _ string, id int64) (Run, bool, error) {
	p.runLooked++
	if p.runErr != nil {
		return Run{}, false, p.runErr
	}
	r, ok := p.runs[id]
	return r, ok, nil
}

func (p *pruneForge) PullRequest(_ context.Context, _ string, number int64) (PullRequest, bool, error) {
	p.prLooked++
	if p.prErr != nil {
		return PullRequest{}, false, p.prErr
	}
	pr, ok := p.prs[number]
	return pr, ok, nil
}

func (p *pruneForge) BranchExists(_ context.Context, _, branch string) (bool, error) {
	if p.branchErr != nil {
		return false, p.branchErr
	}
	return p.branches[branch], nil
}

func (p *pruneForge) HasNewerRun(_ context.Context, _ string, run Run) (bool, error) {
	if p.newerErr != nil {
		return false, p.newerErr
	}
	return p.newerRuns[run.ID], nil
}

func (p *pruneForge) CancelRun(_ context.Context, _ string, id int64) error {
	if p.cancelErr != nil {
		return p.cancelErr
	}
	p.cancelled = append(p.cancelled, id)
	return nil
}

func TestObsoleteRunsArePrunedBeforeScheduling(t *testing.T) {
	allOn := "prune: {closed_prs: true, deleted_branches: true, superseded_branches: true, check_seconds: 60}"
	cases := []struct {
		name      string
		extra     string
		run       Run
		pr        *PullRequest
		branchUp  bool
		newer     bool
		wantPrune string
	}{
		{
			name:      "closed pull request",
			extra:     allOn,
			run:       Run{ID: 10, WorkflowID: "ci.yml", Event: "pull_request", PRNumber: 7, CommitSHA: "aaa", Status: "waiting", URL: "https://forgejo.example.org/alice/app/actions/runs/1"},
			pr:        &PullRequest{State: "closed", HeadSHA: "aaa"},
			wantPrune: "pr_closed",
		},
		{
			name:      "open pull request moved to newer commit",
			extra:     allOn,
			run:       Run{ID: 10, WorkflowID: "ci.yml", Event: "pull_request", PRNumber: 7, CommitSHA: "aaa", Status: "waiting"},
			pr:        &PullRequest{State: "open", HeadSHA: "bbb1234567890"},
			wantPrune: "pr_superseded",
		},
		{
			name:     "open pull request at matching commit",
			extra:    allOn,
			run:      Run{ID: 10, WorkflowID: "ci.yml", Event: "pull_request", PRNumber: 7, CommitSHA: "aaa", Status: "waiting"},
			pr:       &PullRequest{State: "open", HeadSHA: "aaa"},
			branchUp: true,
		},
		{
			name:      "closed pull_request_target is pruned",
			extra:     allOn,
			run:       Run{ID: 10, WorkflowID: "ci.yml", Event: "pull_request_target", PRNumber: 7, CommitSHA: "base", Status: "waiting"},
			pr:        &PullRequest{State: "closed", HeadSHA: "head"},
			wantPrune: "pr_closed",
		},
		{
			name:  "open pull_request_target does not compare head SHA against base commit",
			extra: allOn,
			run:   Run{ID: 10, WorkflowID: "ci.yml", Event: "pull_request_target", PRNumber: 7, CommitSHA: "base", Status: "waiting"},
			pr:    &PullRequest{State: "open", HeadSHA: "head"},
		},
		{
			name:      "deleted branch via RefDeleted flag",
			extra:     allOn,
			run:       Run{ID: 10, WorkflowID: "ci.yml", Event: "push", Branch: "renovate/patch", RefDeleted: true, Status: "waiting"},
			branchUp:  true,
			wantPrune: "branch_deleted",
		},
		{
			name:      "deleted branch via 404 lookup",
			extra:     allOn,
			run:       Run{ID: 10, WorkflowID: "ci.yml", Event: "push", Branch: "renovate/patch", Status: "waiting"},
			branchUp:  false,
			wantPrune: "branch_deleted",
		},
		{
			name:      "superseded branch push",
			extra:     allOn,
			run:       Run{ID: 10, WorkflowID: "ci.yml", Event: "push", Branch: "main", Status: "waiting"},
			branchUp:  true,
			newer:     true,
			wantPrune: "branch_superseded",
		},
		{
			name:     "superseded branch ignored when rule is off",
			extra:    "prune: {closed_prs: true, deleted_branches: true}",
			run:      Run{ID: 10, WorkflowID: "ci.yml", Event: "push", Branch: "main", Status: "waiting"},
			branchUp: true,
			newer:    true,
		},
		{
			name:     "branch push without newer run of same workflow is kept (path-filtered workflow)",
			extra:    allOn,
			run:      Run{ID: 10, WorkflowID: "docs.yml", Event: "push", Branch: "main", Status: "waiting"},
			branchUp: true,
			newer:    false,
		},
		{
			name:     "tag push has empty Branch and is never pruned",
			extra:    allOn,
			run:      Run{ID: 10, WorkflowID: "release.yml", Event: "push", Branch: "", Status: "waiting"},
			branchUp: false,
			newer:    true,
		},
		{
			name:     "schedule run is never pruned",
			extra:    allOn,
			run:      Run{ID: 10, WorkflowID: "regenerate.yml", Event: "schedule", Branch: "main", Status: "waiting"},
			branchUp: false,
			newer:    true,
		},
		{
			name:     "workflow_dispatch run is never pruned",
			extra:    allOn,
			run:      Run{ID: 10, WorkflowID: "deploy.yml", Event: "workflow_dispatch", Branch: "main", Status: "waiting"},
			branchUp: false,
			newer:    true,
		},
		{
			name:     "pruning off by default leaves closed PR alone",
			extra:    "",
			run:      Run{ID: 10, WorkflowID: "ci.yml", Event: "pull_request", PRNumber: 7, Status: "waiting"},
			pr:       &PullRequest{State: "closed", HeadSHA: "aaa"},
			branchUp: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, pf := newPruneHarness(t, tc.extra)
			h.slots.slots["ci-1"] = ready("ci-1/a")
			pf.jobs = []Job{job(1)}
			pf.runs[10] = tc.run
			if tc.pr != nil {
				pf.prs[tc.run.PRNumber] = *tc.pr
			}
			if tc.run.Branch != "" {
				pf.branches[tc.run.Branch] = tc.branchUp
			}
			pf.newerRuns[10] = tc.newer

			h.tick(t)

			if tc.wantPrune == "" {
				if len(pf.cancelled) != 0 {
					t.Fatalf("cancelled %v, want none", pf.cancelled)
				}
				if len(pf.registered) != 1 {
					t.Fatalf("registered %d runners, want 1", len(pf.registered))
				}
				return
			}
			if !reflect.DeepEqual(pf.cancelled, []int64{10}) {
				t.Fatalf("cancelled %v, want [10]", pf.cancelled)
			}
			if len(pf.registered) != 0 {
				t.Fatalf("registered %d runners for a pruned run, want 0", len(pf.registered))
			}
			snap := h.Snapshot()
			if snap.Waiting != 0 {
				t.Fatalf("state waiting=%d, want 0 after pruning", snap.Waiting)
			}
			if snap.Counts["pruned"] != 1 || snap.Pruned[tc.wantPrune] != 1 {
				t.Fatalf("counts=%v pruned=%v, want 1 for %s", snap.Counts, snap.Pruned, tc.wantPrune)
			}
			metrics := snap.Metrics()
			wantMetric := fmt.Sprintf(`forgejo_berth_pruned_runs_total{reason=%q} 1`, tc.wantPrune)
			if !strings.Contains(metrics, wantMetric) {
				t.Errorf("metrics lack %s:\n%s", wantMetric, metrics)
			}
		})
	}
}

func TestMultiJobObsoleteRunIsCancelledOnceAndDropsAllItsJobs(t *testing.T) {
	h, pf := newPruneHarness(t, "prune: {closed_prs: true}")
	h.slots.slots["ci-1"] = ready("ci-1/a", "ci-1/b")
	j1 := job(1, named("lint"))
	j2 := job(2, named("test"))
	j2.RunID = j1.RunID
	pf.jobs = []Job{j1, j2}
	pf.runs[j1.RunID] = Run{ID: j1.RunID, Event: "pull_request", PRNumber: 42, Status: "waiting"}
	pf.prs[42] = PullRequest{State: "closed"}

	h.tick(t)

	if !reflect.DeepEqual(pf.cancelled, []int64{j1.RunID}) {
		t.Fatalf("cancelled %v, want [%d] once", pf.cancelled, j1.RunID)
	}
	if len(pf.registered) != 0 {
		t.Fatalf("registered %d runners, want 0", len(pf.registered))
	}
}

func TestRunNowProtectsARunFromPruning(t *testing.T) {
	h, pf := newPruneHarness(t, "prune: {closed_prs: true}")
	pf.jobs = []Job{job(1)}
	pf.runs[10] = Run{ID: 10, Event: "pull_request", PRNumber: 7, Status: "waiting"}
	pf.prs[7] = PullRequest{State: "open", HeadSHA: "aaa"}

	h.tick(t) // populates waitingNow while PR is still open
	if err := h.RunNow(1, false, "alice"); err != nil {
		t.Fatal(err)
	}
	pf.prs[7] = PullRequest{State: "closed"}
	h.advance(120)
	h.tick(t)

	if len(pf.cancelled) != 0 {
		t.Fatalf("pruned an urgent run: %v", pf.cancelled)
	}
}

func TestShadowModeOnlyLogsObsoleteRunsOnce(t *testing.T) {
	h, pf := newPruneHarness(t, "shadow: true", "prune: {closed_prs: true, check_seconds: 10}")
	pf.jobs = []Job{job(1)}
	pf.runs[10] = Run{ID: 10, Event: "pull_request", PRNumber: 7, Status: "waiting"}
	pf.prs[7] = PullRequest{State: "closed"}

	h.tick(t)
	h.advance(20)
	h.tick(t)

	if len(pf.cancelled) != 0 {
		t.Fatalf("cancelled in shadow mode: %v", pf.cancelled)
	}
	if n := strings.Count(h.logs.String(), "would cancel obsolete run"); n != 1 {
		t.Fatalf("logged %d times, want once:\n%s", n, h.logs.String())
	}
}

func TestPruneRateLimitsAndCachesRunMetadata(t *testing.T) {
	h, pf := newPruneHarness(t, "prune: {closed_prs: true, check_seconds: 60}")
	pf.jobs = []Job{job(1)}
	pf.runs[10] = Run{ID: 10, Event: "pull_request", PRNumber: 7, Status: "waiting"}
	pf.prs[7] = PullRequest{State: "open", HeadSHA: "aaa"}

	// Five ticks within 25 seconds check the run only once.
	for range 5 {
		h.tick(t)
		h.advance(5)
	}
	if pf.runLooked != 1 || pf.prLooked != 1 {
		t.Fatalf("within check_seconds: runLooked=%d prLooked=%d, want 1, 1", pf.runLooked, pf.prLooked)
	}

	// After check_seconds elapse, PR state is re-checked without re-fetching immutable Run metadata.
	pf.prs[7] = PullRequest{State: "closed"}
	h.advance(60)
	h.tick(t)
	if pf.runLooked != 1 || pf.prLooked != 2 || !reflect.DeepEqual(pf.cancelled, []int64{10}) {
		t.Fatalf("after check_seconds: runLooked=%d prLooked=%d cancelled=%v", pf.runLooked, pf.prLooked, pf.cancelled)
	}
}

func TestPruneChecksAtMostTenOldestRunsPerTick(t *testing.T) {
	h, pf := newPruneHarness(t, "prune: {closed_prs: true, check_seconds: 60}")
	for i := int64(1); i <= 12; i++ {
		j := job(i)
		pf.jobs = append(pf.jobs, j)
		pf.runs[j.RunID] = Run{ID: j.RunID, Event: "pull_request", PRNumber: i, Status: "waiting"}
		pf.prs[i] = PullRequest{State: "closed"}
	}

	h.tick(t)
	if len(pf.cancelled) != pruneRunsPerTick {
		t.Fatalf("first tick cancelled %d runs, want %d", len(pf.cancelled), pruneRunsPerTick)
	}
	// Simulate Forgejo dropping the cancelled runs from WaitingJobs.
	pf.jobs = pf.jobs[pruneRunsPerTick:]
	h.tick(t)
	if len(pf.cancelled) != 12 {
		t.Fatalf("second tick total cancelled %d, want 12", len(pf.cancelled))
	}
}

func TestTransientErrorsNeverCancelARun(t *testing.T) {
	h, pf := newPruneHarness(t, "prune: {closed_prs: true, deleted_branches: true, check_seconds: 10}")
	pf.jobs = []Job{job(1), job(2)}
	pf.runs[10] = Run{ID: 10, Event: "pull_request", PRNumber: 7, Status: "waiting"}
	pf.runs[20] = Run{ID: 20, Event: "push", Branch: "feat/x", Status: "waiting"}
	pf.prErr = errors.New("HTTP 502")
	pf.branchErr = errors.New("HTTP 503")

	h.tick(t)
	if len(pf.cancelled) != 0 {
		t.Fatalf("cancelled on transient errors: %v", pf.cancelled)
	}

	// Once Forgejo recovers, the next check cancels them.
	pf.prErr = nil
	pf.branchErr = nil
	pf.prs[7] = PullRequest{State: "closed"}
	pf.branches["feat/x"] = false
	h.advance(15)
	h.tick(t)
	if !reflect.DeepEqual(pf.cancelled, []int64{10, 20}) {
		t.Fatalf("after recovery cancelled %v, want [10 20]", pf.cancelled)
	}
}
