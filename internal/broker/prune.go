// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

// pruneRunsPerTick caps how many distinct waiting runs one look inspects in Forgejo.
const pruneRunsPerTick = 10

// PruneReasons are the reasons a waiting run may be cancelled as obsolete.
var PruneReasons = []string{"pr_closed", "pr_superseded", "branch_deleted", "branch_superseded"}

// Run is a workflow run's metadata used to tell whether a waiting run is already obsolete.
type Run struct {
	ID         int64
	RunNumber  int64
	WorkflowID string
	// Event is Forgejo's workflow event (push, pull_request, pull_request_target, schedule, ...).
	Event string
	// PRNumber is the pull request's number for pull_request / pull_request_target runs (0 otherwise).
	PRNumber int64
	// Branch is the branch name for branch push runs (from refs/heads/<branch>); empty for tags
	// and other events so tag releases are never mistaken for deleted branches.
	Branch string
	// Ref is the run's git ref (refs/heads/<branch>, refs/tags/<tag>, refs/pull/<n>/head),
	// else Forgejo's short name of it where it does not tell which (see RefName).
	Ref        string
	CommitSHA  string
	RefDeleted bool
	Status     string
	URL        string
}

// PullRequest is a pull request's state and head commit.
type PullRequest struct {
	State   string
	HeadSHA string
}

// RunPruner is a Forge that inspects a waiting run's pull request, branch or workflow
// history and cancels runs that are already obsolete.
type RunPruner interface {
	Run(ctx context.Context, repo string, id int64) (Run, bool, error)
	PullRequest(ctx context.Context, repo string, number int64) (PullRequest, bool, error)
	BranchExists(ctx context.Context, repo, branch string) (bool, error)
	HasNewerRun(ctx context.Context, repo string, run Run) (bool, error)
	CancelRun(ctx context.Context, repo string, id int64) error
}

// pruneObsolete cancels waiting runs that are already obsolete before the scheduler assigns
// runners to them, and returns the jobs that still wait. Runs with a job marked to run now
// are never pruned. In shadow mode it only logs what it would cancel and leaves jobs untouched.
func (b *Broker) pruneObsolete(ctx context.Context, jobs []Job, now float64) []Job {
	if !b.cfg.Prune.Enabled() {
		return jobs
	}
	pruner, ok := b.forge.(RunPruner)
	if !ok {
		return jobs
	}
	byRun := map[int64][]Job{}
	for _, j := range jobs {
		if j.RunID > 0 && j.Repo != "" {
			byRun[j.RunID] = append(byRun[j.RunID], j)
		}
	}
	markedRuns := b.markedRuns(byRun)
	cancelled := map[int64]bool{}
	checked := 0
	for _, runID := range slices.Sorted(maps.Keys(byRun)) {
		if checked >= pruneRunsPerTick {
			break
		}
		if markedRuns[runID] {
			continue
		}
		if t, ok := b.pruneChecked[runID]; ok && now-t < b.cfg.Prune.CheckSeconds {
			continue
		}
		b.pruneChecked[runID] = now
		checked++

		runJobs := byRun[runID]
		repo := runJobs[0].Repo
		run, ok := b.pruneRunCache[runID]
		if !ok {
			var found bool
			var err error
			run, found, err = pruner.Run(ctx, repo, runID)
			if err != nil {
				b.log.Debug("waiting run was not looked up for pruning", "repo", repo, "run", runID, "error", err)
				continue
			}
			if !found {
				continue
			}
			b.pruneRunCache[runID] = run
		}
		if run.Status != "" && run.Status != "waiting" && run.Status != "running" && run.Status != "blocked" {
			continue
		}
		reason, detail := b.obsoleteReason(ctx, pruner, repo, run)
		if reason == "" {
			continue
		}
		where := []any{"repo", repo, "run", runID, "reason", reason, "detail", detail}
		if b.shadow {
			if !b.pruneShadow[runID] {
				b.pruneShadow[runID] = true
				b.log.Info("would cancel obsolete run", where...)
			}
			continue
		}
		if err := pruner.CancelRun(ctx, repo, runID); err != nil {
			b.log.Warn("obsolete run was not cancelled", append(where, "error", err)...)
			continue
		}
		cancelled[runID] = true
		b.prunedReasons[reason]++
		first := runJobs[0]
		ref := b.ref(first)
		if ref.URL == "" {
			ref.URL = run.URL
		}
		b.note("pruned", now, Event{
			Job:     &ref,
			Message: "waiting run cancelled: " + detail,
			Detail:  reason,
		})
		b.log.Info("cancelled obsolete run", where...)
	}
	maps.DeleteFunc(b.pruneChecked, func(id int64, _ float64) bool { return len(byRun[id]) == 0 || cancelled[id] })
	maps.DeleteFunc(b.pruneRunCache, func(id int64, _ Run) bool { return len(byRun[id]) == 0 || cancelled[id] })
	maps.DeleteFunc(b.pruneShadow, func(id int64, _ bool) bool { return len(byRun[id]) == 0 })
	if len(cancelled) == 0 {
		return jobs
	}
	kept := make([]Job, 0, len(jobs))
	for _, j := range jobs {
		if !cancelled[j.RunID] {
			kept = append(kept, j)
		}
	}
	return kept
}

// markedRuns returns the run ids that have a job marked to run now.
func (b *Broker) markedRuns(byRun map[int64][]Job) map[int64]bool {
	b.ctl.Lock()
	defer b.ctl.Unlock()
	if len(b.marks) == 0 {
		return nil
	}
	out := map[int64]bool{}
	for runID, runJobs := range byRun {
		for _, j := range runJobs {
			if _, ok := b.marks[j.ID]; ok {
				out[runID] = true
				break
			}
		}
	}
	return out
}

// obsoleteReason returns why a waiting run is already obsolete, or "" when it still matters
// (or when a look fails transiently).
func (b *Broker) obsoleteReason(ctx context.Context, pruner RunPruner, repo string, run Run) (string, string) {
	p := b.cfg.Prune
	switch run.Event {
	case "pull_request", "pull_request_target":
		if !p.ClosedPRs || run.PRNumber <= 0 {
			return "", ""
		}
		pr, found, err := pruner.PullRequest(ctx, repo, run.PRNumber)
		if err != nil {
			b.log.Debug("pull request was not looked up for pruning", "repo", repo, "pr", run.PRNumber, "error", err)
			return "", ""
		}
		if !found {
			return "", ""
		}
		if pr.State == "closed" {
			return "pr_closed", fmt.Sprintf("pull request #%d is closed", run.PRNumber)
		}
		// Only pull_request runs carry the PR head commit in commit_sha; pull_request_target
		// carries the base branch commit, so head comparison does not apply to it.
		if run.Event == "pull_request" && pr.HeadSHA != "" && run.CommitSHA != "" && pr.HeadSHA != run.CommitSHA {
			return "pr_superseded", fmt.Sprintf("pull request #%d moved on to %s", run.PRNumber, shortSHA(pr.HeadSHA))
		}
	case "push":
		if run.Branch == "" {
			return "", ""
		}
		if p.DeletedBranches {
			if run.RefDeleted {
				return "branch_deleted", fmt.Sprintf("branch %s was deleted", run.Branch)
			}
			exists, err := pruner.BranchExists(ctx, repo, run.Branch)
			if err != nil {
				b.log.Debug("branch was not looked up for pruning", "repo", repo, "branch", run.Branch, "error", err)
				return "", ""
			}
			if !exists {
				return "branch_deleted", fmt.Sprintf("branch %s no longer exists", run.Branch)
			}
		}
		if p.SupersededBranches && run.WorkflowID != "" {
			newer, err := pruner.HasNewerRun(ctx, repo, run)
			if err != nil {
				b.log.Debug("newer runs were not looked up for pruning", "repo", repo, "run", run.ID, "error", err)
				return "", ""
			}
			if newer {
				return "branch_superseded", fmt.Sprintf("a newer %s run exists on %s", run.WorkflowID, run.Branch)
			}
		}
	}
	return "", ""
}

func shortSHA(sha string) string {
	if len(sha) > 10 {
		return sha[:10]
	}
	return sha
}
