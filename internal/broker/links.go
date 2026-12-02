// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"context"
	"maps"
	"slices"

	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

const (
	// linkRuns are the runs whose jobs' pages one look reads at most; linkRetry is the time
	// before a run is read again (seconds), when its jobs' pages were not all found.
	linkRuns  = 10
	linkRetry = 300.0
)

// ref names a job, with its page where it is known.
func (b *Broker) ref(j Job) JobRef {
	return JobRef{ID: j.ID, RunID: j.RunID, Repo: j.Repo, Name: j.Name, URL: b.links[j.ID]}
}

// linkJobs finds the pages of the waiting jobs and of the runners' jobs, a run's jobs at a
// time, and forgets those of the others. Only with a Forge that tells them; the status page
// names a job without its page until then.
func (b *Broker) linkJobs(ctx context.Context, jobs []Job, now float64) {
	linker, ok := b.forge.(JobLinker)
	if !ok {
		return
	}
	known := map[int64]Job{}
	for _, j := range jobs {
		known[j.ID] = j
	}
	for _, a := range b.assigned {
		for _, j := range a.Candidates {
			known[j.ID] = j
		}
	}
	runs := map[int64]string{}
	for _, j := range known {
		if _, ok := b.links[j.ID]; !ok && j.RunID > 0 && j.Repo != "" {
			runs[j.RunID] = j.Repo
		}
	}
	looked := 0
	for _, run := range slices.Sorted(maps.Keys(runs)) {
		if looked >= linkRuns {
			break
		}
		if t, ok := b.linkTried[run]; ok && now-t < linkRetry {
			continue
		}
		b.linkTried[run] = now
		looked++
		links, err := linker.JobLinks(ctx, runs[run], run)
		if err != nil {
			b.log.Debug("the run's jobs' pages were not read", "repo", runs[run], "run", run, "error", err)
			continue
		}
		for id, link := range links {
			if _, ok := known[id]; ok {
				b.links[id] = link
			}
		}
	}
	maps.DeleteFunc(b.links, func(id int64, _ string) bool { _, ok := known[id]; return !ok })
	maps.DeleteFunc(b.linkTried, func(run int64, t float64) bool { _, ok := runs[run]; return !ok && now-t >= linkRetry })
}

// watchRunning notes since when each assignment's runner runs a job, and forgets the tasks
// of those that no longer do.
func (b *Broker) watchRunning(seen []provider.Slot, now float64) {
	running := map[string]bool{}
	for _, s := range seen {
		if s.State == provider.Running && s.Assignment != "" {
			running[s.Assignment] = true
			if _, ok := b.runningSince[s.Assignment]; !ok {
				b.runningSince[s.Assignment] = now
			}
		}
	}
	maps.DeleteFunc(b.runningSince, func(id string, _ float64) bool { return !running[id] })
	maps.DeleteFunc(b.tasks, func(id string, _ Task) bool { return !running[id] })
}

// runningJob says what an assignment's runner runs: its task as Forgejo told it, the job
// among its candidates of that name (for the job's own page), else the run's page.
func (b *Broker) runningJob(a Assignment, s provider.Slot) *RunningState {
	if s.State != provider.Running {
		return nil
	}
	r := &RunningState{Task: s.RunningTask, Repo: s.RunningRepo, Since: int64(b.runningSince[a.ID])}
	if t, ok := b.tasks[a.ID]; ok {
		r.Name, r.Title, r.RunNumber, r.Status, r.URL = t.Name, t.Title, t.RunNumber, t.Status, t.URL
		for _, j := range a.Candidates {
			if j.Name == t.Name && j.Repo == s.RunningRepo && b.links[j.ID] != "" {
				r.URL = b.links[j.ID]
				break
			}
		}
	}
	return r
}
