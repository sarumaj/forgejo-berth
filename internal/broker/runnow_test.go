// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"reflect"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

func TestRepoScope(t *testing.T) {
	shared := Offer{GlobalScope, []string{"docker"}}
	trusted := Offer{"user:alice", []string{"ubuntu-latest"}}
	for _, tc := range []struct {
		name      string
		offer     Offer
		job       Job
		scope     string
		class     string
		covers    Job
		coversNot Job
	}{
		{"a shared offer narrows to the repository, shared", shared, job(1, repo("carol/site"), runsOn("docker")),
			"repo:carol/site", "shared", job(2, repo("carol/site"), runsOn("docker")), job(3, repo("carol/other"), runsOn("docker"))},
		{"a trusted offer narrows to the repository, trusted", trusted, job(1),
			"trusted-repo:alice/app", "trusted", job(2), job(3, repo("alice/other"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := RepoScope(tc.offer, tc.job)
			if got.Scope != tc.scope || !reflect.DeepEqual(got.Labels, tc.offer.Labels) {
				t.Fatalf("RepoScope = %+v, want scope %s with the offer's labels", got, tc.scope)
			}
			if c := Class(got.Scope); c != tc.class {
				t.Fatalf("Class(%s) = %s, want %s", got.Scope, c, tc.class)
			}
			if !Covers(got, tc.covers) || Covers(got, tc.coversNot) {
				t.Fatalf("a repository's runner covers exactly its repository's jobs of its labels")
			}
			if ScopeRepo(got.Scope) != tc.job.Repo || ScopeRepo("user:alice") != "" || ScopeRepo(GlobalScope) != "" {
				t.Fatalf("ScopeRepo(%s) = %q", got.Scope, ScopeRepo(got.Scope))
			}
		})
	}
}

// urgent marks a job to run now; withRoom lets it stop running jobs.
func urgent(j *Job)   { j.Urgent = true }
func withRoom(j *Job) { j.Urgent, j.MakeRoom = true, true }

func decisionOf(ds []Decision, id int64) Decision {
	for _, d := range ds {
		if d.Job.ID == id {
			return d
		}
	}
	return Decision{}
}

func runningSlot(host, container, assignment string) provider.Slot {
	return provider.Slot{Host: host, Container: container, State: provider.Running, Assignment: assignment}
}

func since(a Assignment, t float64) Assignment { a.Since = t; return a }

func TestRunNow(t *testing.T) {
	// One host of 6000 MiB (ci-2).
	cfg := oneHost(t, "ci-2")
	needs := fixed(map[int64]int{1: 3000, 2: 3000, 3: 1000})

	t.Run("an urgent job goes ahead of older ones, with a runner of its repository", func(t *testing.T) {
		jobs := []Job{job(1), job(2, repo("alice/other"), urgent)}
		placements, decisions := Explain(jobs, ready("ci-2/a"), nil, needs, cfg, waits(map[int64]float64{1: 300, 2: 5}, 0), nil)
		got := summary(placements)
		if len(got) != 1 || got[0].Job != 2 || got[0].Scope != "trusted-repo:alice/other" || got[0].Candidates != "[2]" {
			t.Fatalf("placed %+v; want job 2 alone, on a runner of alice/other", got)
		}
		if d := decisionOf(decisions, 1); d.Outcome != Waiting {
			t.Fatalf("the older job: %s, want waiting for the next slot", d.Outcome)
		}
	})

	t.Run("an urgent job's runner reserves for the older jobs of its repository it may get", func(t *testing.T) {
		jobs := []Job{job(1, runsOn("docker")), job(2, urgent)}
		got := summary(Schedule(jobs, ready("ci-2/a"), nil, fixed(map[int64]int{1: 4000, 2: 1000}), cfg, waits(map[int64]float64{1: 300, 2: 5}, 0), nil))
		if len(got) != 1 || got[0].Job != 2 || got[0].ReserveMiB != 1000 || got[0].Candidates != "[2]" {
			t.Fatalf("placed %+v; a docker job is not among an ubuntu-latest runner's", got)
		}
		jobs = []Job{job(1), job(2, urgent)}
		got = summary(Schedule(jobs, ready("ci-2/a"), nil, fixed(map[int64]int{1: 4000, 2: 1000}), cfg, waits(map[int64]float64{1: 300, 2: 5}, 0), nil))
		if len(got) != 1 || got[0].ReserveMiB != 4000 || got[0].Candidates != "[1 2]" {
			t.Fatalf("placed %+v; Forgejo hands the repository's runner its older job first: reserve for it", got)
		}
	})

	t.Run("an urgent job that does not fit holds a host at once", func(t *testing.T) {
		jobs := []Job{job(2, urgent), job(3, repo("carol/site"), runsOn("docker"))}
		slots := append(ready("ci-2/b"), runningSlot("ci-2", "a", "x"))
		assignments := []Assignment{running("x", "ci-2", "a", "global", 5000, false, "docker")}
		placements, decisions := Explain(jobs, slots, assignments, needs, cfg, waits(nil, 10), nil)
		if len(placements) != 0 {
			t.Fatalf("placed %+v; the held host takes nothing else", summary(placements))
		}
		d := decisionOf(decisions, 2)
		if d.Outcome != Holding || d.Host != "ci-2" || d.StarveIn != 0 || len(d.Stop) != 0 {
			t.Fatalf("the urgent job: %+v; want holding ci-2 now, stopping nothing", d)
		}
	})

	t.Run("an urgent job holds a host with slots, not one without (or that did not answer)", func(t *testing.T) {
		two := testConfig(t)
		jobs := []Job{job(2, withRoom)}
		slots := []provider.Slot{runningSlot("ci-1", "a", "x")}
		assignments := []Assignment{running("x", "ci-1", "a", "user:alice", 6000, false, "ubuntu-latest")}
		_, decisions := Explain(jobs, slots, assignments, needs, two, waits(nil, 10), nil)
		if d := decisionOf(decisions, 2); d.Outcome != Holding || d.Host != "ci-1" || !reflect.DeepEqual(d.Stop, []string{"x"}) {
			t.Fatalf("the urgent job: %+v; want ci-1 held (ci-2 has no slot), x stopped", d)
		}
	})

	t.Run("with make room, the youngest running jobs are stopped until it fits", func(t *testing.T) {
		jobs := []Job{job(2, withRoom)}
		slots := append(ready("ci-2/c"), runningSlot("ci-2", "a", "old"), runningSlot("ci-2", "b", "young"))
		assignments := []Assignment{
			since(running("old", "ci-2", "a", "global", 2500, false, "docker"), 100),
			since(running("young", "ci-2", "b", "global", 2500, false, "docker"), 200),
		}
		_, decisions := Explain(jobs, slots, assignments, needs, cfg, waits(nil, 10), nil)
		if d := decisionOf(decisions, 2); d.Outcome != Holding || !reflect.DeepEqual(d.Stop, []string{"young"}) {
			t.Fatalf("the urgent job: %+v; want the younger job stopped", d)
		}
	})

	t.Run("a runner on its way, another urgent job's or not yet running, is not stopped", func(t *testing.T) {
		jobs := []Job{job(2, withRoom)}
		slots := append(ready("ci-2/c"), runningSlot("ci-2", "a", "urgent"),
			provider.Slot{Host: "ci-2", Container: "b", State: provider.Assigned, Assignment: "coming"})
		assignments := []Assignment{
			since(running("urgent", "ci-2", "a", "repo:carol/site", 2500, false, "docker"), 100),
			since(running("coming", "ci-2", "b", "global", 2500, false, "docker"), 200),
		}
		_, decisions := Explain(jobs, slots, assignments, needs, cfg, waits(nil, 10), nil)
		if d := decisionOf(decisions, 2); d.Outcome != Holding || len(d.Stop) != 0 {
			t.Fatalf("the urgent job: %+v; want nothing stopped", d)
		}
	})

	t.Run("claims follow Forgejo's order: a runner on its way takes the older job, not the urgent one", func(t *testing.T) {
		jobs := []Job{job(1, repo("carol/site"), runsOn("docker")), job(2, repo("carol/web"), runsOn("docker"), urgent)}
		slots := append(ready("ci-2/b"), provider.Slot{Host: "ci-2", Container: "a", State: provider.Assigned, Assignment: "g"})
		assignments := []Assignment{running("g", "ci-2", "a", "global", 1000, false, "docker")}
		placements, decisions := Explain(jobs, slots, assignments, fixed(map[int64]int{1: 1000, 2: 1000}), cfg, waits(map[int64]float64{1: 300, 2: 5}, 0), nil)
		if d := decisionOf(decisions, 1); d.Outcome != Claimed {
			t.Fatalf("the older job: %s, want claimed by the runner on its way", d.Outcome)
		}
		got := summary(placements)
		if len(got) != 1 || got[0].Job != 2 || got[0].Scope != "repo:carol/web" {
			t.Fatalf("placed %+v; want the urgent job on a runner of its repository", got)
		}
	})

	t.Run("without urgent jobs nothing changes", func(t *testing.T) {
		jobs := []Job{job(1), job(2, repo("alice/other"))}
		got := summary(Schedule(jobs, ready("ci-2/a"), nil, needs, cfg, waits(map[int64]float64{1: 300, 2: 5}, 0), nil))
		if len(got) != 1 || got[0].Job != 1 || got[0].Scope != "user:alice" {
			t.Fatalf("placed %+v; want the oldest on its owner's runner", got)
		}
	})
}
