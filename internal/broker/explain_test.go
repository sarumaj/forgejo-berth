// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"reflect"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/config"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// TestExplain pins the reasons Explain gives; the placements are Schedule's (TestSchedule).
func TestExplain(t *testing.T) {
	cfg := testConfig(t)
	capped := testConfig(t)
	capped.Hosts[1].MaxJobs = 1
	runningSlot := func(host, container, assignment string) provider.Slot {
		return provider.Slot{Host: host, Container: container, State: provider.Running, Assignment: assignment}
	}
	onTheWay := func(host, container, assignment string) provider.Slot {
		return provider.Slot{Host: host, Container: container, State: provider.Assigned, Assignment: assignment}
	}
	for _, tc := range []struct {
		name        string
		cfg         *config.Config
		jobs        []Job
		slots       []provider.Slot
		assignments []Assignment
		needs       map[int64]int
		waited      WaitedFunc
		want        []Decision
	}{
		{
			name:  "a placed job says where",
			cfg:   cfg,
			jobs:  []Job{job(1)},
			slots: ready("ci-2/b"),
			needs: map[int64]int{1: 1000},
			want: []Decision{{Job: job(1), Outcome: Placed, Host: "ci-2", Container: "b", ReserveMiB: 1000,
				Reason: "a runner starts on ci-2/b"}},
		},
		{
			name:  "a younger job goes ahead of an older one no host fits",
			cfg:   cfg,
			jobs:  []Job{job(1, runsOn("ubuntu-latest", "gpu")), job(2)},
			slots: ready("ci-2/b"),
			needs: map[int64]int{1: 100, 2: 100},
			want: []Decision{
				{Job: job(1, runsOn("ubuntu-latest", "gpu")), Outcome: Waiting, ReserveMiB: 100, StarveIn: 600,
					Reason: "no host fits it now; younger jobs may go ahead",
					Hosts:  map[string]string{"ci-1": "no ready slot", "ci-2": "lacks a label it asks for"}},
				{Job: job(2), Outcome: Placed, Host: "ci-2", Container: "b", ReserveMiB: 100,
					Reason: "a runner starts on ci-2/b"},
			},
		},
		{
			name: "a job no runner may take is unservable",
			cfg:  cfg,
			jobs: []Job{job(1, runsOn("macos-latest"))},
			want: []Decision{{Job: job(1, runsOn("macos-latest")), Outcome: Unservable,
				Reason: "no runner may take its labels"}},
		},
		{
			name:        "a job a runner on its way covers is claimed",
			cfg:         cfg,
			jobs:        []Job{job(1)},
			slots:       []provider.Slot{onTheWay("ci-1", "a", "x")},
			assignments: []Assignment{running("x", "ci-1", "a", "user:alice", 1000, false, "ubuntu-latest")},
			want: []Decision{{Job: job(1), Outcome: Claimed,
				Reason: "a runner on its way will take it: x"}},
		},
		{
			name:        "a waiting job says why each host does not fit",
			cfg:         capped,
			jobs:        []Job{job(1)},
			slots:       append(ready("ci-1/b", "ci-2/b"), runningSlot("ci-1", "a", "x"), runningSlot("ci-2", "a", "y")),
			assignments: []Assignment{running("x", "ci-1", "a", "user:alice", 5000, false), running("y", "ci-2", "a", "user:alice", 100, false)},
			needs:       map[int64]int{1: 2000},
			waited:      waits(nil, 60),
			want: []Decision{{Job: job(1), Waited: 60, Outcome: Waiting, ReserveMiB: 2000, StarveIn: 540,
				Reason: "no host fits it now; younger jobs may go ahead",
				Hosts: map[string]string{"ci-1": "memory: needs 2000 MiB, 1000 MiB free",
					"ci-2": "max_jobs reached (1)"}}},
		},
		{
			name:        "an unknown job waits for an empty host",
			cfg:         cfg,
			jobs:        []Job{job(1)},
			slots:       append(ready("ci-1/b"), runningSlot("ci-1", "a", "x")),
			assignments: []Assignment{running("x", "ci-1", "a", "user:alice", 100, false)},
			want: []Decision{{Job: job(1), Outcome: Waiting, ReserveMiB: cfg.Estimate.FloorMiB, Exclusive: true,
				StarveIn: 600, Reason: "no host fits it now; younger jobs may go ahead",
				Hosts: map[string]string{"ci-1": "its job is unknown and needs a host alone; 1 running",
					"ci-2": "no ready slot"}}},
		},
		{
			name:        "a starving job holds a host, and a younger job hears why",
			cfg:         cfg,
			jobs:        []Job{job(1), job(2, named("small"))},
			slots:       append(ready("ci-1/b", "ci-2/b"), runningSlot("ci-1", "a", "x"), runningSlot("ci-2", "a", "y")),
			assignments: []Assignment{running("x", "ci-1", "a", "user:alice", 3000, false), running("y", "ci-2", "a", "user:alice", 2000, false)},
			needs:       map[int64]int{1: 5000, 2: 500},
			waited:      waits(map[int64]float64{1: 700}, 0),
			want: []Decision{
				{Job: job(1), Waited: 700, Outcome: Holding, Host: "ci-2", ReserveMiB: 5000,
					Reason: "it has waited past starve_minutes: ci-2 takes nothing else until it fits",
					Hosts: map[string]string{"ci-1": "memory: needs 5000 MiB, 3000 MiB free",
						"ci-2": "memory: needs 5000 MiB, 4000 MiB free"}},
				// Its runner could get the older job 1 as well, so it needs what that needs.
				{Job: job(2, named("small")), Outcome: Waiting, ReserveMiB: 5000, StarveIn: 600,
					Reason: "no host fits it now; younger jobs may go ahead",
					Hosts: map[string]string{"ci-1": "memory: needs 5000 MiB, 3000 MiB free",
						"ci-2": "held for the starving job 1"}},
			},
		},
		{
			name:  "a job asking for a feature looks at its host only",
			cfg:   cfg,
			jobs:  []Job{job(1, runsOn("ubuntu-latest", "gpu"))},
			slots: ready("ci-2/b"),
			needs: map[int64]int{1: 100},
			want: []Decision{{Job: job(1, runsOn("ubuntu-latest", "gpu")), Outcome: Waiting, ReserveMiB: 100,
				StarveIn: 600, Reason: "no host fits it now; younger jobs may go ahead",
				Hosts: map[string]string{"ci-1": "no ready slot", "ci-2": "lacks a label it asks for"}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, got := Explain(tc.jobs, tc.slots, tc.assignments, fixed(tc.needs), tc.cfg, tc.waited, nil)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("decisions\n got %+v\nwant %+v", got, tc.want)
			}
		})
	}
}
