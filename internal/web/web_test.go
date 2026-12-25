// SPDX-License-Identifier: GPL-3.0-or-later

package web

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

type fixed struct {
	state   broker.State
	healthy bool
}

func (f fixed) Snapshot() broker.State { return f.state }
func (f fixed) Healthy(time.Time) bool { return f.healthy }

// sample is a look with a host busy, a job placed, one waiting and a run learned.
func sample() broker.State {
	now := time.Now().Unix()
	return broker.State{
		LastTick: now - 3, NextTick: now + 7, IntervalSeconds: 10, ForgejoURL: "https://forgejo.example.org",
		Waiting: 2, JobsLearned: 4, Counts: map[string]int{"assigned": 3, "learned": 1},
		Hosts: map[string]broker.HostState{
			"ci-1": {Reachable: true, MemoryMiB: 6000, ReservedMiB: 4500, Slots: []broker.SlotState{
				{Container: "a", State: provider.Running, Assignment: "x", RunningRepo: "alice/app", RunningTask: 9},
				{Container: "b", State: provider.Ready}}},
			"ci-2": {Reachable: false, MemoryMiB: 6000, Slots: []broker.SlotState{}},
		},
		Assignments: []broker.AssignmentState{{ID: "x", Host: "ci-1", Container: "a", Scope: "global",
			Labels: []string{"docker"}, ReserveMiB: 4500, Since: now - 120, CandidateCount: 5,
			Candidates: []broker.JobRef{{ID: 1, Repo: "alice/app", Name: "build"}}}},
		Jobs: []broker.JobState{
			{JobRef: broker.JobRef{ID: 2, Repo: "bob/<site>", Name: "e2e"}, RunsOn: []string{"docker"},
				WaitedSeconds: 200, EstimateMiB: 3000, EstimateSource: "job", ReserveMiB: 3600,
				Outcome: broker.Waiting, Reason: "no host fits it now", StarveIn: 400,
				Hosts: map[string]string{"ci-1": "memory: needs 3600 MiB, 1500 MiB free"}},
		},
		Recent: []broker.RunState{{Repo: "alice/app", Name: "build", Host: "ci-1", At: now - 60, Seconds: 300,
			PeakMiB: 5000, ReservedMiB: 4000}},
	}
}

func get(t *testing.T, path string, src Source) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	Handler(src).ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET %s: %d %s", path, w.Code, w.Body)
	}
	return w
}

func TestThePageShowsTheLook(t *testing.T) {
	state := sample()
	now := strconv.FormatInt(state.LastTick, 10)
	body := get(t, "/", fixed{state, true}).Body.String()
	for _, want := range []string{
		"<!doctype html>", `<noscript><meta http-equiv="refresh" content="10"></noscript>`,
		`last look <span data-ago="` + now + `">3 s ago</span>, next <span data-until="`,
		"Memory reserved: 4.4 GiB of 5.9 GiB", "width:75%",
		`<a class="berth-badge berth-accent" href="#runner-x" title="its runner">a: running</a>`,
		`<a href="https://forgejo.example.org/alice/app/actions">alice/app</a>`, "not answering",
		`<a href="https://forgejo.example.org/bob/%3Csite%3E/actions">bob/&lt;site&gt;</a> · e2e`,
		"memory: needs 3600 MiB, 1500 MiB free", ">in 7 min</span>.", `<details data-job="2">`,
		"and 4 more", `<span class="berth-badge berth-bad">over</span>`,
		`<span class="berth-badge berth-chip berth-ok">assigned</span>`, "<b>3</b>", "Runners assigned",
		"Runs learned",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the page lacks %q", want)
		}
	}
	if strings.Contains(body, "no recent look") {
		t.Error("a healthy broker's page says it is not")
	}
}

func TestThePanelIsAFragment(t *testing.T) {
	w := get(t, "/panel", fixed{sample(), false})
	body := w.Body.String()
	if !strings.HasPrefix(body, `<div class="berth"`) || strings.Contains(body, "<html") {
		t.Fatalf("not a fragment:\n%s", body[:min(200, len(body))])
	}
	// A host page themes it through the custom properties.
	if !strings.Contains(body, "var(--berth-accent,") || !strings.Contains(body, "no recent look") {
		t.Error("the panel lacks its theme hooks or the health")
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Error("the panel may be cached")
	}
}

func TestAnEmptyLook(t *testing.T) {
	body := get(t, "/", fixed{broker.State{}, false}).Body.String()
	for _, want := range []string{`<span data-ago="0">never</span>`, "No job waits.", "No runner is out.", "Nothing learned yet.", "No configuration reported."} {
		if !strings.Contains(body, want) {
			t.Errorf("the page lacks %q", want)
		}
	}
}

func TestTheEventsAreCardsInTheirOrder(t *testing.T) {
	got := events(broker.State{Counts: map[string]int{"zeta": 1, "failed": 2, "assigned": 3, "would_assign": 0}})
	var names []string
	for _, e := range got {
		names = append(names, e.Name)
	}
	if want := "assigned failed zeta"; strings.Join(names, " ") != want {
		t.Errorf("the cards are %q, want %q", strings.Join(names, " "), want)
	}
	if got[1].Class != "berth-bad" || got[2].Label != "zeta" || got[2].Class != "" {
		t.Errorf("the cards are %+v", got)
	}
	if shadow := events(broker.State{Counts: map[string]int{"would_assign": 0}, Shadow: true}); len(shadow) != 1 {
		t.Errorf("in shadow mode the cards are %+v, want would_assign", shadow)
	}
}

func TestDurations(t *testing.T) {
	for s, want := range map[float64]string{0: "0 s", 89: "89 s", 90: "2 min", 3600: "60 min",
		5400: "1 h 30 min", 200000: "2 d", -5: "0 s"} {
		if got := duration(s); got != want {
			t.Errorf("duration(%v) = %q, want %q", s, got, want)
		}
	}
}

func TestTheSectionsAreTabs(t *testing.T) {
	body := get(t, "/panel", fixed{sample(), true}).Body.String()
	for _, want := range []string{
		`id="berth-tab-hosts" data-tab="hosts" checked>`, `<label for="berth-tab-jobs">Waiting jobs <span class="berth-badge">1</span></label>`,
		`<section class="berth-pane berth-pane-learned">`,
		// The script that counts the times and reads the panel again.
		"document.currentScript.closest", "root.dataset.berthSrc",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the panel lacks %q", want)
		}
	}
}

func TestTheTablesSortAndSearch(t *testing.T) {
	body := get(t, "/panel", fixed{sample(), true}).Body.String()
	for _, want := range []string{
		// The script finds the tables, and sorts their numbers by value, not by their text.
		`<div class="berth-box" data-table="jobs">`, `<div class="berth-box" data-table="runners">`,
		`<div class="berth-box" data-table="learned" data-flag-label="Only those over their reserve">`,
		`<td class="berth-num" data-label="Waited" data-sort="200"><span data-elapsed=`,
		`<td class="berth-num" data-label="Estimate" data-sort="3000">`,
		`<td class="berth-num" data-label="Took" data-sort="300">5 min</td>`,
		`<td class="berth-num" data-label="Reserved" data-sort="4000">`,
		// The runs over their reserve can be shown alone.
		`<tr data-refs="" data-flag>`, "data-flag-label",
		`querySelectorAll(".berth-box[data-table]")`, "localStorage",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the panel lacks %q", want)
		}
	}
	state := sample()
	state.Assignments[0].Exclusive = true
	state.Recent[0].ReservedMiB = 0
	body = get(t, "/panel", fixed{state, true}).Body.String()
	// A job that holds a host alone sorts after every reservation.
	if strings.Count(body, `data-sort="Infinity"`) != 2 {
		t.Error("a host held alone does not sort last")
	}
}

// detailed is the sample with what the broker found besides: pages, a running job, a cycle,
// a back-off, estimates and events.
func detailed() broker.State {
	s := sample()
	s.Version, s.Started = "v1.2.3", s.LastTick-7200
	s.Hosts["ci-1"].Slots[0].Cycle = &provider.CycleStats{Container: "a", Jobs: 12, Failures: 2, LastResetSeconds: 40}
	s.Assignments[0].SlotState = provider.Running
	s.Assignments[0].Running = &broker.RunningState{Task: 9, Repo: "alice/app", Name: "build", Title: "fix: <it>",
		RunNumber: 56, URL: "https://forgejo.example.org/alice/app/actions/runs/56/jobs/0", Since: s.LastTick - 300}
	s.Jobs[0].URL = "https://forgejo.example.org/bob/site/actions/runs/3/jobs/1"
	s.Recent[0].URL, s.Recent[0].Ended = "javascript:alert(1)", "failure"
	s.Backoffs = []broker.BackoffState{{JobID: 2, Unused: 3, BackedOff: true, Until: s.LastTick + 600}}
	s.Estimates = map[string]int{"job": 1, "none": 2}
	s.EventsHour, s.EventsDay = map[string]int{"learned": 1}, map[string]int{"learned": 1, "assigned": 2}
	s.Events = []broker.Event{{At: s.LastTick - 60, Kind: "learned", Message: "success: a peak of 5000 MiB in 300 s",
		Host: "ci-1", Container: "a", Job: &broker.JobRef{Repo: "alice/app", Name: "build",
			URL: "https://forgejo.example.org/alice/app/actions/runs/55/jobs/0"}, Detail: "reserves 4000 MiB"}}
	return s
}

func TestThePageShowsWhatTheBrokerFound(t *testing.T) {
	body := get(t, "/panel", fixed{detailed(), true}).Body.String()
	for _, want := range []string{
		"forgejo-berth v1.2.3, started <span data-ago=",
		// The slot's cycle, and the runner's job with its page.
		`12 jobs, last reset 40 s`, `<span class="berth-badge berth-warn">2 failed in a row</span>`,
		`<tr data-runner="x" data-refs="">`, `<span class="berth-badge berth-accent">running</span>`,
		`<a href="https://forgejo.example.org/alice/app/actions/runs/56/jobs/0">build</a>`, "fix: &lt;it&gt; #56",
		`for <span data-elapsed=`, ">5 min</span>",
		// The waiting job's page, its back-off, the estimates.
		`<a href="https://forgejo.example.org/bob/site/actions/runs/3/jobs/1">e2e</a>`,
		"3 of its runners in a row went unused; tried again <span data-until=",
		"Estimates: 1 from the job&#39;s runs, 2 unknown (a host alone each).",
		// A run's end; a page that is no web address is not linked.
		`<span class="berth-badge berth-bad">failure</span>`, "alice/app</a> · build </td>",
		// The event cards open dialogs that list their events.
		`<button type="button" class="berth-event" data-event="learned" aria-haspopup="dialog">`,
		"1 in the last hour · 1 in the last day", `<dialog data-event="learned" aria-labelledby="berth-dialog-learned">`,
		"success: a peak of 5000 MiB in 300 s", "ci-1/a", "reserves 4000 MiB",
		`<a href="https://forgejo.example.org/alice/app/actions/runs/55/jobs/0">build</a>`,
		"None kept: only the newest events", `<form method="dialog">`,
		// The script follows the hash and keeps a dialog open.
		`addEventListener("hashchange", route)`, `querySelector("dialog[open]")`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the panel lacks %q", want)
		}
	}
	if strings.Contains(body, "javascript:") {
		t.Error("a page that is no web address is linked")
	}
}

func TestAnIdleRunnerShowsTheJobsItMayTake(t *testing.T) {
	s := sample()
	s.Assignments[0].SlotState = provider.Assigned
	body := get(t, "/panel", fixed{s, true}).Body.String()
	for _, want := range []string{`<span class="berth-badge ">waiting for its job</span>`, "may take", "and 4 more"} {
		if !strings.Contains(body, want) {
			t.Errorf("the panel lacks %q", want)
		}
	}
}

func TestTheConfigurationTabShowsActiveSettings(t *testing.T) {
	s := sample()
	s.Config = &broker.ConfigState{
		Provider: "incus", IntervalSeconds: 10, UnusedMinutes: 15, StarveMinutes: 10, RunnerPrefix: "broker-",
		Estimate: broker.EstimateConfigState{
			HistoryRuns: 5, SpikeDays: 14, Margin: 1.05, RelativeMargin: 1.25,
			FloorMiB: 512, UnknownMiB: 6144, RetentionDays: 180,
		},
		CPU:           broker.CPUConfigState{Overcommit: 0, UnknownCores: 1},
		Backoff:       broker.BackoffConfigState{UnusedRuns: 3, BaseMinutes: 15, MaxMinutes: 240},
		Prune:         broker.PruneConfigState{ClosedPRs: true, DeletedBranches: true, CheckSeconds: 60},
		TrustedOwners: []string{"alice", "bob"},
		TrustedLabels: []string{"ubuntu-latest", "docker"},
		SharedLabels:  []string{"docker"},
	}
	body := get(t, "/panel", fixed{s, true}).Body.String()
	for _, want := range []string{
		`id="berth-tab-config" data-tab="config">`,
		`<label for="berth-tab-config">Configuration</label>`,
		`<section class="berth-pane berth-pane-config">`,
		"<dt>Margin (known job)</dt><dd>1.05×</dd>",
		"<dt>Margin (family / repo)</dt><dd>1.25×</dd>",
		"<dt>History window</dt><dd>5 runs or 14 d</dd>",
		"<dt>Floor</dt><dd>512 MiB</dd>",
		"<dt>Unknown repo</dt><dd>6.0 GiB</dd>",
		"<dt>Retention</dt><dd>180 d</dd>",
		"<dt>CPU overcommit</dt><dd>off (memory only)</dd>",
		"<dt>Obsolete runs</dt><dd>closed PRs, deleted branches (every 60 s)</dd>",
		"<dt>Provider</dt><dd>incus</dd>",
		"<dt>Runner prefix</dt><dd>broker-</dd>",
		"<dt>Trusted owners</dt><dd>alice, bob</dd>",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the panel lacks %q", want)
		}
	}
}
