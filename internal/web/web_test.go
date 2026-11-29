// SPDX-License-Identifier: GPL-3.0-or-later

package web

import (
	"net/http"
	"net/http/httptest"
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
	body := get(t, "/", fixed{sample(), true}).Body.String()
	for _, want := range []string{
		"<!doctype html>", `http-equiv="refresh" content="10"`,
		"last look 3 s ago, next in 7 s",
		"Memory reserved: 4.4 GiB of 5.9 GiB", "width:75%",
		"a: running · alice/app", "not answering",
		`<a href="https://forgejo.example.org/bob/%3Csite%3E/actions">bob/&lt;site&gt;</a> · e2e`,
		"memory: needs 3600 MiB, 1500 MiB free", "Holds a host in 7 min.", `<details data-job="2">`,
		"and 4 more", `<span class="berth-badge berth-bad">over</span>`,
		"assigned 3 · learned 1",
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
	for _, want := range []string{"last look never", "No job waits.", "No runner is out.", "Nothing learned yet."} {
		if !strings.Contains(body, want) {
			t.Errorf("the page lacks %q", want)
		}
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
