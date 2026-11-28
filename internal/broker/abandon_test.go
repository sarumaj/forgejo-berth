// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// runningTask is ci-1/ci running assignment a-1's task 555 of alice/app.
func runningTask(h *harness) {
	h.slots.slots["ci-1"] = []provider.Slot{{Host: "ci-1", Container: "ci", State: provider.Running,
		Assignment: "a-1", RunningTask: 555, RunningRepo: "alice/app"}}
}

// ticks ticks n times, goneEvery apart.
func ticks(t *testing.T, h *harness, n int) {
	t.Helper()
	for range n {
		h.tick(t)
		h.advance(goneEvery)
	}
}

func TestAJobGoneFromForgejoIsAbandoned(t *testing.T) {
	cases := []struct {
		name     string
		statuses map[int64]string
		// looks is how many looks it takes; 0: never abandoned.
		looks int
		why   string
	}{
		{"its run was deleted", map[int64]string{}, goneLooks, "its run was deleted"},
		{"its run was cancelled", map[int64]string{555: "cancelled"}, goneLooks, "its run was cancelled"},
		{"it ended, its runner did not", map[int64]string{555: "success"}, endedLooks, "it ended in Forgejo (success)"},
		{"it still runs", map[int64]string{555: "running"}, 0, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			runningTask(h)
			h.forge.statuses = tc.statuses
			if tc.looks > 0 {
				ticks(t, h, tc.looks-1)
				if len(h.slots.abandoned) != 0 {
					t.Fatalf("abandoned after %d looks: %v", tc.looks-1, h.slots.abandoned)
				}
			}
			ticks(t, h, max(tc.looks, endedLooks+2)-max(tc.looks-1, 0))
			var want []string
			if tc.looks > 0 {
				want = []string{"ci-1/ci a-1"}
			}
			if !reflect.DeepEqual(h.slots.abandoned, want) {
				t.Fatalf("abandoned %v, want %v (once)", h.slots.abandoned, want)
			}
			if tc.looks > 0 && !strings.Contains(h.logs.String(), tc.why) {
				t.Errorf("the log does not say why (%q):\n%s", tc.why, h.logs.String())
			}
			if tc.looks > 0 && h.counts["abandoned"] != 1 {
				t.Errorf("counted %d abandoned, want 1", h.counts["abandoned"])
			}
		})
	}
}

func TestATaskIsLookedAtEveryHalfMinuteOnly(t *testing.T) {
	h := newHarness(t)
	runningTask(h)
	h.forge.statuses = map[int64]string{555: "running"}
	for range 5 {
		h.tick(t)
		h.advance(5)
	}
	if h.forge.looked != 1 {
		t.Fatalf("looked %d times in 25 seconds, want once", h.forge.looked)
	}
}

func TestALookThatFailsSaysNothing(t *testing.T) {
	h := newHarness(t)
	runningTask(h)
	h.forge.statusErr = errors.New("HTTP 502")
	ticks(t, h, 5)
	if len(h.slots.abandoned) != 0 {
		t.Fatalf("abandoned on failed looks: %v", h.slots.abandoned)
	}
	// A good look in between starts the count anew.
	h.forge.statusErr = nil
	h.forge.statuses = map[int64]string{}
	ticks(t, h, goneLooks)
	if len(h.slots.abandoned) != 1 {
		t.Fatalf("abandoned %v, want once", h.slots.abandoned)
	}
}

func TestOnlyARunningSlotWithItsTaskIsLookedAt(t *testing.T) {
	h := newHarness(t)
	h.slots.slots["ci-1"] = []provider.Slot{
		{Host: "ci-1", Container: "ci", State: provider.Assigned, Assignment: "a-1", RunningTask: 555, RunningRepo: "alice/app"},
		{Host: "ci-1", Container: "ci-b", State: provider.Running, Assignment: "a-2"},
	}
	h.forge.statuses = map[int64]string{}
	ticks(t, h, endedLooks+1)
	if h.forge.looked != 0 || len(h.slots.abandoned) != 0 {
		t.Fatalf("looked %d times, abandoned %v; want neither", h.forge.looked, h.slots.abandoned)
	}
}

func TestShadowModeOnlySaysItWouldAbandon(t *testing.T) {
	h := newHarness(t, "shadow: true")
	runningTask(h)
	h.forge.statuses = map[int64]string{}
	ticks(t, h, goneLooks+1)
	if len(h.slots.abandoned) != 0 {
		t.Fatalf("abandoned in shadow mode: %v", h.slots.abandoned)
	}
	if !strings.Contains(h.logs.String(), "would abandon") {
		t.Errorf("the log does not say it would abandon:\n%s", h.logs.String())
	}
}
