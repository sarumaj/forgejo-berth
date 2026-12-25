// SPDX-License-Identifier: GPL-3.0-or-later

package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
)

func TestTheJobsShowTheirRefs(t *testing.T) {
	s := detailed()
	s.Jobs[0].Ref = "refs/heads/feat/<x>"
	s.Assignments[0].Running.Ref = "refs/pull/12/head"
	s.Recent[0].Ref = "refs/tags/v1.0"
	s.Events[0].Job.Ref = "main"
	s.Stopped = []broker.StoppedState{{Host: "ci-1", Container: "a", Since: s.LastTick,
		Job: &broker.JobRef{Repo: "alice/app", Name: "build", Ref: "refs/heads/main"},
		For: broker.JobRef{Repo: "bob/site", Name: "e2e", Ref: "refs/pull/3/head"}}}
	body := get(t, "/panel", fixed{s, true}).Body.String()
	for _, want := range []string{
		// A branch, escaped, linked part by part; the row is filtered by its name.
		`<tr data-refs="feat/&lt;x&gt;" data-job-row="2">`,
		`<a class="berth-ref" title="branch feat/&lt;x&gt;" href="https://forgejo.example.org/bob/%3Csite%3E/src/branch/feat/%3Cx%3E">feat/&lt;x&gt;</a>`,
		// A pull request, a tag; a short name that does not tell what it is is not linked.
		`<tr data-runner="x" data-refs="#12">`,
		`<a class="berth-ref" title="pull request #12" href="https://forgejo.example.org/alice/app/pulls/12">#12</a>`,
		`<tr data-refs="v1.0" data-flag>`,
		`<a class="berth-ref" title="tag v1.0" href="https://forgejo.example.org/alice/app/src/tag/v1.0">v1.0</a>`,
		`<span class="berth-ref" title="ref main">main</span>`,
		`href="https://forgejo.example.org/alice/app/src/branch/main">main</a>`,
		`href="https://forgejo.example.org/bob/site/pulls/3">#3</a>`,
		// The filter is in the hash, for a link to share.
		"?ref=${encodeURIComponent(root.berthRef)}", `params.get("ref")`,
		// On a phone each cell is under its column's name.
		`<td data-label="Job">`, "td[data-label]::before",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the panel lacks %q", want)
		}
	}
}

func TestRefLink(t *testing.T) {
	for _, tc := range []struct{ base, repo, ref, want string }{
		{"", "a/b", "refs/heads/main", `<span class="berth-ref" title="branch main">main</span>`},
		{"https://f.example", "a/b", "", ""},
		{"https://f.example", "a/b", "refs/pull/x/head",
			`<a class="berth-ref" title="pull request #x" href="https://f.example/a/b/pulls/x">#x</a>`},
		{"https://f.example", "nope", "refs/tags/v1", `<span class="berth-ref" title="tag v1">v1</span>`},
		{"https://f.example", "a/b", `refs/heads/"><script>`,
			`<a class="berth-ref" title="branch &#34;&gt;&lt;script&gt;" href="https://f.example/a/b/src/branch/%22%3E%3Cscript%3E">&#34;&gt;&lt;script&gt;</a>`},
	} {
		if got := string(refLink(tc.base, tc.repo, tc.ref)); got != tc.want {
			t.Errorf("refLink(%q, %q, %q) = %s, want %s", tc.base, tc.repo, tc.ref, got, tc.want)
		}
	}
}

func TestARunnerIsFilteredByItsJobsRefs(t *testing.T) {
	a := broker.AssignmentState{Candidates: []broker.JobRef{{Ref: "refs/heads/main"}, {Ref: "refs/pull/2/head"},
		{Ref: "refs/heads/main"}, {}}}
	if got := runnerRefs(a); got != "main #2" {
		t.Errorf("candidates: %q", got)
	}
	a.Running = &broker.RunningState{Ref: "refs/tags/v1"}
	if got := runnerRefs(a); got != "v1" {
		t.Errorf("running: %q", got)
	}
}

func TestAJobAskedToRunNowShowsItIsToBeTaken(t *testing.T) {
	s := sample()
	s.Jobs[0].RunNow, s.Jobs[0].RunNowPending, s.Jobs[0].RunNowBy = true, true, "alice"
	h := HandlerWith(fixed{state: s, healthy: true}, &Control{Broker: &asked{}, Token: "t"})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/panel", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`title="asked by alice">run now</span> <span class="berth-muted">(the next look takes it)</span>`,
		`<button type="button" class="berth-act" data-berth-cancel="2">Take back</button>`,
		// A request on its way shows (aria-busy) and blocks a second click, in every panel
		// read meanwhile; the result is said to screen readers too.
		"root.berthPending ||= new Map()", "if (pending.has(job)) return;",
		`setAttribute("aria-busy", "true")`, "for (const job of pending.keys()) showBusy(berth, job);",
		`data-berth-control-status role="status" aria-live="polite"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the panel lacks %q", want)
		}
	}
	if strings.Contains(body, "data-berth-run=") {
		t.Error("a job asked to run now offers Run now again")
	}
}
