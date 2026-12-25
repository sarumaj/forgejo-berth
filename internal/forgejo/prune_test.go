// SPDX-License-Identifier: GPL-3.0-or-later

package forgejo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
)

func TestClientRunParsesBranchTagAndPR(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/alice/app/actions/runs/100":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":            100,
				"index_in_repo": 12,
				"workflow_id":   "ci.yml",
				"event":         "push",
				"prettyref":     "renovate/all-patch",
				"commit_sha":    "abc123",
				"status":        "waiting",
				"html_url":      "https://git.example.org/alice/app/actions/runs/12",
				"event_payload": `{"ref":"refs/heads/renovate/all-patch"}`,
			})
		case "/api/v1/repos/alice/app/actions/runs/101":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":            101,
				"index_in_repo": 13,
				"workflow_id":   "release.yml",
				"event":         "push",
				"prettyref":     "v0.7.2",
				"commit_sha":    "def456",
				"status":        "waiting",
				"event_payload": `{"ref":"refs/tags/v0.7.2"}`,
			})
		case "/api/v1/repos/alice/app/actions/runs/102":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":            102,
				"index_in_repo": 14,
				"workflow_id":   "ci.yml",
				"trigger_event": "pull_request",
				"prettyref":     "#396",
				"commit_sha":    "789aaa",
				"status":        "waiting",
				"event_payload": `{"number":396}`,
			})
		case "/api/v1/repos/alice/app/actions/runs/103":
			// A scheduled run's payload names no ref: the short name is kept.
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 103, "event": "schedule", "prettyref": "main"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "admin-tok", nil, srv.Client())
	ctx := context.Background()

	if run, found, err := c.Run(ctx, "alice/app", 103); err != nil || !found || run.Ref != "main" {
		t.Fatalf("scheduled run: %+v found=%v err=%v", run, found, err)
	}
	branchRun, found, err := c.Run(ctx, "alice/app", 100)
	if err != nil || !found || branchRun.Event != "push" || branchRun.Branch != "renovate/all-patch" || branchRun.WorkflowID != "ci.yml" ||
		branchRun.Ref != "refs/heads/renovate/all-patch" {
		t.Fatalf("branch run: %+v found=%v err=%v", branchRun, found, err)
	}
	tagRun, found, err := c.Run(ctx, "alice/app", 101)
	if err != nil || !found || tagRun.Event != "push" || tagRun.Branch != "" || tagRun.Ref != "refs/tags/v0.7.2" {
		t.Fatalf("tag run must have empty Branch: %+v found=%v err=%v", tagRun, found, err)
	}
	prRun, found, err := c.Run(ctx, "alice/app", 102)
	if err != nil || !found || prRun.Event != "pull_request" || prRun.PRNumber != 396 || prRun.CommitSHA != "789aaa" ||
		prRun.Ref != "refs/pull/396/head" {
		t.Fatalf("pr run: %+v found=%v err=%v", prRun, found, err)
	}
	_, found, err = c.Run(ctx, "alice/app", 999)
	if err != nil || found {
		t.Fatalf("missing run: found=%v err=%v", found, err)
	}
}

func TestClientPullRequestBranchExistsAndCancel(t *testing.T) {
	var cancelled []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/alice/app/pulls/7":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "closed", "head": map[string]any{"sha": "deadbeef"}})
		case r.Method == http.MethodGet && r.URL.RawPath == "/api/v1/repos/alice/app/branches/renovate%2Fall-patch":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "renovate/all-patch"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/alice/app/branches/gone":
			http.NotFound(w, r)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/alice/app/branches/flaky":
			w.WriteHeader(http.StatusBadGateway)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/alice/app/actions/runs/55/cancel":
			cancelled = append(cancelled, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/alice/app/actions/runs/56/cancel":
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "admin-tok", nil, srv.Client())
	ctx := context.Background()

	pr, found, err := c.PullRequest(ctx, "alice/app", 7)
	if err != nil || !found || pr.State != "closed" || pr.HeadSHA != "deadbeef" {
		t.Fatalf("pr: %+v found=%v err=%v", pr, found, err)
	}
	if _, found, err := c.PullRequest(ctx, "alice/app", 8); err != nil || found {
		t.Fatalf("missing pr: found=%v err=%v", found, err)
	}
	if exists, err := c.BranchExists(ctx, "alice/app", "renovate/all-patch"); err != nil || !exists {
		t.Fatalf("escaped branch: exists=%v err=%v", exists, err)
	}
	if exists, err := c.BranchExists(ctx, "alice/app", "gone"); err != nil || exists {
		t.Fatalf("gone branch: exists=%v err=%v", exists, err)
	}
	if _, err := c.BranchExists(ctx, "alice/app", "flaky"); err == nil {
		t.Fatal("502 on BranchExists should return an error")
	}
	if err := c.CancelRun(ctx, "alice/app", 55); err != nil || len(cancelled) != 1 {
		t.Fatalf("cancel 55: err=%v cancelled=%v", err, cancelled)
	}
	if err := c.CancelRun(ctx, "alice/app", 56); err != nil {
		t.Fatalf("cancel 404 should succeed: %v", err)
	}
}

func TestClientHasNewerRun(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/alice/app/actions/runs" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("event") != "push" || r.URL.Query().Get("branch") != "main" {
			t.Errorf("unexpected query: %s", r.URL.RawQuery)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"workflow_runs": []map[string]any{
				{"id": 90, "workflow_id": "ci.yml", "event": "push", "prettyref": "main", "status": "cancelled"},
				{"id": 85, "workflow_id": "docs.yml", "event": "push", "prettyref": "main", "status": "success"},
				{"id": 80, "workflow_id": "ci.yml", "event": "push", "prettyref": "main", "status": "waiting"},
				{"id": 70, "workflow_id": "ci.yml", "event": "push", "prettyref": "main", "status": "waiting"},
			},
		})
	}))
	defer srv.Close()

	c := New(srv.URL, "admin-tok", nil, srv.Client())
	ctx := context.Background()

	// Run 70 is superseded by run 80 (ci.yml, waiting).
	newer, err := c.HasNewerRun(ctx, "alice/app", broker.Run{ID: 70, WorkflowID: "ci.yml", Branch: "main"})
	if err != nil || !newer {
		t.Fatalf("run 70: newer=%v err=%v, want true", newer, err)
	}
	// Run 80 is NOT superseded by run 90 (cancelled) or run 85 (different workflow docs.yml).
	newer, err = c.HasNewerRun(ctx, "alice/app", broker.Run{ID: 80, WorkflowID: "ci.yml", Branch: "main"})
	if err != nil || newer {
		t.Fatalf("run 80: newer=%v err=%v, want false", newer, err)
	}
	// Invalid repo is rejected cleanly.
	if _, err := c.HasNewerRun(ctx, "not-a-repo", broker.Run{ID: 70, WorkflowID: "ci.yml", Branch: "main"}); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("invalid repo err=%v", err)
	}
}
