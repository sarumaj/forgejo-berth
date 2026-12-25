// SPDX-License-Identifier: GPL-3.0-or-later

package forgejo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
)

// api serves the paths given, recording each request as "METHOD path?query token".
func api(t *testing.T, routes map[string]func(w http.ResponseWriter, r *http.Request)) (*Client, *[]string) {
	t.Helper()
	var seen []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, fmt.Sprintf("%s %s %s", r.Method, r.URL.RequestURI(), r.Header.Get("Authorization")))
		if h, ok := routes[r.Method+" "+r.URL.Path]; ok {
			h(w, r)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	return New(server.URL+"/", "admin", map[string]string{"alice": "alice-token"}, server.Client()), &seen
}

func reply(v any) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { _ = json.NewEncoder(w).Encode(v) }
}

func TestWaitingJobs(t *testing.T) {
	c, seen := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"GET /api/v1/admin/runners/jobs": reply(map[string]any{"jobs": []map[string]any{
			{"id": 7, "run_id": 70, "repo_id": 3, "name": "build (1)", "runs_on": []string{"docker"}, "status": "waiting"},
			{"id": 8, "run_id": 80, "repo_id": 3, "name": "lint", "runs_on": []string{"docker"}, "status": "running"},
			{"id": 9, "run_id": 90, "repo_id": 4, "name": "gone", "runs_on": []string{"docker"}, "status": "waiting"},
		}}),
		"GET /api/v1/repositories/3": reply(map[string]any{"full_name": "alice/app", "owner": map[string]any{"login": "alice"}}),
	})
	jobs, err := c.WaitingJobs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := broker.Job{ID: 7, RunID: 70, RepoID: 3, Owner: "alice", Repo: "alice/app", Name: "build (1)", RunsOn: []string{"docker"}}
	if len(jobs) != 1 || fmt.Sprint(jobs[0]) != fmt.Sprint(want) {
		t.Fatalf("jobs %+v", jobs)
	}
	if (*seen)[0] != "GET /api/v1/admin/runners/jobs?page=1&limit=50 token admin" {
		t.Fatalf("requests %v", *seen)
	}
}

func TestPagesAreReadUntilTheyEnd(t *testing.T) {
	calls := 0
	c, _ := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"GET /api/v1/admin/actions/runners": func(w http.ResponseWriter, r *http.Request) {
			calls++
			var list []map[string]any
			if r.URL.Query().Get("page") == "1" {
				for i := range page {
					list = append(list, map[string]any{"id": i + 1, "name": fmt.Sprint("r", i)})
				}
			} else if r.URL.Query().Get("page") == "2" {
				list = append(list, map[string]any{"id": 999, "name": "last"}, map[string]any{"id": 5, "owner_id": 1})
			}
			_ = json.NewEncoder(w).Encode(list)
		},
		"GET /api/v1/user/actions/runners": reply(map[string]any{"runners": []map[string]any{{"id": 4, "name": "berth-x"}}}),
	})
	runners, err := c.Runners(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || len(runners) != page+2 {
		t.Fatalf("%d calls, %d runners", calls, len(runners))
	}
	if last := runners[len(runners)-1]; last != (broker.Runner{Scope: "user:alice", ID: 4, Name: "berth-x"}) {
		t.Fatalf("last %+v", last)
	}
}

func TestRegisterAndDelete(t *testing.T) {
	var body map[string]any
	c, seen := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"POST /api/v1/user/actions/runners": func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&body)
			reply(map[string]any{"id": 12, "uuid": "u-1", "token": "t-1"})(w, r)
		},
		"DELETE /api/v1/admin/actions/runners/5": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		},
	})
	got, err := c.Register(context.Background(), "user:alice", "berth-a")
	if err != nil || got != (broker.Registered{ID: 12, UUID: "u-1", Token: "t-1"}) {
		t.Fatalf("registered %+v, %v", got, err)
	}
	if body["name"] != "berth-a" || body["ephemeral"] != true || !strings.HasSuffix((*seen)[0], "token alice-token") {
		t.Fatalf("body %v, requests %v", body, *seen)
	}
	if err := c.Delete(context.Background(), "global", 5); err != nil {
		t.Fatal(err)
	}
	// Forgejo removed it already after its job: fine.
	if err := c.Delete(context.Background(), "global", 6); err != nil {
		t.Fatalf("a runner gone already: %v", err)
	}
	if _, err := c.Register(context.Background(), "user:mallory", "x"); err == nil {
		t.Fatal("registered for an owner without a token")
	}
}

func TestARegistrationWithoutATokenIsAnError(t *testing.T) {
	c, _ := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"POST /api/v1/admin/actions/runners": reply(map[string]any{"id": 1, "uuid": "u"}),
	})
	if _, err := c.Register(context.Background(), "global", "berth-a"); err == nil {
		t.Fatal("took a registration without a token")
	}
}

func TestTaskJob(t *testing.T) {
	c, _ := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"GET /api/v1/repos/alice/app/actions/runs/70/jobs": reply(map[string]any{"jobs": []map[string]any{
			{"id": 6, "task_id": 555, "status": "success"},
			{"id": 7, "task_id": 555, "status": "completed", "conclusion": "failure"},
		}}),
	})
	candidates := []broker.Job{
		{ID: 9, RunID: 90, Repo: "alice/gone"},
		{ID: 7, RunID: 70, Repo: "alice/app"},
	}
	job, end, found, err := c.TaskJob(context.Background(), 555, candidates)
	if err != nil || !found || job.ID != 7 || end != "failure" {
		t.Fatalf("TaskJob = %v %s %v %v", job, end, found, err)
	}
	if _, _, _, err := c.TaskJob(context.Background(), 555, candidates[:1]); err == nil {
		t.Fatal("a run that cannot be read is not an error")
	}
	if _, _, found, err := c.TaskJob(context.Background(), 1, candidates[1:]); err != nil || found {
		t.Fatal("found a task of none of the jobs")
	}
}

func TestAnErrorNamesNoToken(t *testing.T) {
	c, _ := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"GET /api/v1/admin/runners/jobs": func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "no", http.StatusForbidden)
		},
	})
	_, err := c.WaitingJobs(context.Background())
	if err == nil || strings.Contains(err.Error(), "admin") && strings.Contains(err.Error(), "token admin") {
		t.Fatalf("error %v", err)
	}
	if !strings.Contains(err.Error(), "HTTP 403") {
		t.Fatalf("error %v", err)
	}
}

// tasks serves a repository's tasks newest first, from the ids given, a page of page each.
func tasks(ids []int64, status map[int64]string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		p := 1
		_, _ = fmt.Sscan(r.URL.Query().Get("page"), &p)
		var list []map[string]any
		for i := (p - 1) * page; i < min(p*page, len(ids)); i++ {
			s := status[ids[i]]
			if s == "" {
				s = "success"
			}
			list = append(list, map[string]any{"id": ids[i], "status": s, "name": "test", "display_title": "fix: it",
				"run_number": 3, "url": "https://forgejo.example.org/alice/app/actions/runs/3", "head_branch": "#7"})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"workflow_runs": list, "total_count": len(ids)})
	}
}

func TestTaskStatus(t *testing.T) {
	// 120 tasks, newest first: 1120 down to 1001; 1050 runs, 1030 was cancelled, 1077 was
	// deleted with its run.
	var ids []int64
	for id := int64(1120); id > 1000; id-- {
		if id != 1077 {
			ids = append(ids, id)
		}
	}
	c, seen := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"GET /api/v1/repos/alice/app/actions/tasks": tasks(ids, map[int64]string{1050: "running", 1030: "cancelled"}),
	})
	for _, tc := range []struct {
		task   int64
		status string
		found  bool
		pages  int
	}{
		{1050, "running", true, 2},
		{1030, "cancelled", true, 2},
		{1077, "", false, 1},
		{1119, "success", true, 1},
	} {
		*seen = nil
		task, found, err := c.TaskStatus(context.Background(), "alice/app", tc.task)
		if err != nil || task.Status != tc.status || found != tc.found || len(*seen) != tc.pages {
			t.Errorf("task %d: %q %v %v after %d pages, want %q %v after %d", tc.task, task.Status, found, err,
				len(*seen), tc.status, tc.found, tc.pages)
		}
		if found && (task.Name != "test" || task.Title != "fix: it" || task.RunNumber != 3 ||
			task.URL != "https://forgejo.example.org/alice/app/actions/runs/3" || task.Ref != "refs/pull/7/head") {
			t.Errorf("task %d: %+v", tc.task, task)
		}
	}
	if !strings.HasSuffix((*seen)[0], "?page=1&limit=50 token admin") {
		t.Fatalf("requests %v", *seen)
	}
}

func TestTaskStatusOfAGoneRepositoryOrAMalformedOne(t *testing.T) {
	c, _ := api(t, nil)
	if task, found, err := c.TaskStatus(context.Background(), "alice/gone", 5); err != nil || found || task != (broker.Task{}) {
		t.Fatalf("a repository Forgejo does not know: %+v %v %v", task, found, err)
	}
	for _, repo := range []string{"", "alice", "alice/app/x", "/app"} {
		if _, _, err := c.TaskStatus(context.Background(), repo, 5); err == nil {
			t.Errorf("%q: no error", repo)
		}
	}
}

func TestTaskStatusFailsOnAServerError(t *testing.T) {
	c, _ := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"GET /api/v1/repos/alice/app/actions/tasks": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
		},
	})
	if _, _, err := c.TaskStatus(context.Background(), "alice/app", 5); err == nil {
		t.Fatal("no error on HTTP 502")
	}
}

func TestJobLinks(t *testing.T) {
	c, seen := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"GET /api/v1/repos/alice/app/actions/runs/70/jobs": reply([]map[string]any{
			{"id": 7, "html_url": "https://forgejo.example.org/alice/app/actions/runs/3/jobs/0/attempt/2"},
			{"id": 8, "html_url": "https://forgejo.example.org/alice/app/actions/runs/3/jobs/1"},
			{"id": 9, "html_url": "javascript:alert(1)"},
			{"id": 10},
		}),
	})
	links, err := c.JobLinks(context.Background(), "alice/app", 70)
	if err != nil {
		t.Fatal(err)
	}
	want := map[int64]string{
		7: "https://forgejo.example.org/alice/app/actions/runs/3/jobs/0",
		8: "https://forgejo.example.org/alice/app/actions/runs/3/jobs/1",
	}
	if !reflect.DeepEqual(links, want) {
		t.Fatalf("links %v, want %v", links, want)
	}
	if !strings.HasPrefix((*seen)[0], "GET /api/v1/repos/alice/app/actions/runs/70/jobs?page=1") {
		t.Fatalf("requests %v", *seen)
	}
	for _, repo := range []string{"", "alice", "alice/app/x"} {
		if _, err := c.JobLinks(context.Background(), repo, 70); err == nil {
			t.Errorf("%q: no error", repo)
		}
	}
	if _, err := c.JobLinks(context.Background(), "alice/gone", 70); err == nil {
		t.Error("a run Forgejo does not know: no error")
	}
}

func TestARepositorysRunnerAndARerun(t *testing.T) {
	c, seen := api(t, map[string]func(http.ResponseWriter, *http.Request){
		"POST /api/v1/repos/carol/site/actions/runners": reply(map[string]any{"id": 11, "uuid": "u", "token": "secret"}),
		"GET /api/v1/repos/carol/site/actions/runners":  reply(map[string]any{"runners": []map[string]any{{"id": 11, "name": "berth-x", "repo_id": 5}}}),
		"GET /api/v1/admin/actions/runners":             reply(map[string]any{"runners": []map[string]any{}}),
		"GET /api/v1/user/actions/runners":              reply(map[string]any{"runners": []map[string]any{}}),
		"DELETE /api/v1/repos/carol/site/actions/runners/11": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		},
		"POST /api/v1/repos/carol/site/actions/jobs/42/rerun": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		},
	})
	ctx := context.Background()
	if r, err := c.Register(ctx, "repo:carol/site", "berth-x"); err != nil || r.ID != 11 {
		t.Fatalf("Register = %+v, %v", r, err)
	}
	runners, err := c.Runners(ctx)
	if err != nil || len(runners) != 1 || runners[0].Scope != "repo:carol/site" {
		t.Fatalf("Runners = %+v, %v; want the repository's runner, in its scope", runners, err)
	}
	if err := c.Delete(ctx, "trusted-repo:carol/site", 11); err != nil {
		t.Fatal(err)
	}
	if err := c.Rerun(ctx, "carol/site", 42); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"POST /api/v1/repos/carol/site/actions/runners token admin",
		"DELETE /api/v1/repos/carol/site/actions/runners/11 token admin",
		"POST /api/v1/repos/carol/site/actions/jobs/42/rerun token admin",
	} {
		found := false
		for _, s := range *seen {
			found = found || s == want
		}
		if !found {
			t.Fatalf("no %q among %v", want, *seen)
		}
	}
	if _, err := c.Register(ctx, "repo:carol", "x"); err == nil {
		t.Fatal("a scope naming no repository was registered")
	}
	if err := c.Rerun(ctx, "carol", 42); err == nil {
		t.Fatal("a rerun without a repository was sent")
	}
}
