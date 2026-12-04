// SPDX-License-Identifier: GPL-3.0-or-later

package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
)

// asked is a Controller that records the requests; job 9 does not wait.
type asked struct{ calls []string }

func (a *asked) RunNow(id int64, makeRoom bool, by string) error {
	if id == 9 {
		return broker.ErrNotWaiting
	}
	a.calls = append(a.calls, "run "+map[bool]string{true: "room ", false: ""}[makeRoom]+by)
	return nil
}

func (a *asked) CancelRunNow(id int64, by string) error {
	a.calls = append(a.calls, "cancel "+by)
	return nil
}

func post(t *testing.T, h http.Handler, path, body string, header map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "http://berth.example.org"+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range header {
		if v == "" {
			req.Header.Del(k)
		} else {
			req.Header.Set(k, v)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestRunNowRequests(t *testing.T) {
	src := fixed{state: sample(), healthy: true}
	both := func(a *asked) http.Handler {
		return HandlerWith(src, &Control{Broker: a, Token: "s3cret", UserHeader: "Remote-User", Users: []string{"alice"}})
	}
	for _, tc := range []struct {
		name   string
		ctl    func(*asked) http.Handler
		path   string
		body   string
		header map[string]string
		status int
		calls  string
	}{
		{"the token may ask", both, "/run-now", `{"job": 7}`, map[string]string{"Authorization": "Bearer s3cret"}, 204, "run token"},
		{"a user the proxy names may ask, making room", both, "/run-now", `{"job": 7, "make_room": true}`,
			map[string]string{"Remote-User": "alice"}, 204, "run room alice"},
		{"and take it back", both, "/run-now/cancel", `{"job": 7}`, map[string]string{"Remote-User": "alice"}, 204, "cancel alice"},
		{"a user not among users may not", both, "/run-now", `{"job": 7}`, map[string]string{"Remote-User": "mallory"}, 401, ""},
		{"a wrong token may not", both, "/run-now", `{"job": 7}`, map[string]string{"Authorization": "Bearer nope"}, 401, ""},
		{"nobody may without control", func(a *asked) http.Handler { return Handler(src) }, "/run-now", `{"job": 7}`,
			map[string]string{"Authorization": "Bearer s3cret"}, 404, ""},
		{"another site's page may not", both, "/run-now", `{"job": 7}`,
			map[string]string{"Remote-User": "alice", "Sec-Fetch-Site": "cross-site"}, 403, ""},
		{"another origin may not", both, "/run-now", `{"job": 7}`,
			map[string]string{"Remote-User": "alice", "Origin": "https://evil.example.org"}, 403, ""},
		{"a form may not", both, "/run-now", `job=7`,
			map[string]string{"Remote-User": "alice", "Content-Type": "application/x-www-form-urlencoded"}, 403, ""},
		{"the same origin may", both, "/run-now", `{"job": 7}`,
			map[string]string{"Remote-User": "alice", "Origin": "http://berth.example.org", "Sec-Fetch-Site": "same-origin"}, 204, "run alice"},
		{"a job that does not wait", both, "/run-now", `{"job": 9}`, map[string]string{"Remote-User": "alice"}, 404, ""},
		{"no job", both, "/run-now", `{}`, map[string]string{"Remote-User": "alice"}, 400, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &asked{}
			rec := post(t, tc.ctl(a), tc.path, tc.body, tc.header)
			if rec.Code != tc.status || strings.Join(a.calls, ";") != tc.calls {
				t.Fatalf("%d %q, asked %v; want %d, %q", rec.Code, rec.Body.String(), a.calls, tc.status, tc.calls)
			}
		})
	}
}

func TestThePanelShowsRunNowToThoseWhoMayAsk(t *testing.T) {
	src := fixed{state: sample(), healthy: true}
	h := HandlerWith(src, &Control{Broker: &asked{}, UserHeader: "Remote-User"})
	req := httptest.NewRequest(http.MethodGet, "/panel", nil)
	req.Header.Set("Remote-User", "alice")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()
	if !strings.Contains(body, `data-control="user"`) || !strings.Contains(body, "data-berth-run=") {
		t.Fatalf("the panel for alice has no Run now")
	}
	if body := get(t, "/panel", src).Body.String(); strings.Contains(body, "data-berth-run=") || strings.Contains(body, "data-control") {
		t.Fatalf("the panel without control shows Run now")
	}
}
