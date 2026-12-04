// SPDX-License-Identifier: GPL-3.0-or-later

package web

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
)

// Controller is the broker's side of the requests: a waiting job to run now, or no longer.
type Controller interface {
	RunNow(id int64, makeRoom bool, by string) error
	CancelRunNow(id int64, by string) error
}

// Control is who may ask, and whom: a request carries the token (Authorization: Bearer), or a
// reverse proxy that signs people in names its user in UserHeader (one of Users, or anyone
// when that is empty). Without a token and a header nobody may.
type Control struct {
	Broker     Controller
	Token      string
	UserHeader string
	Users      []string
}

// controlView is what the panel knows of the request: whether the broker takes requests,
// whether this one may make them already (its proxy's header names a user who may), and
// whether a token may be entered for them.
type controlView struct {
	Enabled bool
	User    string
	Token   bool
}

func (c *Control) enabled() bool {
	return c != nil && c.Broker != nil && (c.Token != "" || c.UserHeader != "")
}

// who is the one asking: the proxy's user, or "token" for the token; false for nobody who
// may.
func (c *Control) who(r *http.Request) (string, bool) {
	if !c.enabled() {
		return "", false
	}
	if c.UserHeader != "" {
		if u := strings.TrimSpace(r.Header.Get(c.UserHeader)); u != "" && (len(c.Users) == 0 || slices.Contains(c.Users, u)) {
			return u, true
		}
	}
	if c.Token != "" {
		if got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok &&
			subtle.ConstantTimeCompare([]byte(got), []byte(c.Token)) == 1 {
			return "token", true
		}
	}
	return "", false
}

func (c *Control) view(r *http.Request) controlView {
	if !c.enabled() {
		return controlView{}
	}
	user, _ := c.who(r)
	if user == "token" {
		user = ""
	}
	return controlView{Enabled: true, User: user, Token: c.Token != ""}
}

// sameSite refuses a request another site's page may have made: a browser's cross-site
// request (Sec-Fetch-Site), one from another origin (Origin), and one that is no JSON (a
// form, which another site may send without asking).
func sameSite(r *http.Request) bool {
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" && site != "none" {
		return false
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host != r.Host {
			return false
		}
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && media == "application/json"
}

// request is a request's body: the job, and whether running jobs may be stopped for it.
type request struct {
	Job      int64 `json:"job"`
	MakeRoom bool  `json:"make_room"`
}

// handle answers POST /run-now (cancel false) and /run-now/cancel.
func (c *Control) handle(cancel bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !c.enabled() {
			http.Error(w, "the broker takes no requests (control is not set)", http.StatusNotFound)
			return
		}
		if !sameSite(r) {
			http.Error(w, "a JSON request of this site only", http.StatusForbidden)
			return
		}
		by, ok := c.who(r)
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="forgejo-berth"`)
			http.Error(w, "not allowed: the token, or a user the proxy names who may", http.StatusUnauthorized)
			return
		}
		var req request
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.Job <= 0 {
			http.Error(w, `the body is {"job": <id>, "make_room": <bool>}`, http.StatusBadRequest)
			return
		}
		var err error
		if cancel {
			err = c.Broker.CancelRunNow(req.Job, by)
		} else {
			err = c.Broker.RunNow(req.Job, req.MakeRoom, by)
		}
		switch {
		case errors.Is(err, broker.ErrNotWaiting):
			http.Error(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, broker.ErrShadow):
			http.Error(w, err.Error(), http.StatusConflict)
		case err != nil:
			http.Error(w, err.Error(), http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}
}
