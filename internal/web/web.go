// SPDX-License-Identifier: GPL-3.0-or-later

// Package web serves the broker's status page, metrics, state and health over HTTP.
package web

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"html"
	"html/template"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"git.ciepiela.org/dawid/forgejo-berth/internal/broker"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// Source is what the endpoints read.
type Source interface {
	Snapshot() broker.State
	Healthy(now time.Time) bool
}

//go:embed page.html panel.html
var templates embed.FS

var pages = template.Must(template.New("").Funcs(template.FuncMap{
	"ago":          ago,
	"until":        until,
	"duration":     duration,
	"mib":          mib,
	"percent":      percent,
	"join":         strings.Join,
	"minus":        func(a, b int) int { return a - b },
	"refresh":      func(interval float64) int { return max(5, int(math.Ceil(interval))) },
	"repoLink":     repoLink,
	"slotClass":    slotClass,
	"outcomeClass": outcomeClass,
	"outcomeName":  outcomeName,
	"since":        func(now int64, seconds float64) int64 { return now - int64(math.Round(seconds)) },
	"neg":          func(f float64) float64 { return -f },
}).ParseFS(templates, "*.html"))

// Handler serves / (the status page), /panel (the page's body alone, for another page to
// embed), /metrics (Prometheus' text format), /state (JSON) and /healthz.
func Handler(src Source) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		render(w, "page", src)
	})
	mux.HandleFunc("GET /panel", func(w http.ResponseWriter, _ *http.Request) {
		render(w, "panel", src)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(src.Snapshot().Metrics()))
	})
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(src.Snapshot())
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !src.Healthy(time.Now()) {
			http.Error(w, "no recent look", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

// view is what the templates read.
type view struct {
	State   broker.State
	Now     int64
	Healthy bool
	Hosts   []hostView
	Events  []event
}

type hostView struct {
	Name string
	broker.HostState
}

// event is a counter of the broker's events as the page shows it: a card with its name as
// the metric's label says it (the chip, coloured by Class), what it counts and its count.
type event struct {
	Name  string
	Label string
	Hint  string
	Class string
	Count int
}

// eventKinds describes the events the page knows, in the order it shows them: the runners'
// way, then the learning, then what went wrong. An event it does not know follows them under
// its name alone.
var eventKinds = []event{
	{Name: "assigned", Label: "Runners assigned", Hint: "a runner registered and started for a job", Class: "berth-ok"},
	{Name: "would_assign", Label: "Runners it would assign", Hint: "in shadow mode: decided, not started", Class: "berth-accent"},
	{Name: "released", Label: "Runners released", Hint: "their jobs waited no more", Class: ""},
	{Name: "unused", Label: "Runners unused", Hint: "deleted without running a job", Class: ""},
	{Name: "learned", Label: "Runs learned", Hint: "a job's memory peak recorded", Class: "berth-ok"},
	{Name: "underestimated", Label: "Needed more than reserved", Hint: "a run's peak above its reserve", Class: "berth-warn"},
	{Name: "unlearned", Label: "Runs not learned", Hint: "a job ran, its peak was not found", Class: "berth-warn"},
	{Name: "backed_off", Label: "Back-offs", Hint: "a job held back, its runners went unused", Class: "berth-warn"},
	{Name: "failed", Label: "Runners that failed", Hint: "not registered or not started", Class: "berth-bad"},
	{Name: "abandoned", Label: "Jobs abandoned", Hint: "gone from Forgejo while a runner ran them", Class: "berth-bad"},
}

// events are the state's counters as cards: the known ones in their order, then the others.
// Outside shadow mode the runners it would assign are none, and no card.
func events(counts map[string]int, shadow bool) []event {
	var out []event
	for _, k := range eventKinds {
		if n, ok := counts[k.Name]; ok && (n > 0 || shadow || k.Name != "would_assign") {
			k.Count = n
			out = append(out, k)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(counts)) {
		if !slices.ContainsFunc(eventKinds, func(k event) bool { return k.Name == name }) {
			out = append(out, event{Name: name, Label: strings.ReplaceAll(name, "_", " "), Count: counts[name]})
		}
	}
	return out
}

func render(w http.ResponseWriter, name string, src Source) {
	now := time.Now()
	s := src.Snapshot()
	v := view{State: s, Now: now.Unix(), Healthy: src.Healthy(now)}
	for _, h := range slices.Sorted(maps.Keys(s.Hosts)) {
		v.Hosts = append(v.Hosts, hostView{h, s.Hosts[h]})
	}
	v.Events = events(s.Counts, s.Shadow)
	var buf bytes.Buffer
	if err := pages.ExecuteTemplate(&buf, name, v); err != nil {
		http.Error(w, "the page failed: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// The page is the state of one look: never kept.
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(buf.Bytes())
}

// duration says seconds the way people read them: "45 s", "12 min", "3 h 5 min".
func duration(seconds float64) string {
	s := int64(math.Round(seconds))
	switch {
	case s < 90:
		return fmt.Sprintf("%d s", max(s, 0))
	case s < 90*60:
		return fmt.Sprintf("%d min", (s+30)/60)
	case s < 48*3600:
		return fmt.Sprintf("%d h %d min", s/3600, s%3600/60)
	}
	return fmt.Sprintf("%d d", (s+43200)/86400)
}

// ago says how long ago a time (Unix seconds) was; "never" for 0.
func ago(t, now int64) string {
	if t == 0 {
		return "never"
	}
	return duration(float64(now-t)) + " ago"
}

// until says how long until a time (Unix seconds); "now" once it has come.
func until(t, now int64) string {
	if t <= now {
		return "now"
	}
	return "in " + duration(float64(t-now))
}

// mib says an amount of memory: "512 MiB", "1.5 GiB".
func mib(m int) string {
	if m < 1024 {
		return fmt.Sprintf("%d MiB", m)
	}
	return fmt.Sprintf("%.1f GiB", float64(m)/1024)
}

// percent is part of whole in percent, 0 to 100.
func percent(part, whole int) int {
	if whole <= 0 {
		return 0
	}
	return min(100, max(0, part*100/whole))
}

// repoLink links a repository's Actions on the instance (base); the name alone without one.
func repoLink(base, repo string) template.HTML {
	text := html.EscapeString(repo)
	if base == "" || !strings.HasPrefix(base, "http") {
		return template.HTML(text) //nolint:gosec // escaped above
	}
	path := ""
	for _, part := range strings.Split(repo, "/") {
		path += "/" + url.PathEscape(part)
	}
	href := html.EscapeString(base + path + "/actions")
	return template.HTML(`<a href="` + href + `">` + text + `</a>`) //nolint:gosec // escaped above
}

func slotClass(s broker.SlotState) string {
	switch {
	case s.Paused:
		return "berth-warn"
	case s.State == provider.Ready:
		return "berth-ok"
	case s.State == provider.Running || s.State == provider.Assigned:
		return "berth-accent"
	}
	return ""
}

func outcomeClass(o string) string {
	switch o {
	case broker.Placed, broker.Claimed:
		return "berth-ok"
	case broker.Holding, broker.BackedOff:
		return "berth-warn"
	case broker.Unservable:
		return "berth-bad"
	}
	return ""
}

func outcomeName(o string) string {
	return map[string]string{
		broker.Placed: "starting", broker.Claimed: "runner on its way", broker.Waiting: "waiting",
		broker.Holding: "holding a host", broker.Unservable: "no runner", broker.BackedOff: "backed off",
	}[o]
}
