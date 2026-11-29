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
	"pagerInputs":  pagerInputs,
	"since":        func(now int64, seconds float64) int64 { return now - int64(math.Round(seconds)) },
	"neg":          func(f float64) float64 { return -f },
	"pagerLinks":   pagerLinks,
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

type event struct {
	Name  string
	Count int
}

func render(w http.ResponseWriter, name string, src Source) {
	now := time.Now()
	s := src.Snapshot()
	v := view{State: s, Now: now.Unix(), Healthy: src.Healthy(now)}
	for _, h := range slices.Sorted(maps.Keys(s.Hosts)) {
		v.Hosts = append(v.Hosts, hostView{h, s.Hosts[h]})
	}
	for _, e := range slices.Sorted(maps.Keys(s.Counts)) {
		v.Events = append(v.Events, event{e, s.Counts[e]})
	}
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

// pageRows are the rows of a table's page.
const pageRows = 10

// pagerInputs starts a paged table (id names it in the panel, n is its rows): a radio
// button per page, the first checked, and the rules that show the checked page's rows alone
// and mark its link. CSS alone, as a host page that embeds the panel runs none of its
// scripts; nothing for a table of one page.
func pagerInputs(id string, n int) template.HTML {
	pages := (n + pageRows - 1) / pageRows
	if pages < 2 {
		return ""
	}
	var b strings.Builder
	b.WriteString("<style>")
	for p := 1; p <= pages; p++ {
		r := fmt.Sprintf("#berth-%s-p%d", id, p)
		label := fmt.Sprintf(`.berth-pager [for=berth-%s-p%d]`, id, p)
		fmt.Fprintf(&b, "%s:checked~.berth-scroll tbody>tr:not(:nth-child(n+%d):nth-child(-n+%d)){display:none}",
			r, (p-1)*pageRows+1, p*pageRows)
		fmt.Fprintf(&b, "%s:checked~%s{border-color:var(--b-accent);background:var(--b-accent);color:var(--berth-on-accent,#fff)}",
			r, label)
		fmt.Fprintf(&b, "%s:focus-visible~%s{outline:2px solid var(--b-accent);outline-offset:1px}", r, label)
	}
	b.WriteString("</style>")
	for p := 1; p <= pages; p++ {
		checked := ""
		if p == 1 {
			checked = " checked"
		}
		fmt.Fprintf(&b, `<input type="radio" class="berth-radio" name="berth-%s-page" id="berth-%s-p%d" aria-label="page %d"%s>`,
			id, id, p, p, checked)
	}
	return template.HTML(b.String()) //nolint:gosec // ids from the template, numbers
}

// pagerLinks are a paged table's page links, after the table (see pagerInputs).
func pagerLinks(id string, n int) template.HTML {
	pages := (n + pageRows - 1) / pageRows
	if pages < 2 {
		return ""
	}
	var b strings.Builder
	b.WriteString(`<div class="berth-pager">`)
	for p := 1; p <= pages; p++ {
		fmt.Fprintf(&b, `<label for="berth-%s-p%d">%d</label>`, id, p, p)
	}
	fmt.Fprintf(&b, `<span class="berth-muted">%d in all, %d a page</span></div>`, n, pageRows)
	return template.HTML(b.String()) //nolint:gosec // ids from the template, numbers
}
