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
	"strconv"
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
	"minutes":      func(m float64) string { return duration(m * 60) },
	"pruneRules":   pruneRules,
	"days":         days,
	"factor":       factor,
	"mib":          mib,
	"percent":      percent,
	"join":         strings.Join,
	"minus":        func(a, b int) int { return a - b },
	"refresh":      func(interval float64) int { return max(5, int(math.Ceil(interval))) },
	"repoLink":     repoLink,
	"jobLink":      jobLink,
	"refLink":      refLink,
	"refName":      broker.RefName,
	"runnerRefs":   runnerRefs,
	"slotName":     slotName,
	"endClass":     endClass,
	"slotClass":    slotClass,
	"outcomeClass": outcomeClass,
	"outcomeName":  outcomeName,
	"since":        func(now int64, seconds float64) int64 { return now - int64(math.Round(seconds)) },
	"neg":          func(f float64) float64 { return -f },
	"elapsed":      func(now, t int64) string { return duration(float64(now - t)) },
}).ParseFS(templates, "*.html"))

// Handler serves / (the status page), /panel (the page's body alone, for another page to
// embed), /metrics (Prometheus' text format), /state (JSON) and /healthz. It takes no
// requests (see HandlerWith).
func Handler(src Source) http.Handler { return HandlerWith(src, nil) }

// HandlerWith is Handler, and with ctl the requests for a job to run now: POST /run-now and
// /run-now/cancel ({"job": <id>, "make_room": <bool>}), for those ctl lets ask; the page and
// the panel then show Run now for them.
func HandlerWith(src Source, ctl *Control) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		render(w, "page", src, ctl.view(r))
	})
	mux.HandleFunc("GET /panel", func(w http.ResponseWriter, r *http.Request) {
		render(w, "panel", src, ctl.view(r))
	})
	mux.HandleFunc("POST /run-now", ctl.handle(false))
	mux.HandleFunc("POST /run-now/cancel", ctl.handle(true))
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
	// Backoffs are the jobs' back-offs by job id, Estimates the waiting jobs by where their
	// estimate came from (only the sources some have).
	Backoffs  map[int64]broker.BackoffState
	Estimates []estimate
	// Control is whether the request may ask for a job to run now.
	Control controlView
}

// estimate is how many waiting jobs' estimates came from a source, as the page says it.
type estimate struct {
	Source string
	Count  int
}

// estimateSources say the sources of the estimates, in the broker's order.
var estimateSources = []struct{ name, label string }{
	{"job", "from the job's runs"}, {"family", "from its matrix family"},
	{"repo", "from its repository"}, {"none", "unknown (a host alone each)"},
}

type hostView struct {
	Name string
	broker.HostState
}

// event is a counter of the broker's events as the page shows it: a card with its name as
// the metric's label says it (the chip, coloured by Class), what it counts, its count since
// the start and of the last hour and day, and the events of its kind kept (newest first),
// which its dialog lists.
type event struct {
	Name  string
	Label string
	Hint  string
	Class string
	Count int
	Hour  int
	Day   int
	List  []broker.Event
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
	{Name: "pruned", Label: "Runs pruned", Hint: "waiting runs cancelled as already obsolete", Class: ""},
}

// events are the state's counters as cards: the known ones in their order, then the others,
// each with its recent counts and events. Outside shadow mode the runners it would assign
// are none, and no card.
func events(s broker.State) []event {
	var out []event
	for _, k := range eventKinds {
		if n, ok := s.Counts[k.Name]; ok && (n > 0 || s.Shadow || k.Name != "would_assign") {
			k.Count = n
			out = append(out, k)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(s.Counts)) {
		if !slices.ContainsFunc(eventKinds, func(k event) bool { return k.Name == name }) {
			out = append(out, event{Name: name, Label: strings.ReplaceAll(name, "_", " "), Count: s.Counts[name]})
		}
	}
	for i := range out {
		out[i].Hour, out[i].Day = s.EventsHour[out[i].Name], s.EventsDay[out[i].Name]
		for _, e := range s.Events {
			if e.Kind == out[i].Name {
				out[i].List = append(out[i].List, e)
			}
		}
	}
	return out
}

func render(w http.ResponseWriter, name string, src Source, ctl controlView) {
	now := time.Now()
	s := src.Snapshot()
	v := view{State: s, Now: now.Unix(), Healthy: src.Healthy(now), Control: ctl}
	for _, h := range slices.Sorted(maps.Keys(s.Hosts)) {
		v.Hosts = append(v.Hosts, hostView{h, s.Hosts[h]})
	}
	v.Events = events(s)
	v.Backoffs = map[int64]broker.BackoffState{}
	for _, b := range s.Backoffs {
		v.Backoffs[b.JobID] = b
	}
	for _, src := range estimateSources {
		if n := s.Estimates[src.name]; n > 0 {
			v.Estimates = append(v.Estimates, estimate{src.label, n})
		}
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

// factor formats a multiplier without trailing zeroes: "1.2×", "1.05×".
func factor(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64) + "×"
}

// days formats a day count without trailing zeroes: "14 d", "30 d".
func days(d float64) string {
	return strconv.FormatFloat(d, 'f', -1, 64) + " d"
}

// pruneRules summarises the active obsolete-run pruning rules.
func pruneRules(p broker.PruneConfigState) string {
	var rules []string
	if p.ClosedPRs {
		rules = append(rules, "closed PRs")
	}
	if p.DeletedBranches {
		rules = append(rules, "deleted branches")
	}
	if p.SupersededBranches {
		rules = append(rules, "superseded branches")
	}
	if len(rules) == 0 {
		return "off"
	}
	return strings.Join(rules, ", ") + " (every " + duration(p.CheckSeconds) + ")"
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

// jobLink names a job, linked to its page where the broker found it (an http(s) address
// only).
func jobLink(name, link string) template.HTML {
	text := html.EscapeString(name)
	if !strings.HasPrefix(link, "https://") && !strings.HasPrefix(link, "http://") {
		return template.HTML(text) //nolint:gosec // escaped above
	}
	return template.HTML(`<a href="` + html.EscapeString(link) + `">` + text + `</a>`) //nolint:gosec // escaped above
}

// refLink names a job's git ref (see broker.Run.Ref) as a chip, linked to the branch, the
// tag or the pull request on the instance (base) where the ref tells which it is; nothing
// for no ref.
func refLink(base, repo, ref string) template.HTML {
	if ref == "" {
		return ""
	}
	name := broker.RefName(ref)
	kind, path := "ref", ""
	switch {
	case strings.HasPrefix(ref, "refs/heads/"):
		kind, path = "branch", "/src/branch/"+escapePath(name)
	case strings.HasPrefix(ref, "refs/tags/"):
		kind, path = "tag", "/src/tag/"+escapePath(name)
	case strings.HasPrefix(ref, "refs/pull/") && name != ref:
		kind, path = "pull request", "/pulls/"+url.PathEscape(strings.TrimPrefix(name, "#"))
	}
	attrs := ` class="berth-ref" title="` + html.EscapeString(kind+" "+name) + `"`
	text := html.EscapeString(name)
	owner, repoName, ok := strings.Cut(repo, "/")
	if path == "" || !ok || owner == "" || repoName == "" || !strings.HasPrefix(base, "http") {
		return template.HTML(`<span` + attrs + `>` + text + `</span>`) //nolint:gosec // escaped above
	}
	href := base + "/" + url.PathEscape(owner) + "/" + url.PathEscape(repoName) + path
	return template.HTML(`<a` + attrs + ` href="` + html.EscapeString(href) + `">` + text + `</a>`) //nolint:gosec // escaped above
}

// escapePath escapes each part of a slash-separated name (a branch's feat/x) for a URL path.
func escapePath(name string) string {
	parts := strings.Split(name, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

// runnerRefs are the ref names (see broker.RefName) a runner's row is about, for the ref
// filter: its running job's, else its candidates', space-separated (a git ref has no space).
func runnerRefs(a broker.AssignmentState) string {
	var names []string
	add := func(ref string) {
		if n := broker.RefName(ref); n != "" && !slices.Contains(names, n) {
			names = append(names, n)
		}
	}
	if a.Running != nil {
		add(a.Running.Ref)
	} else {
		for _, j := range a.Candidates {
			add(j.Ref)
		}
	}
	return strings.Join(names, " ")
}

// slotName says what a runner's slot does, as people read it.
func slotName(state string) string {
	switch state {
	case provider.Pending:
		return "handed over"
	case provider.Assigned:
		return "waiting for its job"
	case provider.Running:
		return "running"
	case "":
		return "not reported"
	}
	return state
}

// endClass colours a job's end.
func endClass(end string) string {
	switch end {
	case "success":
		return "berth-ok"
	case "failure":
		return "berth-bad"
	}
	return ""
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
