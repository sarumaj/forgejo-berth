// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// State is what the broker publishes after every look (the /state endpoint, state_file).
// It holds no token.
type State struct {
	LastTick    int64                `json:"last_tick"`
	Shadow      bool                 `json:"shadow"`
	Waiting     int                  `json:"waiting"`
	Unservable  int                  `json:"unservable"`
	Hosts       map[string]HostState `json:"hosts"`
	Assignments []AssignmentState    `json:"assignments"`
	Counts      map[string]int       `json:"counts"`
	// Pruned counts obsolete waiting runs cancelled by reason (omitted when pruning is off).
	Pruned      map[string]int `json:"pruned,omitempty"`
	Estimates   map[string]int `json:"estimates"`
	JobsLearned int            `json:"jobs_learned"`
	// Backoffs are the waiting jobs whose runners went unused, held back or counting.
	Backoffs []BackoffState `json:"backoffs"`
	// Cycles are the slots' reset cycles the broker runs itself (the docker and incus
	// providers); an SSH host's cycles write their own metrics on the host.
	Cycles []provider.CycleStats `json:"cycles,omitempty"`
	// IntervalSeconds is the time between two looks, NextTick when the next one starts
	// (Unix seconds; the end of this look and the interval), StarveSeconds how long a job
	// waits before it holds a host.
	IntervalSeconds float64 `json:"interval_seconds"`
	// ForgejoURL is the instance the jobs are of, for links to them.
	ForgejoURL    string  `json:"forgejo_url"`
	NextTick      int64   `json:"next_tick"`
	StarveSeconds float64 `json:"starve_seconds"`
	// Jobs are the waiting jobs, oldest first, with what this look decided for each.
	Jobs []JobState `json:"jobs"`
	// Stopped are the runners stopped to make room for jobs to run now.
	Stopped []StoppedState `json:"stopped"`
	// Recent are the last runs learned, newest first.
	Recent []RunState `json:"recent"`
	// Events are the last events, newest first (at most maxEvents); EventsHour and EventsDay
	// count each kind's of the last hour and day. Started is when the broker started (Unix
	// seconds), since when Counts count; Version its version.
	Events     []Event        `json:"events"`
	EventsHour map[string]int `json:"events_hour"`
	EventsDay  map[string]int `json:"events_day"`
	Started    int64          `json:"started"`
	Version    string         `json:"version,omitempty"`
	// Config is the broker's active settings, without tokens or file paths.
	Config *ConfigState `json:"config,omitempty"`
}

// ConfigState is the broker's active settings, without tokens or file paths.
type ConfigState struct {
	Provider        string              `json:"provider"`
	IntervalSeconds float64             `json:"interval_seconds"`
	UnusedMinutes   float64             `json:"unused_minutes"`
	StarveMinutes   float64             `json:"starve_minutes"`
	RunnerPrefix    string              `json:"runner_prefix"`
	Estimate        EstimateConfigState `json:"estimate"`
	CPU             CPUConfigState      `json:"cpu"`
	Backoff         BackoffConfigState  `json:"backoff"`
	Prune           PruneConfigState    `json:"prune"`
	TrustedOwners   []string            `json:"trusted_owners,omitempty"`
	TrustedLabels   []string            `json:"trusted_labels,omitempty"`
	SharedLabels    []string            `json:"shared_labels,omitempty"`
}

// EstimateConfigState holds the memory estimation settings.
type EstimateConfigState struct {
	HistoryRuns    int     `json:"history_runs"`
	SpikeDays      float64 `json:"spike_days"`
	Margin         float64 `json:"margin"`
	RelativeMargin float64 `json:"relative_margin"`
	FloorMiB       int     `json:"floor_mib"`
	UnknownMiB     int     `json:"unknown_mib"`
	RetentionDays  float64 `json:"retention_days"`
}

// CPUConfigState holds the CPU admission settings.
type CPUConfigState struct {
	Overcommit   float64 `json:"overcommit"`
	UnknownCores float64 `json:"unknown_cores"`
}

// BackoffConfigState holds the unused-runner back-off settings.
type BackoffConfigState struct {
	UnusedRuns  int     `json:"unused_runs"`
	BaseMinutes float64 `json:"base_minutes"`
	MaxMinutes  float64 `json:"max_minutes"`
}

// PruneConfigState holds the obsolete-run pruning settings.
type PruneConfigState struct {
	ClosedPRs          bool    `json:"closed_prs"`
	DeletedBranches    bool    `json:"deleted_branches"`
	SupersededBranches bool    `json:"superseded_branches"`
	CheckSeconds       float64 `json:"check_seconds"`
}

// Enabled tells whether any pruning rule is active.
func (p PruneConfigState) Enabled() bool {
	return p.ClosedPRs || p.DeletedBranches || p.SupersededBranches
}

// HostState is a host's part of the state.
type HostState struct {
	Reachable   bool `json:"reachable"`
	ReservedMiB int  `json:"reserved_mib"`
	// MemoryMiB is what its jobs may use together; CPUCores and ReservedCores its cores and
	// those reserved (0 without the CPU admission); MaxJobs its cap (0: none).
	MemoryMiB     int      `json:"memory_mib"`
	CPUCores      float64  `json:"cpu_cores,omitempty"`
	ReservedCores float64  `json:"reserved_cores,omitempty"`
	MaxJobs       int      `json:"max_jobs,omitempty"`
	Features      []string `json:"features,omitempty"`
	// Slots are its slots as it reported them at this look (none when it did not answer).
	Slots []SlotState `json:"slots"`
}

// SlotState is a slot as the state shows it.
type SlotState struct {
	Container  string `json:"container"`
	State      string `json:"state"`
	Assignment string `json:"assignment,omitempty"`
	Paused     bool   `json:"paused,omitempty"`
	// RunningRepo and RunningTask are what its runner runs, once its journal names them.
	RunningRepo string `json:"running_repo,omitempty"`
	RunningTask int64  `json:"running_task,omitempty"`
	// Cycle is its reset cycle, where the broker runs it (the docker and incus providers).
	Cycle *provider.CycleStats `json:"cycle,omitempty"`
}

// AssignmentState is an assignment as the state shows it.
type AssignmentState struct {
	ID           string   `json:"id"`
	Host         string   `json:"host"`
	Container    string   `json:"container"`
	Scope        string   `json:"scope"`
	Labels       []string `json:"labels"`
	ReserveMiB   int      `json:"reserve_mib"`
	ReserveCores float64  `json:"reserve_cores,omitempty"`
	Exclusive    bool     `json:"exclusive"`
	Since        int64    `json:"since"`
	// Candidates are the first jobs its runner could take when it was registered, oldest
	// first (at most maxCandidates), of CandidateCount.
	Candidates     []JobRef `json:"candidates"`
	CandidateCount int      `json:"candidate_count"`
	// SlotState is its slot's state at this look (pending, assigned, running, ...; "" when
	// its host did not answer), Running the job its runner runs.
	SlotState string        `json:"slot_state,omitempty"`
	Running   *RunningState `json:"running,omitempty"`
}

// RunningState is the job a runner runs: its task, and once Forgejo told it, its job's name,
// its run's title and number, its status there and its page (the job's, else the run's).
type RunningState struct {
	Task      int64  `json:"task,omitempty"`
	Repo      string `json:"repo,omitempty"`
	Name      string `json:"name,omitempty"`
	Title     string `json:"title,omitempty"`
	RunNumber int64  `json:"run_number,omitempty"`
	Status    string `json:"status,omitempty"`
	URL       string `json:"url,omitempty"`
	// Ref is its run's git ref (see Run.Ref).
	Ref string `json:"ref,omitempty"`
	// Since is when the broker first saw it run (Unix seconds).
	Since int64 `json:"since"`
}

// JobRef names a job, and its page in Forgejo and its run's git ref (see Run.Ref) once the
// broker found them.
type JobRef struct {
	ID    int64  `json:"id"`
	RunID int64  `json:"run_id"`
	Repo  string `json:"repo"`
	Name  string `json:"name"`
	URL   string `json:"url,omitempty"`
	Ref   string `json:"ref,omitempty"`
}

// RefName is how people name a git ref: a branch's or a tag's name, a pull request's "#12";
// a ref of another kind (or a short name already) as it is.
func RefName(ref string) string {
	if n, ok := strings.CutPrefix(ref, "refs/pull/"); ok {
		if n, ok := strings.CutSuffix(n, "/head"); ok && n != "" {
			return "#" + n
		}
	}
	for _, prefix := range []string{"refs/heads/", "refs/tags/"} {
		if n, ok := strings.CutPrefix(ref, prefix); ok && n != "" {
			return n
		}
	}
	return ref
}

// maxCandidates are the candidates an assignment's state names.
const maxCandidates = 3

// JobState is a waiting job and what the last look decided for it (see Decision).
type JobState struct {
	JobRef
	RunsOn         []string          `json:"runs_on"`
	WaitedSeconds  float64           `json:"waited_seconds"`
	EstimateMiB    int               `json:"estimate_mib"`
	EstimateSource string            `json:"estimate_source"`
	Outcome        string            `json:"outcome"`
	Reason         string            `json:"reason"`
	Host           string            `json:"host,omitempty"`
	Container      string            `json:"container,omitempty"`
	ReserveMiB     int               `json:"reserve_mib,omitempty"`
	Exclusive      bool              `json:"exclusive,omitempty"`
	Cores          float64           `json:"cores,omitempty"`
	Hosts          map[string]string `json:"hosts,omitempty"`
	StarveIn       float64           `json:"starve_in_seconds,omitempty"`
	// RunNow is set for a job someone asked to run now (by RunNowBy), MakeRoom when running
	// jobs may be stopped for it; Stop are the runners stopped for it at this look.
	// RunNowPending is a mark the broker's next look takes (asked since this one).
	RunNow        bool     `json:"run_now,omitempty"`
	MakeRoom      bool     `json:"make_room,omitempty"`
	RunNowBy      string   `json:"run_now_by,omitempty"`
	RunNowPending bool     `json:"run_now_pending,omitempty"`
	Stop          []string `json:"stop,omitempty"`
}

// StoppedState is a runner stopped to make room, until its slot is resumed and its job runs
// again.
type StoppedState struct {
	Host      string  `json:"host"`
	Container string  `json:"container"`
	For       JobRef  `json:"for"`
	Since     int64   `json:"since"`
	Task      int64   `json:"task"`
	TaskRepo  string  `json:"task_repo"`
	Job       *JobRef `json:"job,omitempty"`
	Resumed   bool    `json:"resumed"`
	Rerun     bool    `json:"rerun"`
}

// RunState is a run learned (history.Run).
type RunState struct {
	Repo        string  `json:"repo"`
	Name        string  `json:"name"`
	Host        string  `json:"host"`
	At          int64   `json:"at"`
	Seconds     float64 `json:"seconds"`
	PeakMiB     int     `json:"peak_mib"`
	ReservedMiB int     `json:"reserved_mib"`
	CPUCores    float64 `json:"cpu_cores,omitempty"`
	// URL is the job's page, Ended how it ended (success, failure); "" for runs learned
	// before they were kept.
	URL   string `json:"url,omitempty"`
	Ended string `json:"ended,omitempty"`
	// Ref is its run's git ref (see Run.Ref); "" for runs learned before they were kept.
	Ref string `json:"ref,omitempty"`
}

// recentRuns are the runs the state shows.
const recentRuns = 100

// BackoffState is a job's back-off as the state shows it.
type BackoffState struct {
	JobID int64  `json:"job_id"`
	RunID int64  `json:"run_id"`
	Repo  string `json:"repo"`
	Name  string `json:"name"`
	URL   string `json:"url,omitempty"`
	// Unused counts the runners in a row that went unused while it waited.
	Unused int `json:"unused"`
	// BackedOff tells whether it is held back now, Until until when (0: never backed off).
	BackedOff bool  `json:"backed_off"`
	Until     int64 `json:"until"`
}

// BackedOff counts the jobs held back now.
func (s State) BackedOff() int {
	n := 0
	for _, e := range s.Backoffs {
		if e.BackedOff {
			n++
		}
	}
	return n
}

var estimateSources = []string{"job", "family", "repo", "none"}

func (b *Broker) publish(now float64, waiting, unservable int, sources map[string]int) {
	known, err := b.history.Known()
	if err != nil {
		b.log.Error("the history's jobs were not counted", "error", err)
	}
	s := State{
		LastTick:    int64(now),
		Shadow:      b.shadow,
		Waiting:     waiting,
		Unservable:  unservable,
		Hosts:       map[string]HostState{},
		Assignments: []AssignmentState{},
		Counts:      maps.Clone(b.counts),
		Pruned:      maps.Clone(b.prunedReasons),
		Estimates:   map[string]int{},
		JobsLearned: known,
		Backoffs:    []BackoffState{},
		Started:     int64(b.started),
		Version:     b.version,
		Events:      []Event{},
	}
	for i := len(b.events) - 1; i >= 0; i-- {
		e := b.events[i]
		if e.Job != nil && ((e.Job.URL == "" && b.links[e.Job.ID] != "" && e.Job.ID != 0) ||
			(e.Job.Ref == "" && b.refs[e.Job.RunID] != "" && e.Job.RunID != 0)) {
			j := *e.Job
			j.URL = cmp.Or(j.URL, b.links[j.ID])
			j.Ref = cmp.Or(j.Ref, b.refs[j.RunID])
			e.Job = &j
		}
		s.Events = append(s.Events, e)
	}
	s.EventsHour, s.EventsDay = b.recentCounts(now)
	for _, id := range slices.Sorted(maps.Keys(b.backoffs)) {
		e := b.backoffs[id]
		s.Backoffs = append(s.Backoffs, BackoffState{JobID: id, RunID: e.Job.RunID, Repo: e.Job.Repo,
			Name: e.Job.Name, URL: b.links[id], Unused: e.Unused, BackedOff: e.active(now), Until: int64(e.Until)})
	}
	for _, src := range estimateSources {
		s.Estimates[src] = sources[src]
	}
	cycles := map[[2]string]provider.CycleStats{}
	if r, ok := b.slots.(provider.CycleReporter); ok {
		s.Cycles = r.Cycles()
		for _, c := range s.Cycles {
			cycles[[2]string{c.Host, c.Container}] = c
		}
	}
	slotOf := map[string]provider.Slot{}
	for _, h := range b.cfg.Hosts {
		hs := HostState{Reachable: b.reachable[h.Name], MemoryMiB: h.MemoryMiB, CPUCores: h.CPUCores,
			MaxJobs: h.MaxJobs, Features: h.Features, Slots: []SlotState{}}
		for _, sl := range b.seen {
			if sl.Host == h.Name {
				st := SlotState{Container: sl.Container, State: sl.State,
					Assignment: sl.Assignment, Paused: sl.Paused, RunningRepo: sl.RunningRepo,
					RunningTask: sl.RunningTask}
				if c, ok := cycles[[2]string{sl.Host, sl.Container}]; ok {
					st.Cycle = &c
				}
				hs.Slots = append(hs.Slots, st)
				if sl.Assignment != "" {
					slotOf[sl.Assignment] = sl
				}
			}
		}
		slices.SortFunc(hs.Slots, func(x, y SlotState) int { return strings.Compare(x.Container, y.Container) })
		s.Hosts[h.Name] = hs
	}
	for _, a := range b.assignments() {
		if hs, ok := s.Hosts[a.Host]; ok {
			hs.ReservedMiB += a.ReserveMiB
			hs.ReservedCores += a.ReserveCores
			s.Hosts[a.Host] = hs
		}
		as := AssignmentState{
			ID: a.ID, Host: a.Host, Container: a.Container, Scope: a.Scope, Labels: a.Labels,
			ReserveMiB: a.ReserveMiB, ReserveCores: a.ReserveCores, Exclusive: a.Exclusive, Since: int64(a.Since),
			Candidates: []JobRef{}, CandidateCount: len(a.Candidates),
		}
		for _, j := range a.Candidates[:min(len(a.Candidates), maxCandidates)] {
			as.Candidates = append(as.Candidates, b.ref(j))
		}
		if sl, ok := slotOf[a.ID]; ok {
			as.SlotState = sl.State
			as.Running = b.runningJob(a, sl)
		}
		s.Assignments = append(s.Assignments, as)
	}
	s.IntervalSeconds = b.cfg.IntervalSeconds
	s.ForgejoURL = strings.TrimRight(b.cfg.Forgejo.WebURL, "/")
	s.StarveSeconds = b.cfg.StarveMinutes * 60
	s.NextTick = int64(math.Ceil(b.clock() + b.cfg.IntervalSeconds))
	s.Config = &ConfigState{
		Provider:        b.cfg.Provider.Type,
		IntervalSeconds: b.cfg.IntervalSeconds,
		UnusedMinutes:   b.cfg.UnusedMinutes,
		StarveMinutes:   b.cfg.StarveMinutes,
		RunnerPrefix:    b.cfg.RunnerPrefix,
		Estimate: EstimateConfigState{
			HistoryRuns:    b.cfg.Estimate.HistoryRuns,
			SpikeDays:      b.cfg.Estimate.SpikeDays,
			Margin:         b.cfg.Estimate.Margin,
			RelativeMargin: b.cfg.Estimate.RelativeMargin,
			FloorMiB:       b.cfg.Estimate.FloorMiB,
			UnknownMiB:     b.cfg.Estimate.Unknown(),
			RetentionDays:  b.cfg.Estimate.RetentionDays,
		},
		CPU: CPUConfigState{
			Overcommit:   b.cfg.CPU.Overcommit,
			UnknownCores: b.cfg.CPU.UnknownCores,
		},
		Backoff: BackoffConfigState{
			UnusedRuns:  b.cfg.Backoff.Runs(),
			BaseMinutes: b.cfg.Backoff.BaseMinutes,
			MaxMinutes:  b.cfg.Backoff.MaxMinutes,
		},
		Prune: PruneConfigState{
			ClosedPRs:          b.cfg.Prune.ClosedPRs,
			DeletedBranches:    b.cfg.Prune.DeletedBranches,
			SupersededBranches: b.cfg.Prune.SupersededBranches,
			CheckSeconds:       b.cfg.Prune.CheckSeconds,
		},
		TrustedOwners: slices.Sorted(maps.Keys(b.cfg.Trusted.Owners)),
		TrustedLabels: slices.Clone(b.cfg.Trusted.Labels),
		SharedLabels:  slices.Clone(b.cfg.Shared.Labels),
	}
	s.Jobs = []JobState{}
	b.ctl.Lock()
	marks := maps.Clone(b.marks)
	b.ctl.Unlock()
	for _, d := range b.decisions {
		e := b.estimates[d.Job.ID]
		m, marked := marks[d.Job.ID]
		s.Jobs = append(s.Jobs, JobState{
			JobRef: b.ref(d.Job), RunsOn: d.Job.RunsOn, WaitedSeconds: math.Round(d.Waited),
			EstimateMiB: e.peakMiB, EstimateSource: e.source, Outcome: d.Outcome, Reason: d.Reason,
			Host: d.Host, Container: d.Container, ReserveMiB: d.ReserveMiB, Exclusive: d.Exclusive,
			Cores: d.Cores, Hosts: d.Hosts, StarveIn: math.Round(d.StarveIn),
			RunNow: marked, MakeRoom: m.MakeRoom, RunNowBy: m.By, RunNowPending: marked && !m.Noted, Stop: d.Stop,
		})
	}
	s.Stopped = []StoppedState{}
	for _, id := range slices.Sorted(maps.Keys(b.stopped)) {
		st := b.stopped[id]
		ss := StoppedState{Host: st.Host, Container: st.Container, For: b.ref(st.For), Since: int64(st.Since),
			Task: st.Task, TaskRepo: st.TaskRepo, Resumed: st.Resumed, Rerun: st.Rerun}
		if st.Job.ID != 0 {
			r := b.ref(st.Job)
			ss.Job = &r
		}
		s.Stopped = append(s.Stopped, ss)
	}
	s.Recent = []RunState{}
	runs, err := b.history.Recent(recentRuns)
	if err != nil {
		b.log.Error("the history's recent runs were not read", "error", err)
	}
	for _, r := range runs {
		s.Recent = append(s.Recent, RunState{Repo: r.Repo, Name: r.Name, Host: r.Host, At: int64(r.At),
			Seconds: math.Round(r.Seconds), PeakMiB: r.PeakMiB, ReservedMiB: r.ReservedMiB, CPUCores: r.CPUCores,
			URL: r.URL, Ended: r.Ended, Ref: r.Ref})
	}
	b.mu.Lock()
	b.state = s
	b.mu.Unlock()
}

// Snapshot returns the state of the last look.
//
// The waiting jobs' marks are the ones of now, not of the last look: a job asked to run now
// (or taken back) shows so at once, the next look taking it.
func (b *Broker) Snapshot() State {
	// Both at once, so that a mark taken back and the look that noted it are not mixed (ctl
	// before mu; nothing takes them the other way round).
	b.ctl.Lock()
	b.mu.Lock()
	marks := maps.Clone(b.marks)
	s := b.state
	b.mu.Unlock()
	b.ctl.Unlock()
	s.Jobs = slices.Clone(s.Jobs)
	for i, j := range s.Jobs {
		m, marked := marks[j.ID]
		j.RunNow, j.MakeRoom, j.RunNowBy, j.RunNowPending = marked, m.MakeRoom, m.By, marked && !m.Noted
		s.Jobs[i] = j
	}
	return s
}

// Healthy tells whether the last look is younger than three intervals.
func (b *Broker) Healthy(now time.Time) bool {
	s := b.Snapshot()
	return s.LastTick > 0 && float64(now.Unix()-s.LastTick) < 3*b.cfg.IntervalSeconds+1
}

// Metrics returns the state in Prometheus' text format.
func (s State) Metrics() string {
	var w strings.Builder
	metric := func(name, kind, help string) {
		fmt.Fprintf(&w, "# HELP forgejo_berth_%s %s\n# TYPE forgejo_berth_%s %s\n", name, help, name, kind)
	}
	metric("last_tick_seconds", "gauge", "When the broker last looked at the jobs and slots.")
	fmt.Fprintf(&w, "forgejo_berth_last_tick_seconds %d\n", s.LastTick)
	metric("shadow", "gauge", "Whether the broker only computes and logs its decisions.")
	fmt.Fprintf(&w, "forgejo_berth_shadow %d\n", btoi(s.Shadow))
	metric("waiting_jobs", "gauge", "Jobs waiting for a runner (all), and those no runner may take.")
	fmt.Fprintf(&w, "forgejo_berth_waiting_jobs{kind=\"all\"} %d\n", s.Waiting)
	fmt.Fprintf(&w, "forgejo_berth_waiting_jobs{kind=\"unservable\"} %d\n", s.Unservable)
	hosts := slices.Sorted(maps.Keys(s.Hosts))
	metric("host_reachable", "gauge", "Whether the host answered the last status.")
	for _, h := range hosts {
		fmt.Fprintf(&w, "forgejo_berth_host_reachable{host=%q} %d\n", h, btoi(s.Hosts[h].Reachable))
	}
	metric("reserved_mib", "gauge", "Memory the broker reserved on a host for its runners.")
	for _, h := range hosts {
		fmt.Fprintf(&w, "forgejo_berth_reserved_mib{host=%q} %d\n", h, s.Hosts[h].ReservedMiB)
	}
	metric("events_total", "counter", "Runners assigned, jobs learned or not, runners unused, failures, jobs backed off.")
	for _, e := range slices.Sorted(maps.Keys(s.Counts)) {
		fmt.Fprintf(&w, "forgejo_berth_events_total{event=%q} %d\n", e, s.Counts[e])
	}
	if len(s.Pruned) > 0 {
		metric("pruned_runs_total", "counter", "Waiting workflow runs cancelled as already obsolete, by reason.")
		for _, r := range slices.Sorted(maps.Keys(s.Pruned)) {
			fmt.Fprintf(&w, "forgejo_berth_pruned_runs_total{reason=%q} %d\n", r, s.Pruned[r])
		}
	}
	metric("estimates", "gauge", "Waiting jobs by where their memory estimate came from.")
	for _, src := range estimateSources {
		fmt.Fprintf(&w, "forgejo_berth_estimates{source=%q} %d\n", src, s.Estimates[src])
	}
	metric("jobs_learned", "gauge", "Jobs with a memory history.")
	fmt.Fprintf(&w, "forgejo_berth_jobs_learned %d\n", s.JobsLearned)
	metric("backed_off_jobs", "gauge", "Waiting jobs held back because their runners went unused.")
	fmt.Fprintf(&w, "forgejo_berth_backed_off_jobs %d\n", s.BackedOff())
	w.WriteString(provider.CycleMetrics(s.Cycles))
	return w.String()
}

func btoi(v bool) int {
	if v {
		return 1
	}
	return 0
}

// WriteFile writes data to path at once: readers never see half of it.
func WriteFile(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
