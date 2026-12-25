// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"git.ciepiela.org/dawid/forgejo-berth/internal/config"
	"git.ciepiela.org/dawid/forgejo-berth/internal/history"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

const (
	day = 86400.0
	// pruneEvery is the time between two prunings of the history (seconds).
	pruneEvery = day
	// releaseAfter and releaseLooks: a runner none of whose jobs waits any more (its run
	// deleted or cancelled, another runner took them) is released once it is that old
	// (seconds) and still idle at that many looks in a row.
	releaseAfter = 60.0
	releaseLooks = 2
	// goneEvery is the time between two looks at a running task in Forgejo (seconds); a task
	// gone (its run deleted) or cancelled is abandoned at goneLooks looks in a row, one that
	// ended there while its runner still runs at endedLooks (a runner exits within seconds of
	// its job's end, and its last report may come after Forgejo's).
	goneEvery  = 30.0
	goneLooks  = 2
	endedLooks = 4
	// LostAfter is how long an assignment no slot reports is kept (seconds): a slot takes a
	// few seconds to pick an assignment up, and a look may miss it.
	LostAfter = 90.0
)

// learnedEnds are the jobs' ends the history learns from: a cancelled job stopped early.
var learnedEnds = []string{"success", "failure"}

// Events are the counters the broker keeps.
var Events = []string{"assigned", "learned", "unlearned", "unused", "failed", "underestimated",
	"released", "would_assign", "backed_off", "abandoned", "run_now", "made_room", "rerun", "pruned"}

// Runner is a runner of one of the broker's scopes.
type Runner struct {
	Scope string
	ID    int64
	Name  string
}

// Registered is a runner Forgejo just registered; Token is secret.
type Registered struct {
	ID    int64
	UUID  string
	Token string
}

// Forge is what the broker asks Forgejo.
type Forge interface {
	// WaitingJobs returns the jobs waiting for a runner.
	WaitingJobs(ctx context.Context) ([]Job, error)
	// Register registers an ephemeral runner of the scope.
	Register(ctx context.Context, scope, name string) (Registered, error)
	// Delete removes a runner; one gone already is fine.
	Delete(ctx context.Context, scope string, id int64) error
	// Runners lists the runners of the broker's scopes.
	Runners(ctx context.Context) ([]Runner, error)
	// TaskJob tells which of the candidates ran as the task and how it ended (success,
	// failure, cancelled, ...); found false when none did; an error when a run could not be
	// read (deleted).
	TaskJob(ctx context.Context, task int64, candidates []Job) (job Job, end string, found bool, err error)
}

// Task is a task (a job run by a runner) as Forgejo tells it.
type Task struct {
	// Status is running, success, failure, cancelled, ...; "" when not known.
	Status string
	// Name is its job's name, Title its run's title, RunNumber the run's number in its
	// repository, URL the run's page and Ref its git ref (see Run.Ref).
	Name      string
	Title     string
	RunNumber int64
	URL       string
	Ref       string
}

// TaskChecker is a Forge that tells how a running task stands: its status, its job and run,
// and whether it is there at all (a deleted run's tasks are not). The broker gives up the
// runners of jobs gone so (abandonGone), and shows what each runner runs.
type TaskChecker interface {
	TaskStatus(ctx context.Context, repo string, id int64) (task Task, found bool, err error)
}

// JobLinker is a Forge that tells the pages of a run's jobs, by job id, for the status page.
type JobLinker interface {
	JobLinks(ctx context.Context, repo string, run int64) (map[int64]string, error)
}

// Broker is one look at the jobs and the slots after another.
type Broker struct {
	cfg      *config.Config
	forge    Forge
	slots    provider.Provider
	history  *history.History
	log      *slog.Logger
	now      func() time.Time
	shadow   bool
	mu       sync.Mutex
	state    State
	assigned map[string]Assignment
	counts   map[string]int
	sources  map[string]int
	prunedAt float64
	// reachable is whether each host answered its last status.
	reachable map[string]bool
	// orphaned counts the looks in a row an assignment's jobs did not wait; released are
	// those asked to release.
	orphaned map[string]int
	released map[string]bool
	// gone counts the looks in a row a running assignment's task was gone from Forgejo (or
	// ended there), lookedAt is when it was last looked at, abandoned those given up.
	gone      map[string]int
	lookedAt  map[string]float64
	abandoned map[string]bool
	// firstSeen is when each waiting job was first seen (Forgejo does not say since when).
	firstSeen map[int64]float64
	// backoffs are the waiting jobs whose runners went unused, by job id; unused the runners
	// settled unused since the last look at the jobs.
	backoffs map[int64]Backoff
	unused   []Assignment
	// decisions and seen are the last look's, for the state: why each job got a runner or
	// not, and the slots the hosts that answered reported.
	decisions []Decision
	seen      []provider.Slot
	estimates map[int64]jobEstimate
	// events are the last events (oldest first), times each kind's of the last day; started
	// is when the broker started, version its version, both for the state.
	events  []Event
	times   map[string][]float64
	started float64
	version string
	// links are the jobs' pages, by job id; linkTried when each run's were last read.
	links     map[int64]string
	linkTried map[int64]float64
	// refs are the runs' git refs, by run id (see Run.Ref): "" for a run read without one.
	refs map[int64]string
	// tasks are what the runners run as Forgejo told it, runningSince since when they run,
	// by assignment.
	tasks        map[string]Task
	runningSince map[string]float64
	// ctl guards what the status page's requests change: marks are the jobs to run now, by
	// job id, waitingNow the waiting jobs of the last look (those that may be marked),
	// cancelled the marks taken back since. stopped are the runners stopped to make room, by
	// assignment (the loop's alone).
	ctl        sync.Mutex
	marks      map[int64]Mark
	waitingNow map[int64]Job
	cancelled  []cancelled
	stopped    map[string]*Stopped
	// wake asks the loop for a look before its interval is over (see Wake).
	wake chan struct{}
	// pruneChecked tracks when each waiting run was last checked for obsolescence,
	// pruneRunCache caches its immutable metadata while it waits, pruneShadow deduplicates
	// shadow-mode logs, and prunedReasons counts cancellations by reason.
	pruneChecked  map[int64]float64
	pruneRunCache map[int64]Run
	pruneShadow   map[int64]bool
	prunedReasons map[string]int
}

// jobEstimate is a waiting job's learned peak (0: none) and where it came from.
type jobEstimate struct {
	peakMiB int
	source  string
}

// Options are the broker's collaborators besides the configuration.
type Options struct {
	Forge    Forge
	Provider provider.Provider
	History  *history.History
	Log      *slog.Logger
	// Now is the clock (time.Now when nil).
	Now func() time.Time
	// Version is the broker's version, for the state.
	Version string
}

// New makes a broker; it takes over the assignments kept in the history.
func New(cfg *config.Config, o Options) (*Broker, error) {
	b := &Broker{
		cfg:           cfg,
		forge:         o.Forge,
		slots:         o.Provider,
		history:       o.History,
		log:           o.Log,
		now:           o.Now,
		shadow:        cfg.Shadow || o.History.ReadOnly(),
		counts:        map[string]int{},
		sources:       map[string]int{},
		reachable:     map[string]bool{},
		orphaned:      map[string]int{},
		released:      map[string]bool{},
		gone:          map[string]int{},
		lookedAt:      map[string]float64{},
		abandoned:     map[string]bool{},
		firstSeen:     map[int64]float64{},
		backoffs:      map[int64]Backoff{},
		times:         map[string][]float64{},
		version:       o.Version,
		links:         map[int64]string{},
		refs:          map[int64]string{},
		wake:          make(chan struct{}, 1),
		linkTried:     map[int64]float64{},
		tasks:         map[string]Task{},
		runningSince:  map[string]float64{},
		marks:         map[int64]Mark{},
		waitingNow:    map[int64]Job{},
		stopped:       map[string]*Stopped{},
		pruneChecked:  map[int64]float64{},
		pruneRunCache: map[int64]Run{},
		pruneShadow:   map[int64]bool{},
		prunedReasons: map[string]int{},
	}
	if b.log == nil {
		b.log = slog.Default()
	}
	if b.now == nil {
		b.now = time.Now
	}
	b.started = b.clock()
	for _, e := range Events {
		b.counts[e] = 0
	}
	if cfg.Prune.Enabled() {
		for _, r := range PruneReasons {
			b.prunedReasons[r] = 0
		}
	}
	held, err := b.loadHeld()
	if err != nil {
		return nil, err
	}
	b.assigned = held
	if err := b.loadBackoffs(); err != nil {
		return nil, fmt.Errorf("the kept back-offs: %w", err)
	}
	if err := b.loadRequests(); err != nil {
		return nil, fmt.Errorf("the kept requests: %w", err)
	}
	return b, nil
}

// Shadow tells whether the broker only computes and logs its decisions.
func (b *Broker) Shadow() bool {
	return b.shadow
}

func (b *Broker) clock() float64 {
	return float64(b.now().UnixNano()) / 1e9
}

// loadHeld reads the kept assignments; one that cannot be read is forgotten.
func (b *Broker) loadHeld() (map[string]Assignment, error) {
	raw, err := b.history.Held()
	if err != nil {
		return nil, fmt.Errorf("the kept assignments: %w", err)
	}
	found := map[string]Assignment{}
	for id, data := range raw {
		var a Assignment
		if err := json.Unmarshal(data, &a); err != nil || a.ID != id {
			b.log.Warn("a kept assignment cannot be read; forgotten", "assignment", id)
			b.drop(id)
			continue
		}
		found[id] = a
	}
	return found, nil
}

func (b *Broker) drop(id string) {
	if b.shadow {
		return
	}
	if err := b.history.Drop(id); err != nil {
		b.log.Error("the history did not drop an assignment", "assignment", id, "error", err)
	}
}

// Tick learns from the finished slots, drops unused runners and starts runners for the
// waiting jobs.
func (b *Broker) Tick(ctx context.Context) error {
	now := b.clock()
	if b.shadow {
		// The live instance's assignments, as it keeps them now.
		held, err := b.loadHeld()
		if err != nil {
			return err
		}
		b.assigned = held
	}
	var seen []provider.Slot
	for _, h := range b.cfg.Hosts {
		slots, err := b.slots.Status(ctx, h)
		if err != nil {
			if was, ok := b.reachable[h.Name]; !ok || was {
				b.log.Warn("no status", "host", h.Name, "error", err)
			}
			b.reachable[h.Name] = false
			continue
		}
		b.reachable[h.Name] = true
		seen = append(seen, slots...)
	}
	for _, s := range seen {
		b.settle(ctx, s, now)
	}
	b.watchRunning(seen, now)
	b.forgetLost(ctx, seen, now)
	jobs, err := b.forge.WaitingJobs(ctx)
	if err != nil {
		return fmt.Errorf("the waiting jobs: %w", err)
	}
	jobs = b.pruneObsolete(ctx, jobs, now)
	unservable := 0
	sources := map[string]int{}
	estimates := map[int64]jobEstimate{}
	for _, j := range jobs {
		if _, ok := Offered(j, b.cfg); !ok {
			unservable++
		}
		peak, source, found := b.estimate(j, now)
		sources[source]++
		if !found {
			peak = 0
		}
		estimates[j.ID] = jobEstimate{peak, source}
	}
	b.estimates = estimates
	if now-b.prunedAt > pruneEvery {
		forgotten, err := b.history.Prune(now - b.cfg.Estimate.RetentionDays*day)
		if err != nil {
			b.log.Error("the history was not pruned", "error", err)
		} else if forgotten > 0 {
			b.log.Info("forgot old runs", "runs", forgotten, "older_than_days", b.cfg.Estimate.RetentionDays)
		}
		b.prunedAt = now
	}
	firstSeen := map[int64]float64{}
	for _, j := range jobs {
		if t, ok := b.firstSeen[j.ID]; ok {
			firstSeen[j.ID] = t
		} else {
			firstSeen[j.ID] = now
		}
	}
	b.firstSeen = firstSeen
	marks := b.takeMarks(jobs, now)
	b.watchStopped(ctx, seen, now)
	b.linkJobs(ctx, jobs, now)
	b.updateBackoffs(jobs, now)
	b.releaseOrphans(ctx, seen, jobs, now)
	b.abandonGone(ctx, seen, now)
	// The hosts that did not answer get no runner: their slots are unknown.
	var answered []provider.Slot
	for _, s := range seen {
		if b.reachable[s.Host] {
			answered = append(answered, s)
		}
	}
	// A job tried again after a back-off waits from its end, for the order and the
	// starvation: it arrives anew, as a job run again does.
	waited := func(j Job) float64 {
		t, ok := b.firstSeen[j.ID]
		if !ok {
			return 0
		}
		if e, ok := b.backoffs[j.ID]; ok && e.Until > t {
			t = e.Until
		}
		return max(now-t, 0)
	}
	// A backed-off job is not scheduled: it gets no runner, no runner on its way claims it,
	// no new runner reserves for it, and it holds no host. It stays a candidate of the
	// runners that cover it, so that the job they run is found if Forgejo hands it out.
	// A job to run now is never held back.
	var active, held []Job
	for _, j := range jobs {
		if m, ok := marks[j.ID]; ok {
			j.Urgent, j.MakeRoom = true, m.MakeRoom
			active = append(active, j)
			continue
		}
		if b.backedOff(j.ID, now) {
			held = append(held, j)
		} else {
			active = append(active, j)
		}
	}
	reserve := func(j Job) (int, bool) {
		peak, source, found := b.estimate(j, now)
		return Predict(peak, found, source, b.cfg.Estimate)
	}
	var cores CoresFunc
	if b.cfg.CPU.Overcommit > 0 {
		cores = func(j Job) float64 { return b.cores(j, now) }
	}
	placements, decisions := Explain(active, answered, b.assignments(), reserve, b.cfg, waited, cores)
	for _, j := range held {
		until := 0.0
		if e, ok := b.backoffs[j.ID]; ok {
			until = e.Until
		}
		decisions = append(decisions, Decision{Job: j, Waited: waited(j), Outcome: BackedOff,
			Reason: fmt.Sprintf("its runners went unused; held back for %.0f s more", max(until-now, 0))})
	}
	b.decisions = decisions
	for _, d := range decisions {
		b.makeRoom(ctx, d, answered, now)
	}
	for _, p := range placements {
		for _, j := range held {
			if Covers(Offer{Scope: p.Scope, Labels: p.Labels}, j) {
				p.Candidates = append(p.Candidates, j)
			}
		}
		b.start(ctx, p, now)
	}
	b.seen = answered
	b.publish(now, len(jobs), unservable, sources)
	return nil
}

// assignments returns the active assignments in a stable order (oldest first).
func (b *Broker) assignments() []Assignment {
	list := slices.Collect(maps.Values(b.assigned))
	slices.SortFunc(list, func(x, y Assignment) int {
		if x.Since != y.Since {
			if x.Since < y.Since {
				return -1
			}
			return 1
		}
		return strings.Compare(x.ID, y.ID)
	})
	return list
}

func (b *Broker) estimate(j Job, now float64) (int, string, bool) {
	e := b.cfg.Estimate
	peak, source, found, err := b.history.Estimate(j.Repo, j.Name, j.Family(), now-e.SpikeDays*day, e.HistoryRuns)
	if err != nil {
		b.log.Error("no estimate", "repo", j.Repo, "job", j.Name, "error", err)
		return 0, "none", false
	}
	return peak, source, found
}

// cores returns the cores predicted for a job: the most of its last runs, as for memory,
// without a margin (an average already lies below the job's busiest moments' needs, and the
// overcommit factor is the margin), else unknown_cores.
func (b *Broker) cores(j Job, now float64) float64 {
	e := b.cfg.Estimate
	c, _, found, err := b.history.EstimateCores(j.Repo, j.Name, j.Family(), now-e.SpikeDays*day, e.HistoryRuns)
	if err != nil || !found {
		return b.cfg.CPU.UnknownCores
	}
	return c
}

// settle learns from a slot's finished assignment, or deletes its unused runner.
func (b *Broker) settle(ctx context.Context, s provider.Slot, now float64) {
	if s.Finished == "" {
		return
	}
	a, ok := b.assigned[s.Finished]
	if !ok {
		return
	}
	delete(b.assigned, a.ID)
	b.drop(a.ID)
	where := []any{"host", s.Host, "container", s.Container, "assignment", a.ID}
	at := Event{Host: s.Host, Container: s.Container}
	if s.Unused {
		e := at
		e.Message = "its runner took none of its jobs and was deleted"
		e.Job, e.Detail = b.candidates(a)
		b.note("unused", now, e)
		b.noteUnused(a, now)
		b.delete(ctx, a)
		return
	}
	if s.Task == 0 {
		// It ran a job, but its journal had no task line: the runner's log may have changed.
		e := at
		e.Message = "its runner ran a job, but its journal names no task"
		e.Job, e.Detail = b.candidates(a)
		b.note("unlearned", now, e)
		b.log.Warn("ran a job, no task line in its journal; not learned", where...)
		b.delete(ctx, a)
		return
	}
	delete(b.orphaned, a.ID)
	delete(b.released, a.ID)
	job, end, found, err := b.forge.TaskJob(ctx, s.Task, a.Candidates)
	if err != nil {
		// Its run was deleted meanwhile: nothing to learn, the look goes on.
		b.log.Warn("task not looked up; not learned", append(where, "task", s.Task, "error", err)...)
		e := at
		e.Message = fmt.Sprintf("task %d could not be looked up (its run deleted?)", s.Task)
		e.Job, _ = b.candidates(a)
		e.Detail = err.Error()
		b.note("unlearned", now, e)
		return
	}
	if !found {
		b.log.Warn("the task is none of its jobs; not learned", append(where, "task", s.Task)...)
		e := at
		e.Message = fmt.Sprintf("task %d is none of the jobs its runner was registered for", s.Task)
		e.Job, e.Detail = b.candidates(a)
		b.note("unlearned", now, e)
		return
	}
	where = append(where, "repo", job.Repo, "job", job.Name)
	b.ranJob(job)
	if !slices.Contains(learnedEnds, end) {
		if end == "" {
			end = "unknown"
		}
		b.log.Info("not learned", append(where, "ended", end)...)
		return
	}
	reserved := a.ReserveMiB
	if a.Exclusive {
		reserved = 0
	}
	if b.shadow {
		b.log.Info("would learn", append(where, "peak_mib", s.PeakMiB)...)
		return
	}
	err = b.history.Record(history.Run{
		Repo: job.Repo, Name: job.Name, Family: job.Family(), At: now,
		PeakMiB: s.PeakMiB, ReservedMiB: reserved, Seconds: s.Seconds, Host: s.Host,
		CPUCores: s.CPUCores, CPUPressure: s.CPUPressure, URL: b.links[job.ID], Ended: end,
		Ref: b.refs[job.RunID],
	})
	if err != nil {
		b.log.Error("not recorded", append(where, "error", err)...)
		return
	}
	e := at
	e.Job = b.jobRef(job)
	e.Message = fmt.Sprintf("%s: a peak of %d MiB in %.0f s", end, s.PeakMiB, s.Seconds)
	e.Detail = reserve(reserved, reserved == 0)
	b.note("learned", now, e)
	if reserved > 0 && s.PeakMiB > reserved {
		// Learned for the next run already; counted, as many mean the margins are too small.
		e.Message = fmt.Sprintf("a peak of %d MiB, %d MiB more than reserved", s.PeakMiB, s.PeakMiB-reserved)
		b.note("underestimated", now, e)
		b.log.Warn("needed more than reserved", append(where, "peak_mib", s.PeakMiB, "reserved_mib", reserved)...)
	}
	b.log.Info("learned", append(where, "peak_mib", s.PeakMiB, "seconds", s.Seconds,
		"cpu_cores", s.CPUCores, "cpu_pressure", s.CPUPressure,
		"reserved_mib", a.ReserveMiB, "exclusive", a.Exclusive)...)
}

// releaseOrphans releases the runners still idle whose jobs no longer wait (deleted,
// cancelled, taken by another runner) or are backed off: the slot is free again in a minute
// instead of after unused_minutes. The slot's cycle decides: a runner that took a job
// meanwhile goes on.
func (b *Broker) releaseOrphans(ctx context.Context, seen []provider.Slot, jobs []Job, now float64) {
	waiting := map[int64]bool{}
	for _, j := range jobs {
		waiting[j.ID] = !b.backedOff(j.ID, now)
	}
	idle := map[[2]string]bool{}
	for _, s := range seen {
		if s.State == provider.Assigned {
			idle[[2]string{s.Host, s.Container}] = true
		}
	}
	for _, a := range b.assignments() {
		stillWaits := slices.ContainsFunc(a.Candidates, func(j Job) bool { return waiting[j.ID] })
		if !idle[[2]string{a.Host, a.Container}] || now-a.Since < releaseAfter || stillWaits {
			delete(b.orphaned, a.ID)
			continue
		}
		b.orphaned[a.ID]++
		if b.orphaned[a.ID] < releaseLooks || b.released[a.ID] {
			continue
		}
		h, ok := b.cfg.Host(a.Host)
		if !ok {
			continue
		}
		where := []any{"host", a.Host, "container", a.Container, "assignment", a.ID}
		if b.shadow {
			b.log.Info("would release, its jobs wait no more", where...)
			b.released[a.ID] = true
			continue
		}
		if err := b.slots.Release(ctx, h, a.Container, a.ID); err != nil {
			b.log.Warn("not released", append(where, "error", err)...)
			continue
		}
		b.released[a.ID] = true
		e := Event{Host: a.Host, Container: a.Container, Message: "its runner was released, none of its jobs waits"}
		e.Job, e.Detail = b.candidates(a)
		b.note("released", now, e)
		b.log.Info("released, its jobs wait no more", where...)
	}
}

// abandonGone gives up the jobs that are gone from Forgejo while a runner still runs them:
// the run deleted (its tasks are gone), cancelled, or the job ended there and its runner did
// not exit. No one waits for what such a runner makes, and its reservation holds the host:
// the slot stops it (gracefully, with its job) and resets. Only with a Forge that tells a
// task's status and slots that can abandon; a look that fails says nothing.
func (b *Broker) abandonGone(ctx context.Context, seen []provider.Slot, now float64) {
	checker, ok := b.forge.(TaskChecker)
	if !ok {
		return
	}
	abandoner, canAbandon := b.slots.(provider.Abandoner)
	running := map[string]bool{}
	for _, s := range seen {
		id := s.Assignment
		if s.State != provider.Running || id == "" || s.RunningTask == 0 || s.RunningRepo == "" {
			continue
		}
		running[id] = true
		if b.abandoned[id] || now-b.lookedAt[id] < goneEvery {
			continue
		}
		b.lookedAt[id] = now
		task, found, err := checker.TaskStatus(ctx, s.RunningRepo, s.RunningTask)
		status := task.Status
		where := []any{"host", s.Host, "container", s.Container, "assignment", id, "repo", s.RunningRepo,
			"task", s.RunningTask}
		if err != nil {
			b.log.Warn("its task could not be looked up", append(where, "error", err)...)
			continue
		}
		if found {
			b.tasks[id] = task
		}
		why, looks := "", goneLooks
		switch {
		case !found:
			why = "its run was deleted"
		case status == "cancelled":
			why = "its run was cancelled"
		case slices.Contains([]string{"success", "failure", "skipped"}, status):
			why, looks = "it ended in Forgejo ("+status+") and its runner still runs", endedLooks
		}
		if why == "" {
			delete(b.gone, id)
			continue
		}
		b.gone[id]++
		if b.gone[id] < looks {
			continue
		}
		h, ok := b.cfg.Host(s.Host)
		if !ok {
			continue
		}
		where = append(where, "why", why)
		if b.shadow {
			b.log.Info("would abandon its job, gone from Forgejo", where...)
			b.abandoned[id] = true
			continue
		}
		if !canAbandon {
			b.log.Warn("its job is gone from Forgejo, but the slots cannot abandon it", where...)
			b.abandoned[id] = true
			continue
		}
		if err := abandoner.Abandon(ctx, h, s.Container, id); err != nil {
			b.log.Warn("not abandoned", append(where, "error", err)...)
			continue
		}
		b.abandoned[id] = true
		e := Event{Host: s.Host, Container: s.Container, Message: "its job was abandoned: " + why,
			Detail: fmt.Sprintf("task %d", s.RunningTask)}
		e.Job = &JobRef{Repo: s.RunningRepo, Name: task.Name, URL: task.URL, Ref: task.Ref}
		if e.Job.Name == "" {
			e.Job.Name = fmt.Sprintf("task %d", s.RunningTask)
		}
		b.note("abandoned", now, e)
		b.log.Warn("abandoned its job, gone from Forgejo", where...)
	}
	// What no slot runs any more is forgotten.
	for id := range b.lookedAt {
		if !running[id] {
			delete(b.lookedAt, id)
			delete(b.gone, id)
			delete(b.abandoned, id)
		}
	}
}

// forgetLost forgets the assignments whose slot was reset without reporting them (its cycle
// restarted), and deletes their runners, as no slot holds them any more. Not before
// LostAfter: a slot reports an assignment from when it is written (pending), but a look may
// come between. A host taken out of the configuration never reports its slots: its
// assignments are lost at once.
func (b *Broker) forgetLost(ctx context.Context, seen []provider.Slot, now float64) {
	holding := map[string]bool{}
	for _, s := range seen {
		if s.Assignment != "" {
			holding[s.Assignment] = true
		}
		if s.Finished != "" {
			holding[s.Finished] = true
		}
	}
	for _, a := range b.assignments() {
		_, configured := b.cfg.Host(a.Host)
		if configured && (!b.reachable[a.Host] || now-a.Since < LostAfter) {
			continue
		}
		if !configured || !holding[a.ID] {
			delete(b.assigned, a.ID)
			b.drop(a.ID)
			if b.shadow {
				// The live instance's assignment: that instance finds it lost and deletes its
				// runner, the shadow does neither and only notes it.
				b.log.Debug("the live instance's runner looks lost", "host", a.Host, "container", a.Container,
					"assignment", a.ID)
				continue
			}
			b.log.Warn("lost its runner", "host", a.Host, "container", a.Container, "assignment", a.ID)
			b.delete(ctx, a)
		}
	}
}

// start registers a runner for the placement and hands it to the slot.
func (b *Broker) start(ctx context.Context, p Placement, now float64) {
	id := fmt.Sprintf("%s-%s-%d-%d", p.Host, p.Container, int64(now), p.Job.ID)
	where := []any{"host", p.Host, "container", p.Container, "repo", p.Job.Repo, "job", p.Job.Name,
		"scope", p.Scope, "labels", strings.Join(p.Labels, ","), "reserve_mib", p.ReserveMiB, "exclusive", p.Exclusive}
	at := Event{Host: p.Host, Container: p.Container, Job: b.jobRef(p.Job),
		Detail: fmt.Sprintf("%s, %s (%s)", reserve(p.ReserveMiB, p.Exclusive), p.Scope, strings.Join(p.Labels, ", "))}
	failed := func(msg string, err error) {
		e := at
		e.Message, e.Detail = msg, err.Error()
		b.note("failed", now, e)
	}
	if b.shadow {
		e := at
		e.Message = "would assign a runner"
		b.note("would_assign", now, e)
		b.log.Info("would assign a runner", where...)
		return
	}
	h, ok := b.cfg.Host(p.Host)
	if !ok {
		return
	}
	runner, err := b.forge.Register(ctx, p.Scope, b.cfg.RunnerPrefix+id)
	if err != nil {
		failed("no runner registered", err)
		b.log.Error("no runner registered", append(where, "error", err)...)
		return
	}
	a := Assignment{
		ID: id, Host: p.Host, Container: p.Container, Scope: p.Scope, RunnerID: runner.ID,
		Labels: p.Labels, Candidates: p.Candidates, ReserveMiB: p.ReserveMiB, Exclusive: p.Exclusive,
		ReserveCores: p.ReserveCores, Since: now,
	}
	// Kept before the slot has it: a broker that stops in between does not take it for a
	// leftover.
	data, err := json.Marshal(a)
	if err == nil {
		err = b.history.Hold(a.ID, data)
	}
	if err != nil {
		failed("the assignment was not kept", err)
		b.log.Error("the assignment was not kept", append(where, "error", err)...)
		b.delete(ctx, a)
		return
	}
	handoff := provider.Handoff{
		Assignment: id, UUID: runner.UUID, Token: runner.Token, Labels: p.Labels,
		Class: Class(p.Scope), UnusedMinutes: b.cfg.UnusedMinutes,
	}
	err = b.slots.Assign(ctx, h, p.Container, handoff)
	// The token is no longer needed: the slot has it, or the runner goes.
	runner.Token, handoff.Token = "", ""
	if err != nil {
		failed("the slot did not take the runner", err)
		b.log.Error("not assigned", append(where, "error", err)...)
		b.drop(a.ID)
		b.delete(ctx, a)
		return
	}
	b.assigned[id] = a
	e := at
	e.Message = "a runner was registered and started"
	b.note("assigned", now, e)
	b.log.Info("assigned a runner", append(where, "assignment", id)...)
}

func (b *Broker) delete(ctx context.Context, a Assignment) {
	if b.shadow {
		return
	}
	if err := b.forge.Delete(ctx, a.Scope, a.RunnerID); err != nil {
		b.log.Warn("runner not deleted", "runner", a.RunnerID, "scope", a.Scope, "error", err)
	}
}

// Sweep deletes the broker's runners that none of its assignments holds (left when the
// broker stopped between registering a runner and keeping its assignment).
func (b *Broker) Sweep(ctx context.Context) error {
	if b.shadow {
		return nil
	}
	runners, err := b.forge.Runners(ctx)
	if err != nil {
		return err
	}
	held := map[string]bool{}
	for _, a := range b.assigned {
		held[fmt.Sprintf("%s/%d", a.Scope, a.RunnerID)] = true
	}
	var failed []error
	for _, r := range runners {
		if !strings.HasPrefix(r.Name, b.cfg.RunnerPrefix) || held[fmt.Sprintf("%s/%d", r.Scope, r.ID)] {
			continue
		}
		if err := b.forge.Delete(ctx, r.Scope, r.ID); err != nil {
			failed = append(failed, fmt.Errorf("runner %s (%s): %w", r.Name, r.Scope, err))
			continue
		}
		b.log.Info("deleted a leftover runner", "runner", r.Name, "scope", r.Scope)
	}
	return errors.Join(failed...)
}

// Counts returns a copy of the event counters.
func (b *Broker) Counts() map[string]int {
	return maps.Clone(b.counts)
}

// Assignments returns the active assignments.
func (b *Broker) Assignments() []Assignment {
	return b.assignments()
}
