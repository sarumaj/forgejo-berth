// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// Running a job now: someone marks a waiting job (the status page's Run now, or the command
// run-now). The scheduler takes it ahead of the others, holds a host for it at once when none
// fits, and gives it a runner of its repository alone (Explain). With make room, the youngest
// running jobs on the host it holds are stopped (the slot paused with stop), their slots
// resumed once reset, and their jobs run again in Forgejo, from their start.

// ErrNotWaiting is a request about a job that does not wait for a runner (any more).
var ErrNotWaiting = errors.New("the job does not wait for a runner")

// ErrShadow is a request to a broker in shadow mode, which only computes what it would do.
var ErrShadow = errors.New("the broker is in shadow mode")

const (
	// markKey and stopKey prefix the requests kept in the history.
	markKey = "mark:"
	stopKey = "stop:"
	// resumeAfter is how long a slot paused to make room may stay so before it is resumed
	// regardless (a job that does not stop, a pause lost): seconds.
	resumeAfter = 3600.0
	// rerunFor is how long a stopped job's rerun is tried (Forgejo refuses while its run is
	// not done): seconds.
	rerunFor = 6 * 3600.0
)

// Mark is a job someone asked to run now.
type Mark struct {
	Job      Job     `json:"job"`
	MakeRoom bool    `json:"make_room"`
	By       string  `json:"by"`
	Since    float64 `json:"since"`
	// Noted is set once the broker noted it as an event.
	Noted bool `json:"noted"`
}

// Stopped is a runner whose job was stopped to make room for an urgent job: its slot is
// resumed once reset, its job run again.
type Stopped struct {
	Assignment string  `json:"assignment"`
	Host       string  `json:"host"`
	Container  string  `json:"container"`
	For        Job     `json:"for"`
	Since      float64 `json:"since"`
	// Task and TaskRepo are what the runner ran (its slot's), Candidates the jobs it could
	// take: the job is found among them.
	Task       int64  `json:"task"`
	TaskRepo   string `json:"task_repo"`
	Candidates []Job  `json:"candidates"`
	// Job is the job found, Resumed whether the slot was resumed, Rerun whether the job runs
	// again, GaveUp whether that was given up.
	Job     Job  `json:"job"`
	Resumed bool `json:"resumed"`
	Rerun   bool `json:"rerun"`
	GaveUp  bool `json:"gave_up"`
}

// Rerunner is a Forge that runs a job again.
type Rerunner interface {
	Rerun(ctx context.Context, repo string, job int64) error
}

// RunNow marks a waiting job to run now (with makeRoom: stopping running jobs if no host fits
// it); by is who asked, for the events. Asking again as before changes nothing (a request
// sent twice); asking for make room then changes the mark. A change wakes the loop.
func (b *Broker) RunNow(id int64, makeRoom bool, by string) error {
	if b.shadow {
		return ErrShadow
	}
	b.ctl.Lock()
	defer b.ctl.Unlock()
	job, ok := b.waitingNow[id]
	if !ok {
		return ErrNotWaiting
	}
	if m, ok := b.marks[id]; ok && m.MakeRoom == makeRoom {
		return nil
	}
	m := Mark{Job: job, MakeRoom: makeRoom, By: by, Since: b.clock()}
	b.marks[id] = m
	b.keepRequest(markKey+strconv.FormatInt(id, 10), m)
	b.wakeUp()
	return nil
}

// CancelRunNow takes a job's mark back; a runner it got, or jobs stopped for it, stay so.
// Taking back a waiting job that has no mark (a request sent twice) changes nothing.
func (b *Broker) CancelRunNow(id int64, by string) error {
	if b.shadow {
		return ErrShadow
	}
	b.ctl.Lock()
	defer b.ctl.Unlock()
	m, ok := b.marks[id]
	if !ok {
		if _, waiting := b.waitingNow[id]; waiting {
			return nil
		}
		return ErrNotWaiting
	}
	delete(b.marks, id)
	b.forgetRequest(markKey + strconv.FormatInt(id, 10))
	b.cancelled = append(b.cancelled, cancelled{m, by})
	b.wakeUp()
	return nil
}

// Wake is where the loop learns of a request that wants a look before the interval is over:
// a job marked to run now, or taken back. It holds one wake at most.
func (b *Broker) Wake() <-chan struct{} { return b.wake }

func (b *Broker) wakeUp() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// cancelled is a mark taken back, until the next look notes it.
type cancelled struct {
	mark Mark
	by   string
}

func (b *Broker) keepRequest(key string, v any) {
	data, err := json.Marshal(v)
	if err == nil {
		err = b.history.KeepRequest(key, data)
	}
	if err != nil {
		b.log.Error("a request was not kept", "request", key, "error", err)
	}
}

func (b *Broker) forgetRequest(key string) {
	if err := b.history.ForgetRequest(key); err != nil {
		b.log.Error("a request was not forgotten", "request", key, "error", err)
	}
}

// loadRequests reads the marks and the stopped runners kept; one that cannot be read is
// forgotten. A shadow broker has none.
func (b *Broker) loadRequests() error {
	if b.shadow {
		return nil
	}
	raw, err := b.history.Requests()
	if err != nil {
		return err
	}
	for key, data := range raw {
		var ok bool
		switch {
		case strings.HasPrefix(key, markKey):
			var m Mark
			if ok = json.Unmarshal(data, &m) == nil && m.Job.ID != 0; ok {
				b.marks[m.Job.ID] = m
			}
		case strings.HasPrefix(key, stopKey):
			var s Stopped
			if ok = json.Unmarshal(data, &s) == nil && s.Assignment != ""; ok {
				b.stopped[s.Assignment] = &s
			}
		}
		if !ok {
			b.log.Warn("a kept request cannot be read; forgotten", "request", key)
			b.forgetRequest(key)
		}
	}
	return nil
}

// takeMarks is the look's part of the marks: the waiting jobs become what RunNow accepts, a
// mark whose job waits no more is done (its runner took it, or it went), the new and taken
// back ones are noted. It returns the marks of the waiting jobs.
func (b *Broker) takeMarks(jobs []Job, now float64) map[int64]Mark {
	b.ctl.Lock()
	defer b.ctl.Unlock()
	b.waitingNow = make(map[int64]Job, len(jobs))
	for _, j := range jobs {
		b.waitingNow[j.ID] = j
	}
	for _, c := range b.cancelled {
		b.note("run_now", now, Event{Job: b.jobRef(c.mark.Job), Message: "no longer to run now",
			Detail: "taken back by " + who(c.by)})
		b.log.Info("run now taken back", "repo", c.mark.Job.Repo, "job", c.mark.Job.Name, "by", who(c.by))
	}
	b.cancelled = nil
	for _, id := range slices.Sorted(maps.Keys(b.marks)) {
		m := b.marks[id]
		if _, ok := b.waitingNow[id]; !ok {
			delete(b.marks, id)
			b.forgetRequest(markKey + strconv.FormatInt(id, 10))
			b.note("run_now", now, Event{Job: b.jobRef(m.Job), Message: "the job to run now waits no more",
				Detail: fmt.Sprintf("asked by %s %.0f s before", who(m.By), now-m.Since)})
			continue
		}
		if !m.Noted {
			m.Noted = true
			b.marks[id] = m
			b.keepRequest(markKey+strconv.FormatInt(id, 10), m)
			how := "ahead of the others"
			if m.MakeRoom {
				how += ", stopping running jobs if no host fits it"
			}
			b.note("run_now", now, Event{Job: b.jobRef(m.Job), Message: "asked to run now", Detail: how + "; by " + who(m.By)})
			b.log.Info("run now", "repo", m.Job.Repo, "job", m.Job.Name, "make_room", m.MakeRoom, "by", who(m.By))
		}
	}
	return maps.Clone(b.marks)
}

func who(by string) string {
	if by == "" {
		return "someone"
	}
	return by
}

// makeRoom stops the runners a decision names, once each: their slots are paused with stop.
func (b *Broker) makeRoom(ctx context.Context, d Decision, seen []provider.Slot, now float64) {
	pauser, ok := b.slots.(provider.Pauser)
	if !ok || len(d.Stop) == 0 {
		return
	}
	for _, id := range d.Stop {
		if _, ok := b.stopped[id]; ok {
			continue
		}
		a, ok := b.assigned[id]
		if !ok {
			continue
		}
		h, ok := b.cfg.Host(a.Host)
		if !ok {
			continue
		}
		var task int64
		var repo string
		for _, s := range seen {
			if s.Host == a.Host && s.Container == a.Container {
				task, repo = s.RunningTask, s.RunningRepo
			}
		}
		at := Event{Host: a.Host, Container: a.Container, Job: b.jobRef(d.Job)}
		if _, err := pauser.Pause(ctx, h, a.Container, true); err != nil {
			e := at
			e.Message, e.Detail = "a running job was not stopped to make room", err.Error()
			b.note("failed", now, e)
			b.log.Error("not stopped to make room", "host", a.Host, "container", a.Container, "error", err)
			continue
		}
		s := &Stopped{Assignment: id, Host: a.Host, Container: a.Container, For: d.Job, Since: now,
			Task: task, TaskRepo: repo, Candidates: a.Candidates}
		b.stopped[id] = s
		b.keepRequest(stopKey+id, s)
		e := at
		e.Message = "a running job was stopped to make room; it runs again from its start"
		e.Detail = fmt.Sprintf("task %d of %s", task, repo)
		b.note("made_room", now, e)
		b.log.Info("stopped to make room", "host", a.Host, "container", a.Container, "task", task,
			"repo", repo, "for_repo", d.Job.Repo, "for_job", d.Job.Name)
	}
}

// watchStopped follows the runners stopped to make room: a slot held paused after its reset
// is resumed (after resumeAfter regardless), the job it ran is found and run again (tried
// until rerunFor), and the request is forgotten once both are done.
func (b *Broker) watchStopped(ctx context.Context, seen []provider.Slot, now float64) {
	pauser, _ := b.slots.(provider.Pauser)
	rerunner, _ := b.forge.(Rerunner)
	for _, id := range slices.Sorted(maps.Keys(b.stopped)) {
		s := b.stopped[id]
		changed := false
		if !s.Resumed && pauser != nil {
			paused := false
			for _, sl := range seen {
				if sl.Host == s.Host && sl.Container == s.Container && sl.State == provider.Paused {
					paused = true
				}
			}
			if h, ok := b.cfg.Host(s.Host); ok && (paused || now-s.Since > resumeAfter) {
				if _, err := pauser.Resume(ctx, h, s.Container); err != nil {
					b.log.Warn("a slot paused to make room was not resumed", "host", s.Host, "container", s.Container, "error", err)
				} else {
					s.Resumed, changed = true, true
					b.log.Info("resumed after making room", "host", s.Host, "container", s.Container)
				}
			}
		}
		if !s.Rerun && !s.GaveUp {
			if rerunner == nil || s.Task == 0 || now-s.Since > rerunFor {
				s.GaveUp, changed = true, true
				b.note("failed", now, Event{Host: s.Host, Container: s.Container,
					Message: "a job stopped to make room was not run again; run it again in Forgejo",
					Detail:  fmt.Sprintf("task %d of %s", s.Task, s.TaskRepo)})
			} else if s.Job.ID == 0 {
				if job, end, found, err := b.forge.TaskJob(ctx, s.Task, s.Candidates); err == nil && found && end != "running" && end != "waiting" && end != "" {
					s.Job, changed = job, true
				}
			}
			if s.Job.ID != 0 && !s.GaveUp {
				if err := rerunner.Rerun(ctx, s.Job.Repo, s.Job.ID); err == nil {
					s.Rerun, changed = true, true
					b.note("rerun", now, Event{Host: s.Host, Container: s.Container, Job: b.jobRef(s.Job),
						Message: "a job stopped to make room runs again", Detail: "for " + s.For.Repo + " " + s.For.Name})
					b.log.Info("ran again after making room", "repo", s.Job.Repo, "job", s.Job.Name)
				}
			}
		}
		if s.Resumed && (s.Rerun || s.GaveUp) {
			delete(b.stopped, id)
			b.forgetRequest(stopKey + id)
			continue
		}
		if changed {
			b.keepRequest(stopKey+id, s)
		}
	}
}
