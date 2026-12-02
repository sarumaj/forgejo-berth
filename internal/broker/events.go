// SPDX-License-Identifier: GPL-3.0-or-later

package broker

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

const (
	// maxEvents are the events the state keeps, the newest.
	maxEvents = 200
	// hour is an hour in seconds; the events of the last hour and day are counted apart.
	hour = 3600.0
)

// Event is one thing the broker did or found, as the state shows it: when, its kind (an
// event counter's name), what happened, where and to which job. It holds no token.
type Event struct {
	At        int64   `json:"at"`
	Kind      string  `json:"kind"`
	Message   string  `json:"message"`
	Host      string  `json:"host,omitempty"`
	Container string  `json:"container,omitempty"`
	Job       *JobRef `json:"job,omitempty"`
	// Detail is the rest: the error, the figures, the other jobs.
	Detail string `json:"detail,omitempty"`
}

// note counts an event of the kind and keeps it, with its time, among the last ones.
func (b *Broker) note(kind string, now float64, e Event) {
	b.counts[kind]++
	e.At, e.Kind = int64(now), kind
	b.events = append(b.events, e)
	if over := len(b.events) - maxEvents; over > 0 {
		b.events = slices.Delete(b.events, 0, over)
	}
	b.times[kind] = append(b.times[kind], now)
}

// recentCounts counts the events of each kind of the last hour and day, and forgets the
// times older than a day.
func (b *Broker) recentCounts(now float64) (lastHour, lastDay map[string]int) {
	lastHour, lastDay = map[string]int{}, map[string]int{}
	for _, kind := range slices.Sorted(maps.Keys(b.times)) {
		times := slices.DeleteFunc(b.times[kind], func(t float64) bool { return now-t > day })
		b.times[kind] = times
		lastDay[kind] = len(times)
		for _, t := range times {
			if now-t <= hour {
				lastHour[kind]++
			}
		}
	}
	return lastHour, lastDay
}

// jobRef names a job for an event, with its page where it is known.
func (b *Broker) jobRef(j Job) *JobRef {
	r := b.ref(j)
	return &r
}

// candidates says an assignment's jobs for an event: the first one, and the others in its
// detail.
func (b *Broker) candidates(a Assignment) (*JobRef, string) {
	if len(a.Candidates) == 0 {
		return nil, ""
	}
	var others []string
	for _, j := range a.Candidates[1:min(len(a.Candidates), maxCandidates)] {
		others = append(others, j.Repo+" · "+j.Name)
	}
	if n := len(a.Candidates) - maxCandidates; n > 0 {
		others = append(others, fmt.Sprintf("%d more", n))
	}
	detail := ""
	if len(others) > 0 {
		detail = "or " + strings.Join(others, ", ")
	}
	return b.jobRef(a.Candidates[0]), detail
}

// reserve says what an assignment or placement reserves.
func reserve(mib int, exclusive bool) string {
	if exclusive {
		return "reserves the host"
	}
	return fmt.Sprintf("reserves %d MiB", mib)
}
