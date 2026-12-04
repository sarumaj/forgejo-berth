// SPDX-License-Identifier: GPL-3.0-or-later

// Package broker decides which waiting job gets a runner on which slot, and runs the loop
// that learns from finished slots and starts the runners.
package broker

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strings"

	"git.ciepiela.org/dawid/forgejo-berth/internal/config"
	"git.ciepiela.org/dawid/forgejo-berth/internal/provider"
)

// matrix is a matrix entry's part of a job's name: "server (32)".
var matrix = regexp.MustCompile(`\s*\([^()]*\)$`)

// Job is a job waiting for a runner.
type Job struct {
	ID     int64    `json:"id"`
	RunID  int64    `json:"run_id"`
	RepoID int64    `json:"repo_id"`
	Owner  string   `json:"owner"`
	Repo   string   `json:"repo"`
	Name   string   `json:"name"`
	RunsOn []string `json:"runs_on"`
	// Urgent is a job someone asked to run now: it goes ahead of the others, holds a host at
	// once when none fits, and gets a runner of its repository alone (see RepoScope).
	Urgent bool `json:"urgent,omitempty"`
	// MakeRoom is an urgent job for which running jobs may be stopped (and run again).
	MakeRoom bool `json:"make_room,omitempty"`
}

// Family is the job's name without its matrix entry: "server (32)" and "server (36)" are
// one family.
func (j Job) Family() string {
	if f := matrix.ReplaceAllString(j.Name, ""); f != "" {
		return f
	}
	return j.Name
}

// Assignment is a runner the broker registered and handed to a slot. It holds no token.
type Assignment struct {
	ID        string   `json:"id"`
	Host      string   `json:"host"`
	Container string   `json:"container"`
	Scope     string   `json:"scope"`
	RunnerID  int64    `json:"runner_id"`
	Labels    []string `json:"labels"`
	// Candidates are the jobs the runner could take when it was registered.
	Candidates []Job `json:"candidates"`
	ReserveMiB int   `json:"reserve_mib"`
	Exclusive  bool  `json:"exclusive"`
	// ReserveCores are the cores predicted for it (0 without the CPU admission).
	ReserveCores float64 `json:"reserve_cores,omitempty"`
	// Since is when it was registered (Unix seconds).
	Since float64 `json:"since"`
}

// Placement is where the scheduler puts a job, and with which runner.
type Placement struct {
	Job        Job
	Host       string
	Container  string
	Scope      string
	Labels     []string
	Candidates []Job
	ReserveMiB int
	Exclusive  bool
	// ReserveCores are the cores predicted for it (0 without the CPU admission).
	ReserveCores float64
}

// Offer is the runner a job may get.
type Offer struct {
	Scope  string
	Labels []string
}

// GlobalScope is the scope of everyone's runners; an owner's is "user:<owner>", a
// repository's "repo:<owner>/<name>" (shared labels) or "trusted-repo:<owner>/<name>" (an
// owner's labels).
const GlobalScope = "global"

// The prefixes of a repository's scopes, by the class of their labels.
const (
	repoPrefix        = "repo:"
	trustedRepoPrefix = "trusted-repo:"
)

// RepoScope narrows an offer to the job's repository: Forgejo hands a runner of that scope
// only the repository's jobs, so an urgent job's runner is not taken by an older job of
// another repository. The class of its labels stays the offer's.
func RepoScope(o Offer, job Job) Offer {
	prefix := repoPrefix
	if strings.HasPrefix(o.Scope, "user:") {
		prefix = trustedRepoPrefix
	}
	return Offer{Scope: prefix + job.Repo, Labels: o.Labels}
}

// ScopeRepo is the repository of a repository's scope, "" for another scope.
func ScopeRepo(scope string) string {
	if r, ok := strings.CutPrefix(scope, trustedRepoPrefix); ok {
		return r
	}
	if r, ok := strings.CutPrefix(scope, repoPrefix); ok {
		return r
	}
	return ""
}

// Offered returns the scope and labels of a runner for the job, or false when no runner may
// take it. A trusted owner's job gets a runner of its owner with the labels it asks for, if
// they are among the trusted labels or a host's features; anyone else's a global one, with
// the shared labels only.
func Offered(job Job, cfg *config.Config) (Offer, bool) {
	if len(job.RunsOn) == 0 {
		return Offer{}, false
	}
	asked := unique(job.RunsOn)
	if _, ok := cfg.Trusted.Owners[job.Owner]; ok {
		allowed := cfg.Features()
		for _, l := range cfg.Trusted.Labels {
			allowed[l] = true
		}
		if subset(asked, allowed) {
			return Offer{Scope: "user:" + job.Owner, Labels: asked}, true
		}
		return Offer{}, false
	}
	allowed := map[string]bool{}
	for _, l := range cfg.Shared.Labels {
		allowed[l] = true
	}
	if subset(asked, allowed) {
		return Offer{Scope: GlobalScope, Labels: asked}, true
	}
	return Offer{}, false
}

// Covers tells whether Forgejo may hand a runner with the offer's scope and labels the job:
// the labels the job runs on are all among the runner's, and the job is within the runner's
// scope. A global runner sees every repository's jobs, an owner's runner only that owner's.
// Whether berth would start a runner for the job (Offered) does not matter: Forgejo does not
// know.
func Covers(runner Offer, job Job) bool {
	if len(job.RunsOn) == 0 {
		return false
	}
	if repo := ScopeRepo(runner.Scope); repo != "" {
		if repo != job.Repo {
			return false
		}
	} else if runner.Scope != GlobalScope && runner.Scope != "user:"+job.Owner {
		return false
	}
	return subset(job.RunsOn, set(runner.Labels))
}

// Predict returns the memory to reserve for a job (MiB) from its estimate; without one
// unknown_mib, or false (a host alone) where that is 0.
func Predict(peak int, found bool, source string, e config.Estimate) (int, bool) {
	if !found {
		if e.Unknown() == 0 {
			return 0, false
		}
		return e.Unknown(), true
	}
	margin := e.RelativeMargin
	if source == "job" {
		margin = e.Margin
	}
	return max(e.FloorMiB, int(math.RoundToEven(float64(peak)*margin))), true
}

// ReserveFunc returns a job's reservation, or false when it needs a host alone.
type ReserveFunc func(Job) (int, bool)

// WaitedFunc returns how long a job has waited (seconds).
type WaitedFunc func(Job) float64

// CoresFunc returns the cores predicted for a job; nil when the CPU admission is off.
type CoresFunc func(Job) float64

// Schedule returns the runners to start now: for each waiting job (oldest first) not yet
// served by a runner, a ready slot on a host with its features and the memory it needs free.
//
// The jobs go in the order they arrived (waited). Forgejo hands a runner the oldest waiting
// job it covers (see Covers): a global runner any owner's, an owner's runner only that
// owner's. Which runner asks first is not known (slots boot at different speeds), so the
// runners on their way claim jobs in the order they were registered, which decides only
// which jobs get no new runner; a new runner reserves the most that its job and every older
// job it covers need, claimed or not, as it gets one of them if it asks first. It does not
// reserve for the younger ones, which go to the runners after it. A job that does not fit
// lets younger ones go ahead until it has waited starve_minutes; then it holds the host fit
// for it with the most memory free, where nothing else starts until it does.
func Schedule(jobs []Job, slots []provider.Slot, assignments []Assignment, reserve ReserveFunc,
	cfg *config.Config, waited WaitedFunc, cores CoresFunc) []Placement {
	placements, _ := Explain(jobs, slots, assignments, reserve, cfg, waited, cores)
	return placements
}

// Explain is Schedule, and tells for each job why it got a runner or not: one decision per
// job, oldest first.
func Explain(jobs []Job, slots []provider.Slot, assignments []Assignment, reserve ReserveFunc,
	cfg *config.Config, waited WaitedFunc, cores CoresFunc) ([]Placement, []Decision) {
	if waited == nil {
		waited = func(Job) float64 { return 0 }
	}
	waiting := slices.Clone(jobs)
	sort.SliceStable(waiting, func(a, b int) bool {
		wa, wb := waited(waiting[a]), waited(waiting[b])
		if wa != wb {
			return wa > wb
		}
		return waiting[a].ID < waiting[b].ID
	})
	// berth's order: the urgent jobs first, each group as they arrived. waiting stays in
	// Forgejo's order, which the claims and the reservations follow: Forgejo does not know
	// which jobs are urgent.
	order := slices.Clone(waiting)
	sort.SliceStable(order, func(a, b int) bool { return order[a].Urgent && !order[b].Urgent })
	runners := map[int64]*Offer{}
	for _, j := range waiting {
		if o, ok := Offered(j, cfg); ok {
			if j.Urgent {
				o = RepoScope(o, j)
			}
			runners[j.ID] = &o
		} else {
			runners[j.ID] = nil
		}
	}
	hosts := map[string]config.Host{}
	used := map[string]int{}
	busy := map[string]int{}
	usedCores := map[string]float64{}
	for _, h := range cfg.Hosts {
		hosts[h.Name] = h
		used[h.Name] = 0
		busy[h.Name] = 0
	}
	alone := map[string]bool{}
	for _, a := range assignments {
		if _, ok := hosts[a.Host]; ok {
			used[a.Host] += a.ReserveMiB
			usedCores[a.Host] += a.ReserveCores
			busy[a.Host]++
		}
		if a.Exclusive {
			alone[a.Host] = true
		}
	}

	// The jobs a runner is on its way to: each runner still waiting for its job claims the
	// oldest unclaimed one it covers, as Forgejo will hand it that if the runners ask in the
	// order they were registered (assignments come oldest first). A global runner may thus
	// claim an owner's job before that owner's runner registered after it.
	claimed := map[int64]bool{}
	// claimedBy names the runner that claimed a job: an assignment, or a placement's slot.
	claimedBy := map[int64]string{}
	states := map[[2]string]string{}
	// slotted are the hosts with slots this look (those that answered): an urgent job holds
	// one of them, where its runner can start once it fits.
	slotted := map[string]bool{}
	for _, s := range slots {
		states[[2]string{s.Host, s.Container}] = s.State
		slotted[s.Host] = true
	}
	for _, a := range assignments {
		if states[[2]string{a.Host, a.Container}] == provider.Running {
			continue
		}
		key := Offer{Scope: a.Scope, Labels: a.Labels}
		for _, j := range waiting {
			if !claimed[j.ID] && Covers(key, j) {
				claimed[j.ID] = true
				claimedBy[j.ID] = a.ID
				break
			}
		}
	}
	common := map[string]bool{}
	for _, l := range cfg.Trusted.Labels {
		common[l] = true
	}
	for _, l := range cfg.Shared.Labels {
		common[l] = true
	}
	taken := map[[2]string]bool{}
	for _, a := range assignments {
		taken[[2]string{a.Host, a.Container}] = true
	}
	var ready []provider.Slot
	for _, s := range slots {
		_, known := hosts[s.Host]
		if s.State == provider.Ready && s.Assignment == "" && !taken[[2]string{s.Host, s.Container}] && known {
			ready = append(ready, s)
		}
	}
	sort.Slice(ready, func(a, b int) bool {
		if ready[a].Host != ready[b].Host {
			return ready[a].Host < ready[b].Host
		}
		return ready[a].Container < ready[b].Container
	})
	// What a job needs of a host beyond the common labels: its features.
	featuresOK := func(labels []string, h config.Host) bool {
		var extra []string
		for _, l := range labels {
			if !common[l] {
				extra = append(extra, l)
			}
		}
		return subset(extra, set(h.Features))
	}

	var placements []Placement
	decisions := make([]Decision, 0, len(waiting))
	// Host -> the starving job it is held for.
	held := map[string]int64{}
	starve := cfg.StarveMinutes * 60
	for _, job := range order {
		runner := runners[job.ID]
		d := Decision{Job: job, Waited: waited(job)}
		if runner == nil {
			d.Outcome, d.Reason = Unservable, "no runner may take its labels"
			decisions = append(decisions, d)
			continue
		}
		if claimed[job.ID] {
			d.Outcome, d.Reason = Claimed, "a runner on its way will take it: "+claimedBy[job.ID]
			decisions = append(decisions, d)
			continue
		}
		var candidates []Job
		for _, other := range waiting {
			if Covers(*runner, other) {
				candidates = append(candidates, other)
			}
		}
		// The jobs this runner may get: this one and the older ones, oldest first. Those that
		// other runners claimed count too: a runner on its way, or one started in this pass,
		// may ask after this one, which then gets the oldest. It claims the oldest unclaimed.
		var ahead []Job
		first := job
		for _, other := range candidates {
			ahead = append(ahead, other)
			if other.ID == job.ID {
				break
			}
		}
		for _, other := range ahead {
			if !claimed[other.ID] {
				first = other
				break
			}
		}
		exclusive := false
		need := -1
		for _, other := range ahead {
			if n, ok := reserve(other); ok {
				need = max(need, n)
			} else {
				exclusive = true
			}
		}
		if need < 0 {
			need = cfg.Estimate.FloorMiB
		}
		// The cores, as the memory: the most of the jobs this runner may get.
		needCores := 0.0
		if cores != nil {
			for _, other := range ahead {
				needCores = max(needCores, cores(other))
			}
		}
		d.ReserveMiB, d.Exclusive, d.Cores = need, exclusive, needCores
		type fit struct {
			free  int
			slot  provider.Slot
			whole bool
		}
		var fitting []fit
		for _, slot := range ready {
			h := hosts[slot.Host]
			if !featuresOK(runner.Labels, h) {
				continue
			}
			if id, ok := held[slot.Host]; ok && id != job.ID {
				continue
			}
			// A job expected to need all of a host's memory or more gets the host alone: it
			// may still fit (the estimate has its margin, and swap), and it is never shut out.
			whole := exclusive || need >= h.MemoryMiB
			if alone[slot.Host] || (whole && busy[slot.Host] > 0) {
				continue
			}
			if h.MaxJobs > 0 && busy[slot.Host] >= h.MaxJobs {
				continue
			}
			// An idle host takes any job, as with memory: a job never waits for cores it
			// cannot have.
			if cores != nil && busy[slot.Host] > 0 &&
				usedCores[slot.Host]+needCores > h.CPUCores*cfg.CPU.Overcommit {
				continue
			}
			free := h.MemoryMiB - used[slot.Host]
			if whole || need <= free {
				fitting = append(fitting, fit{free, slot, whole})
			}
		}
		if len(fitting) == 0 {
			d.Outcome, d.Hosts = Waiting, map[string]string{}
			for _, h := range cfg.Hosts {
				d.Hosts[h.Name] = whyNot(h, job.ID, need, exclusive, needCores, hostLoad{
					ready:      slices.ContainsFunc(ready, func(s provider.Slot) bool { return s.Host == h.Name }),
					featuresOK: featuresOK(runner.Labels, h), held: held, alone: alone[h.Name],
					busy: busy[h.Name], used: used[h.Name], usedCores: usedCores[h.Name],
				}, cfg, cores != nil)
			}
			d.Reason = "no host fits it now; younger jobs may go ahead"
			if w := waited(job); w < starve && !job.Urgent {
				d.StarveIn = starve - w
			}
			// An urgent job holds a host at once, as a starved one does after starve_minutes.
			if waited(job) >= starve || job.Urgent {
				best, bestFree := "", math.MinInt
				for _, h := range cfg.Hosts {
					if _, ok := held[h.Name]; ok || !featuresOK(runner.Labels, h) || (job.Urgent && !slotted[h.Name]) {
						continue
					}
					free := h.MemoryMiB - used[h.Name]
					if free > bestFree || (free == bestFree && h.Name > best) {
						best, bestFree = h.Name, free
					}
				}
				if best != "" {
					held[best] = job.ID
					d.Outcome, d.Host = Holding, best
					d.Reason = "it has waited past starve_minutes: " + best + " takes nothing else until it fits"
					if job.Urgent {
						d.Reason = "run now: " + best + " takes nothing else until it fits"
					}
					if job.MakeRoom {
						d.Stop = makeRoom(hosts[best], need, exclusive, needCores, assignments, states, cfg, cores != nil)
						if len(d.Stop) > 0 {
							d.Reason += fmt.Sprintf("; %d running job(s) there are stopped for it", len(d.Stop))
						}
					}
				}
			}
			decisions = append(decisions, d)
			continue
		}
		// The host with the most memory free: the load spreads over the hosts. Ties go to
		// the less busy host, then to the first slot.
		chosen := fitting[0]
		for _, f := range fitting[1:] {
			if f.free > chosen.free || (f.free == chosen.free && busy[f.slot.Host] < busy[chosen.slot.Host]) {
				chosen = f
			}
		}
		reserved := need
		if chosen.whole {
			reserved = hosts[chosen.slot.Host].MemoryMiB
		}
		ready = slices.DeleteFunc(ready, func(s provider.Slot) bool {
			return s.Host == chosen.slot.Host && s.Container == chosen.slot.Container
		})
		claimed[first.ID] = true
		claimedBy[first.ID] = "the new runner on " + chosen.slot.Host + "/" + chosen.slot.Container
		used[chosen.slot.Host] += reserved
		usedCores[chosen.slot.Host] += needCores
		busy[chosen.slot.Host]++
		if chosen.whole {
			alone[chosen.slot.Host] = true
		}
		placements = append(placements, Placement{
			Job:          job,
			Host:         chosen.slot.Host,
			Container:    chosen.slot.Container,
			Scope:        runner.Scope,
			Labels:       runner.Labels,
			Candidates:   candidates,
			ReserveMiB:   reserved,
			Exclusive:    chosen.whole,
			ReserveCores: needCores,
		})
		d.Outcome, d.Host, d.Container = Placed, chosen.slot.Host, chosen.slot.Container
		d.ReserveMiB, d.Exclusive = reserved, chosen.whole
		d.Reason = "a runner starts on " + chosen.slot.Host + "/" + chosen.slot.Container
		if first.ID != job.ID {
			d.Reason += fmt.Sprintf(" (Forgejo hands it the older job %d first)", first.ID)
		}
		decisions = append(decisions, d)
	}
	// An older job that waited above may be what a runner started after it gets.
	for i, d := range decisions {
		if (d.Outcome == Waiting || d.Outcome == Holding) && claimed[d.Job.ID] {
			decisions[i].Outcome = Claimed
			decisions[i].Reason = "a runner on its way will take it: " + claimedBy[d.Job.ID]
			decisions[i].Hosts, decisions[i].StarveIn, decisions[i].Stop = nil, 0, nil
		}
	}
	return placements, decisions
}

// makeRoom returns the runners to stop on the host so that the job fits there: its running
// jobs (those of other urgent jobs aside), the youngest first, until the job's memory, cores,
// max_jobs and a host alone allow it; all of them when even that is not enough (the runners
// still on their way then go on holding the rest, and their jobs are stopped at a later look).
func makeRoom(h config.Host, need int, exclusive bool, needCores float64, assignments []Assignment,
	states map[[2]string]string, cfg *config.Config, withCores bool) []string {
	var running []Assignment
	used, busy, usedCores, alone := 0, 0, 0.0, false
	for _, a := range assignments {
		if a.Host != h.Name {
			continue
		}
		used += a.ReserveMiB
		usedCores += a.ReserveCores
		busy++
		alone = alone || a.Exclusive
		if states[[2]string{a.Host, a.Container}] == provider.Running && ScopeRepo(a.Scope) == "" {
			running = append(running, a)
		}
	}
	// The youngest first: the least work is lost.
	sort.SliceStable(running, func(x, y int) bool { return running[x].Since > running[y].Since })
	fits := func() bool {
		if exclusive || need >= h.MemoryMiB {
			return busy == 0
		}
		if alone || (h.MaxJobs > 0 && busy >= h.MaxJobs) {
			return false
		}
		if withCores && busy > 0 && usedCores+needCores > h.CPUCores*cfg.CPU.Overcommit {
			return false
		}
		return need <= h.MemoryMiB-used
	}
	var stop []string
	for _, a := range running {
		if fits() {
			break
		}
		stop = append(stop, a.ID)
		used -= a.ReserveMiB
		usedCores -= a.ReserveCores
		busy--
		if a.Exclusive {
			alone = false
		}
	}
	return stop
}

// The outcomes of a decision.
const (
	// Placed: a runner starts for it now.
	Placed = "placed"
	// Claimed: a runner on its way (or started now for a younger job) will take it.
	Claimed = "claimed"
	// Waiting: no host fits it now.
	Waiting = "waiting"
	// Holding: it has starved, and holds a host until it fits there.
	Holding = "holding"
	// Unservable: no runner may take its labels.
	Unservable = "unservable"
	// BackedOff: held back after its runners went unused (decided by the broker, not here).
	BackedOff = "backed_off"
)

// Decision is why a waiting job got a runner at a look, or why not.
type Decision struct {
	Job Job
	// Waited is how long it has waited, as the order counts it (seconds).
	Waited float64
	// Outcome is one of Placed, Claimed, Waiting, Holding, Unservable, BackedOff; Reason
	// says it in words.
	Outcome string
	Reason  string
	// Host and Container are where its runner starts (Placed), Host the host it holds
	// (Holding).
	Host, Container string
	// ReserveMiB, Exclusive and Cores are what its runner needs (Placed, Waiting, Holding):
	// the most of the jobs it may get.
	ReserveMiB int
	Exclusive  bool
	Cores      float64
	// Hosts tells for each host why it does not fit (Waiting, Holding).
	Hosts map[string]string
	// StarveIn is the time until it starves and holds a host (Waiting; seconds).
	StarveIn float64
	// Stop are the assignments whose running jobs are to be stopped so that it fits on the
	// host it holds (an urgent job that may make room).
	Stop []string
}

// hostLoad is what a host has at a point of Explain's pass.
type hostLoad struct {
	ready, featuresOK, alone bool
	held                     map[string]int64
	busy, used               int
	usedCores                float64
}

// whyNot tells why a host takes no runner for the job, in the order of Explain's checks.
func whyNot(h config.Host, id int64, need int, exclusive bool, needCores float64, l hostLoad,
	cfg *config.Config, cpu bool) string {
	whole := exclusive || need >= h.MemoryMiB
	switch {
	case !l.featuresOK:
		return "lacks a label it asks for"
	case l.held[h.Name] != 0 && l.held[h.Name] != id:
		return fmt.Sprintf("held for the starving job %d", l.held[h.Name])
	case !l.ready:
		return "no ready slot"
	case l.alone:
		return "a job has it alone"
	case whole && l.busy > 0:
		if exclusive {
			return fmt.Sprintf("its job is unknown and needs a host alone; %d running", l.busy)
		}
		return fmt.Sprintf("it needs the whole host (%d MiB); %d running", need, l.busy)
	case h.MaxJobs > 0 && l.busy >= h.MaxJobs:
		return fmt.Sprintf("max_jobs reached (%d)", h.MaxJobs)
	case cpu && l.busy > 0 && l.usedCores+needCores > h.CPUCores*cfg.CPU.Overcommit:
		return fmt.Sprintf("CPU: %.1f + %.1f cores over %.1f", l.usedCores, needCores, h.CPUCores*cfg.CPU.Overcommit)
	default:
		return fmt.Sprintf("memory: needs %d MiB, %d MiB free", need, h.MemoryMiB-l.used)
	}
}

// Class is the slot class of a scope: an owner's runners (and those of a repository with an
// owner's labels) are trusted, global ones (and a repository's with shared labels) shared.
func Class(scope string) string {
	if strings.HasPrefix(scope, "user:") || strings.HasPrefix(scope, trustedRepoPrefix) {
		return "trusted"
	}
	return "shared"
}

func set(values []string) map[string]bool {
	m := make(map[string]bool, len(values))
	for _, v := range values {
		m[v] = true
	}
	return m
}

func subset(values []string, of map[string]bool) bool {
	for _, v := range values {
		if !of[v] {
			return false
		}
	}
	return true
}

// unique returns the values sorted, each once.
func unique(values []string) []string {
	out := slices.Clone(values)
	slices.Sort(out)
	return slices.Compact(out)
}
