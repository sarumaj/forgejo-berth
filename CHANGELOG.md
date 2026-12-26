# Changelog

All notable changes to this project are documented in this file. The release bot
writes each version's section from the commits (Conventional Commits) and the hand-written
Unreleased section.

<!-- markdownlint-disable MD013 -->

## Unreleased

## 0.13.1 - 2026-12-26

### Fixed

- the tables' search replaces the ref filter and takes the free width

## 0.13.0 - 2026-12-25

### Added

- run now reacts at once, jobs show and filter by their ref

## 0.12.0 - 2026-12-07

### Added

- prune obsolete waiting runs before assigning runners

## 0.11.0 - 2026-12-07

### Added

- **web:** display active configuration in a Configuration tab

### Dependencies

- update module modernc.org/sqlite to v1.64.0

## 0.10.0 - 2026-12-05

### Added

- run a waiting job now, and make room for it if asked

## 0.9.0 - 2026-12-02

### Added

- the status page's events open dialogs, the runners show their jobs
- the broker keeps its events, the jobs' pages and what each runner runs
- **history:** keep a learned run's job page and how it ended

## 0.8.0 - 2026-12-01

### Added

- the status page's events since the start as cards

### Dependencies

- update module go.yaml.in/yaml/v3 to v4

## 0.7.0 - 2026-11-30

### Added

- search, sort and rows a page in the status page's tables

## 0.6.0 - 2026-11-29

### Added

- the status page in tabs, with paged tables, a larger font and live times

## 0.5.0 - 2026-11-29

### Added

- name the job of a decision's details in the panel
- a status page with the scheduler's decisions

## 0.4.2 - 2026-11-28

### Fixed

- A runner kept running a job whose run was deleted (or cancelled, or ended in Forgejo while its
  runner did not exit) until the job would have ended, holding its slot and its reservation
  while other jobs waited. The broker now looks at each running slot's task in Forgejo and has
  the slot abandon such a job: its runner is stopped and the slot reset within about a minute.
  Slots report the task and repository they run (`status`: `task`, `repo`); the SSH slot command
  takes `abandon <container> <assignment>`; the event `abandoned` counts them.

## 0.4.1 - 2026-11-25

### Fixed

- stop a cut job's runner gracefully before the reset

## 0.4.0 - 2026-11-25

### Added

- back off a waiting job whose runners keep going unused

## 0.3.0 - 2026-11-24

### Added

- pause and resume a single slot
- the cycles the broker runs have their metrics in the broker's
- cache volumes of each slot's own, made at their first use
- per-host TLS, runner configuration template and label tables

### Fixed

- the runner's journal of an incus slot is in the broker's log at info
- a slot request after -- is never taken for a flag

## 0.2.1 - 2026-11-23

### Fixed

- a global runner may take any owner's job, and a new runner reserves for claimed ones

## 0.2.0 - 2026-11-23

### Added

- **incus:** a provider that reaches Incus containers through the Incus API
- **docker:** a provider whose slots are containers on a Docker Engine

### Changed

- **slot:** Incus's container operations behind an Instance
- **slot:** the slot side runs in the broker too, and its cycle resumes

### Fixed

- **docker:** the runner's log at debug level, as the incus journal
- shadow mode no longer reports the live instance's lost runners as its own

## 0.1.0 - 2026-11-23

### Added

- **cycle:** a failed boot says why
- the metrics as a textfile, skipped jobs logged
- the broker, its SSH slot provider, the slot command and the reset cycle
