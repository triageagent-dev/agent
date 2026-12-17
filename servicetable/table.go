// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

// Package servicetable presents the services of a Windows or macOS computer
// in the shape the host discoverer reads (hostunits.Bus), so such a service
// is an application the way a systemd unit is
// (docs/adr/0024-host-health-windows-macos.md). This file is plain Go; the service
// manager of each system is in its own file.
package servicetable

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"unicode"

	"github.com/triageagent-dev/agent/hostunits"
)

// Service states and exit codes, as the service manager reports them.
const (
	stateStopped = 1

	exitNone         = 0
	exitNeverStarted = 1077
)

// The spot's own service on Windows and its daemon on macOS, never reported.
const (
	ownService = "triage-spot"
	ownDaemon  = "dev.triageagent.spot"
)

// Service is one Win32 service as the service manager reports it.
type Service struct {
	Name, Display string
	State         uint32
	ExitCode      uint32
	PID           uint32
	// AutoStart is start type automatic; Triggered is a service Windows
	// starts and stops on an event; PerUser is one instance of a per-user
	// service.
	AutoStart, Triggered, PerUser bool
	// Mark is the service's triageagent.dev/triage annotation: "true",
	// "false" or empty.
	Mark string
	// Logs are the event log providers and logs the service claims, its
	// triageagent.dev/logs annotation.
	Logs []string
}

// Program is a marked application that is not a service.
type Program struct {
	Name string
	Logs []string
}

// Table is the services of the computer. It implements hostunits.Bus and
// remembers each service's process id and restarts.
type Table struct {
	list func(context.Context) ([]Service, error)
	// optIn watches only the services marked "true".
	optIn bool

	// first reads the list once for App, when nothing has read it yet.
	first sync.Once

	mu       sync.RWMutex
	pids     map[string]uint32 // app name -> running process
	lastPID  map[string]uint32 // app name -> last running process seen
	restarts map[string]uint64
	display  map[string]string   // display name -> app name
	logs     map[string][]string // app name -> claimed providers and logs
}

var _ hostunits.Bus = (*Table)(nil)

// NewTable returns a Table over what list reports.
func NewTable(list func(context.Context) ([]Service, error)) *Table {
	return &Table{list: list, pids: map[string]uint32{}, lastPID: map[string]uint32{},
		restarts: map[string]uint64{}, display: map[string]string{}}
}

// OptIn makes the table watch only services marked for it: a Windows
// computer has a hundred that start by themselves.
func (t *Table) OptIn() *Table {
	t.optIn = true
	return t
}

// ParseMark reads an annotation's value.
func ParseMark(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true", "1", "yes":
		return "true"
	case "false", "0", "no":
		return "false"
	}
	return ""
}

// ParseLogs reads a comma-separated list of providers and logs.
func ParseLogs(v string) []string {
	var out []string
	for _, n := range strings.Split(v, ",") {
		if n = strings.TrimSpace(n); n != "" {
			out = append(out, n)
		}
	}
	return out
}

// AppName turns a service name into an application name: lowercase, with
// everything but letters, digits, dot, dash and underscore made a dash.
// Service names are case-insensitive on Windows.
func AppName(service string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("._-", r) {
			return unicode.ToLower(r)
		}
		return '-'
	}, strings.TrimSpace(service))
}

// failed reports a service that stopped because something went wrong. A
// clean stop is ordinary on Windows, and a delayed service has not started
// yet for some minutes after boot.
func failed(s Service) bool {
	return s.State == stateStopped && s.ExitCode != exitNone && s.ExitCode != exitNeverStarted
}

// Units implements hostunits.Bus. A service is selected by default when it
// starts automatically and is neither triggered nor per-user: those two stop
// by themselves all day.
func (t *Table) Units(ctx context.Context) ([]hostunits.Unit, error) {
	services, err := t.list(ctx)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	pids, display, logs := map[string]uint32{}, map[string]string{}, map[string][]string{}
	out := make([]hostunits.Unit, 0, len(services))
	for _, s := range services {
		app := AppName(s.Name)
		if app == "" || app == ownService || app == ownDaemon || s.Mark == "false" {
			continue
		}
		if s.Display != "" {
			display[s.Display] = app
		}
		if len(s.Logs) > 0 {
			logs[app] = s.Logs
		}
		if s.PID != 0 {
			if prev := t.lastPID[app]; prev != 0 && prev != s.PID {
				t.restarts[app]++
			}
			t.lastPID[app], pids[app] = s.PID, s.PID
		}
		u := hostunits.Unit{Name: app + ".service", Marked: s.Mark == "true",
			Enabled:     !t.optIn && s.AutoStart && !s.Triggered && !s.PerUser,
			ActiveState: "active", SubState: "running"}
		if failed(s) {
			u.ActiveState, u.SubState = "failed", "failed"
		}
		if s.PerUser {
			u.Type = "oneshot"
		}
		out = append(out, u)
	}
	t.pids, t.display, t.logs = pids, display, logs
	return out, nil
}

// Restarts implements hostunits.Bus: how often the service's process was
// replaced since the agent started. Windows keeps no such counter.
func (t *Table) Restarts(_ context.Context, unit string) (uint64, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.restarts[strings.TrimSuffix(unit, ".service")], nil
}

// Changes implements hostunits.Bus. There is no signal: the discoverer polls.
func (t *Table) Changes(context.Context) (<-chan struct{}, error) { return nil, nil }

// Close implements hostunits.Bus. The table outlives one watch.
func (t *Table) Close() {}

// App returns the application of the service with this display name. The
// health check asks as the agent starts, maybe before the first poll.
func (t *Table) App(display string) (string, bool) {
	t.first.Do(func() {
		t.mu.RLock()
		read := len(t.display) > 0
		t.mu.RUnlock()
		if !read {
			_, _ = t.Units(context.Background())
		}
	})
	t.mu.RLock()
	defer t.mu.RUnlock()
	app, ok := t.display[display]
	return app, ok
}

// Process returns the application of the service that runs as pid. A process
// several services share names none of them.
func (t *Table) Process(pid uint32) (app string, ok bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for name, p := range t.pids {
		if p == pid {
			if ok {
				return "", false
			}
			app, ok = name, true
		}
	}
	return app, ok
}

// Logs returns the providers and logs each service claims.
func (t *Table) Logs() map[string][]string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return maps.Clone(t.logs)
}

// PIDs returns the process of each of the named applications that runs in a
// process of its own. A process shared by several services is left out: its
// memory and CPU belong to none of them alone.
func (t *Table) PIDs(apps []string) map[string]uint32 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	shared := map[uint32]int{}
	for _, pid := range t.pids {
		shared[pid]++
	}
	out := map[string]uint32{}
	for app, pid := range t.pids {
		if shared[pid] == 1 && slices.Contains(apps, app) {
			out[app] = pid
		}
	}
	return out
}
