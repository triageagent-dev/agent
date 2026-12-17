// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package servicetable

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/triageagent-dev/agent/hostunits"
)

func TestSelectionReadinessAndRestarts(t *testing.T) {
	list := []Service{
		{Name: "Spooler", Display: "Print Spooler", State: 4, PID: 10, AutoStart: true},
		{Name: "MSSQL$SQLEXPRESS", State: stateStopped, ExitCode: 1, AutoStart: true},
		{Name: "gupdate", State: stateStopped, ExitCode: exitNone, AutoStart: true},
		{Name: "delayed", State: stateStopped, ExitCode: exitNeverStarted, AutoStart: true},
		{Name: "trigger", State: stateStopped, AutoStart: true, Triggered: true},
		{Name: "CDPUserSvc_4a1b2", State: 4, PID: 11, AutoStart: true, PerUser: true},
		{Name: "manual", State: stateStopped},
		{Name: "triage-spot", State: 4, PID: 12, AutoStart: true},
	}
	table := NewTable(func(context.Context) ([]Service, error) { return list, nil })

	scan := func() map[string]string {
		units, err := table.Units(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]string{}
		for _, u := range units {
			if hostunits.Selected(u, nil) {
				got[hostunits.AppName(u.Name)] = u.ActiveState
			}
		}
		return got
	}
	want := map[string]string{"spooler": "active", "mssql-sqlexpress": "failed", "gupdate": "active", "delayed": "active"}
	if got := scan(); !maps.Equal(got, want) {
		t.Fatalf("selected = %v, want %v", got, want)
	}
	if app, ok := table.App("Print Spooler"); !ok || app != "spooler" {
		t.Fatalf("App = %q %v", app, ok)
	}

	restarts := func() uint64 {
		n, err := table.Restarts(context.Background(), "spooler.service")
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Stopped and started again: a new process, counted once.
	list[0].PID = 0
	scan()
	list[0].PID = 20
	scan()
	scan()
	if n := restarts(); n != 1 {
		t.Fatalf("restarts = %d, want 1", n)
	}
}

func TestSharedProcessHasNoOwner(t *testing.T) {
	table := NewTable(func(context.Context) ([]Service, error) {
		return []Service{{Name: "a", PID: 5}, {Name: "b", PID: 5}, {Name: "c", PID: 6}}, nil
	})
	if _, err := table.Units(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := table.PIDs([]string{"a", "b", "c"}); !maps.Equal(got, map[string]uint32{"c": 6}) {
		t.Fatalf("PIDs = %v", got)
	}
}

func TestParseLaunchctl(t *testing.T) {
	got := parseLaunchctl("PID\tStatus\tLabel\n42\t0\tcom.example.web\n-\t78\tcom.example.broken\n-\t-15\tcom.example.stopped\n7\t0\tcom.apple.thing\n",
		map[string]bool{"com.example.web": true, "com.example.broken": true, "com.example.stopped": true})
	table := NewTable(func(context.Context) ([]Service, error) { return got, nil })
	units, err := table.Units(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	states := map[string]string{}
	for _, u := range units {
		states[hostunits.AppName(u.Name)] = u.ActiveState
	}
	want := map[string]string{"com.example.web": "active", "com.example.broken": "failed", "com.example.stopped": "active"}
	if !maps.Equal(states, want) {
		t.Fatalf("states = %v, want %v", states, want)
	}
}

func TestOptInWatchesMarkedServicesOnly(t *testing.T) {
	table := NewTable(func(context.Context) ([]Service, error) {
		return []Service{
			{Name: "Spooler", State: 4, AutoStart: true},
			{Name: "sshd", State: 4, Mark: ParseMark("TRUE")},
			{Name: "noisy", State: 4, AutoStart: true, Mark: ParseMark("0")},
		}, nil
	}).OptIn()
	units, err := table.Units(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	selected := func(globs []string) (out []string) {
		for _, u := range units {
			if hostunits.Selected(u, globs) {
				out = append(out, hostunits.AppName(u.Name))
			}
		}
		return out
	}
	// sshd is on the Linux plumbing list; a mark selects it all the same.
	if got := selected(nil); !slices.Equal(got, []string{"sshd"}) {
		t.Fatalf("selected = %v, want the marked one", got)
	}
	// Named patterns add to the marks; "false" is never watched.
	if got := selected([]string{"*"}); !slices.Equal(got, []string{"spooler", "sshd"}) {
		t.Fatalf("selected by pattern = %v", got)
	}
}

func TestProcessAndLogs(t *testing.T) {
	table := NewTable(func(context.Context) ([]Service, error) {
		return []Service{{Name: "Spooler", State: 4, PID: 7, Logs: ParseLogs(" A/Admin, B ,")},
			{Name: "x", State: 4, PID: 9}, {Name: "y", State: 4, PID: 9}}, nil
	}).OptIn()
	if _, err := table.Units(context.Background()); err != nil {
		t.Fatal(err)
	}
	if app, ok := table.Process(7); !ok || app != "spooler" {
		t.Errorf("process 7 = %q %v", app, ok)
	}
	if app, ok := table.Process(9); ok {
		t.Errorf("a shared process was named %q", app)
	}
	if got := table.Logs()["spooler"]; !slices.Equal(got, []string{"A/Admin", "B"}) {
		t.Errorf("logs = %q", got)
	}
}

// The health check can ask before the first poll.
func TestAppReadsTheListWhenNothingHas(t *testing.T) {
	reads := 0
	table := NewTable(func(context.Context) ([]Service, error) {
		reads++
		return []Service{{Name: "Spooler", Display: "Print Spooler"}}, nil
	})
	for range 2 {
		if app, ok := table.App("Print Spooler"); !ok || app != "spooler" {
			t.Fatalf("App = %q %v", app, ok)
		}
	}
	if _, ok := table.App("Unknown"); ok || reads != 1 {
		t.Fatalf("%d reads, want 1", reads)
	}
}
