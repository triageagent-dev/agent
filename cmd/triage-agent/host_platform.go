// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/hostunits"
	"github.com/triageagent-dev/agent/push"
	"github.com/triageagent-dev/agent/sensorstream"
)

// hostPlatform is what host mode does differently on an operating system
// (docs/adr/0024-host-health-windows-macos.md). The zero value is Linux: systemd
// units, cgroups, journald. newHostPlatform builds this system's; a test
// builds its own, so the Windows wiring is tested on any machine.
type hostPlatform struct {
	// services opens the service list in place of systemd's bus.
	services func(context.Context) (hostunits.Bus, error)
	poll     time.Duration
	// use replaces the cgroup USE role; units names the selected services.
	use func(o hostOptions, units func() []string) sensorstream.RoleSource
	// health reads hardware health; nil where it is not read.
	health *platformHealth
	// noJournal drops the journald LOG role.
	noJournal bool
	// joinStateDir replaces the Linux default where --join-state-dir is not
	// given.
	joinStateDir string
	// foldNames lowercases --host-units: service names ignore case.
	foldNames bool
	// namespaceFromCluster keeps each computer's components apart in the
	// core: the default namespace is the computer's name.
	namespaceFromCluster bool
}

type platformHealth struct {
	collect hosthealth.Collector
	// service names a service's application by its display name.
	service hosthealth.ServiceName
}

// simulatedMark starts every message of a finding made from a saved reading,
// so nobody takes it for the computer's own.
const simulatedMark = "(simulated) "

// healthOptions wires the health monitor to the push transport. Findings
// made from a file keep a history of their own.
func healthOptions(o hostOptions, pusher *push.Pusher, log logr.Logger) hosthealth.Options {
	collect, history, mark := o.platform.health.collect, "health.json", ""
	if o.healthFile != "" {
		collect, history, mark = hosthealth.File(o.healthFile), "health-simulated.json", simulatedMark
	}
	if o.joinStateDir != "" {
		// The join state directory is the one the Linux unit may write.
		history = filepath.Join(o.joinStateDir, history)
	}
	return hosthealth.Options{
		Collect: collect, Interval: o.healthInterval, HistoryPath: history,
		Service: o.platform.health.service, Log: log.WithName("health"),
		Link: pusher.HostLink,
		Send: func(f hosthealth.Finding) bool {
			return pusher.SendHostEvent(push.HostEvent{Kind: f.Kind, Name: f.Component,
				Reason: f.Reason, Message: mark + f.Message})
		},
	}
}

// healthReport is what --host-health-check prints.
type healthReport struct {
	Services []string             `json:"services"`
	Reading  hosthealth.Snapshot  `json:"reading"`
	Findings []hosthealth.Finding `json:"findings"`
}

// runHealthCheck reads the computer once and prints what the agent would
// work from. It sends nothing and writes no history.
func runHealthCheck(ctx context.Context, o hostOptions, out io.Writer) int {
	if o.platform.health == nil {
		fmt.Fprintln(os.Stderr, "--host-health-check: this platform does not read hardware health (Windows does)")
		return 1
	}
	report := healthReport{Services: []string{}, Findings: []hosthealth.Finding{}}
	if o.platform.services != nil {
		bus, err := o.platform.services(ctx)
		if err == nil {
			var units []hostunits.Unit
			units, err = bus.Units(ctx)
			globs := slices.Clone(o.units)
			if o.platform.foldNames {
				for i := range globs {
					globs[i] = strings.ToLower(globs[i])
				}
			}
			for _, u := range units {
				if hostunits.Selected(u, globs) {
					report.Services = append(report.Services, hostunits.AppName(u.Name))
				}
			}
			slices.Sort(report.Services)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "list the services:", err)
		}
	}
	collect := o.platform.health.collect
	if o.healthFile != "" {
		collect = hosthealth.File(o.healthFile)
	}
	s, err := collect(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "health check:", err)
		return 1
	}
	report.Reading = s
	now := time.Now()
	h := hosthealth.NewHistory()
	h.Record(now, s)
	report.Findings = append(report.Findings, hosthealth.Analyze(now, s, h, o.platform.health.service)...)
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// logFileMax is the size at which the log file is set aside at startup.
const logFileMax = 20 << 20

// openLogFile opens path for appending. A large one is kept as path.old, so
// a computer's log does not grow without end.
func openLogFile(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if st, err := os.Stat(path); err == nil && st.Size() > logFileMax {
		if err := os.Rename(path, path+".old"); err != nil {
			return nil, err
		}
	}
	return os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
}
