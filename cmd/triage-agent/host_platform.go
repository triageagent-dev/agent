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
	"sync"
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/hostunits"
	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/push"
	"github.com/triageagent-dev/agent/sensorstream"
	"github.com/triageagent-dev/agent/servicetable"
	"github.com/triageagent-dev/agent/winlive"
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
	// logs is the LOG role where the system pushes its entries.
	logs func(o hostOptions, l liveSignals) (sensorstream.RoleSource, func(context.Context) error)
	// requests counts web requests where there is no eBPF.
	requests func(o hostOptions, l liveSignals) (sensorstream.RoleSource, func(context.Context) error)
	// programs lists the watched applications that are not services.
	programs func() []servicetable.Program
	// describe says what the computer is.
	describe func() computer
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

// liveSignals is what a platform that is pushed its entries and requests
// works with.
type liveSignals struct {
	// watched names the applications to follow.
	watched func() []string
	// onFault is told of a fault of the computer.
	onFault func()
	// report sends one error of a watched application at once.
	report func(winlive.Warning)
}

// What --host-telemetry takes.
const (
	telemetryFull     = "full"
	telemetryCritical = "critical"
	// criticalStatusEvery is the sensor_state period with critical telemetry.
	criticalStatusEvery = 15 * time.Minute
)

// reportFor is where the errors of the watched applications go: to the core
// one by one, or with critical telemetry into the computer's own daily counts,
// which the health findings are made from. A crash goes to the core always.
func reportFor(o hostOptions, health *hosthealth.Monitor, send func(winlive.Warning)) func(winlive.Warning) {
	if !o.critical() || health == nil {
		return send
	}
	return func(w winlive.Warning) {
		if what, ok := w.Countable(); ok {
			health.Count(w.App, what)
			return
		}
		send(w)
	}
}

// cached keeps what read returns for ttl, so a busy caller, such as one per
// web request, costs no more than a quiet one.
func cached[T any](ttl time.Duration, read func() T) func() T {
	var mu sync.Mutex
	var value T
	var at time.Time
	return func() T {
		mu.Lock()
		defer mu.Unlock()
		if at.IsZero() || time.Since(at) >= ttl {
			value, at = read(), time.Now()
		}
		return value
	}
}

// watchedTTL is how long the list of watched applications is used before it
// is put together again. The marks behind it are read once a minute.
const watchedTTL = 5 * time.Second

// watchList joins the selected services and the marked programs. programs
// leaves out those that are a service already: two sources must not use one
// name.
func watchList(units func() []string, marked func() []servicetable.Program) (watched, programs func() []string) {
	programs = func() []string {
		services := units()
		var out []string
		for _, p := range marked() {
			if !slices.Contains(services, p.Name) && !slices.Contains(out, p.Name) {
				out = append(out, p.Name)
			}
		}
		return out
	}
	return cached(watchedTTL, func() []string { return slices.Concat(units(), programs()) }), programs
}

// programsEvery is how often the marked programs are read again.
const programsEvery = time.Minute

// programSource offers the marked programs as applications.
type programSource struct{ list func() []string }

// Watch implements push.AppSource.
func (s programSource) Watch(ctx context.Context, emit func(push.AppEvent)) error {
	t := time.NewTicker(programsEvery)
	defer t.Stop()
	sent := map[string]bool{}
	for {
		now := map[string]bool{}
		for _, name := range s.list() {
			now[name] = true
			if !sent[name] {
				emit(push.AppEvent{Name: name, Kind: "Program", Ready: true})
			}
		}
		for name := range sent {
			if !now[name] {
				emit(push.AppEvent{Name: name, Deleted: true})
			}
		}
		sent = now
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// pushedRoles adds what the platform is pushed instead of reading: the LOG
// role and the web requests. It returns their loops.
func pushedRoles(o hostOptions, roles map[string]sensorstream.RoleSource, l liveSignals) (loops []func(context.Context) error) {
	if o.platform.logs != nil && o.logMetrics {
		role, loop := o.platform.logs(o, l)
		if role != nil {
			roles[metricset.RoleLogExporter] = role
			loops = append(loops, loop)
		}
	}
	if o.platform.requests != nil && o.redMetrics {
		role, loop := o.platform.requests(o, l)
		roles[metricset.RoleEBPF] = role
		loops = append(loops, loop)
	}
	return loops
}

// simulatedMark starts every message of a finding made from a saved reading,
// so nobody takes it for the computer's own.
const simulatedMark = "(simulated) "

// healthOptions wires the health monitor to the push transport. Findings
// made from a file keep a history of their own.
// healthOptions wires the health monitor to the transport: send takes a
// warning, link says whether the transport is up.
func healthOptions(o hostOptions, send func(push.HostEvent) bool, link func() (uint64, bool), log logr.Logger) hosthealth.Options {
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
		Service: o.platform.health.service, Mark: mark, Log: log.WithName("health"),
		Link: link,
		Send: func(f hosthealth.Finding) bool {
			return send(o.hostEvent(push.HostEvent{Kind: f.Kind, Name: f.Component,
				Reason: f.Reason, Message: mark + f.Message}))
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
