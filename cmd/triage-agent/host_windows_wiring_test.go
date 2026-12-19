// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/hostunits"
	"github.com/triageagent-dev/agent/logmetrics"
	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/push"
	"github.com/triageagent-dev/agent/redsource"
	"github.com/triageagent-dev/agent/sensorstream"
	"github.com/triageagent-dev/agent/servicetable"
	"github.com/triageagent-dev/agent/usemetrics"
	"github.com/triageagent-dev/agent/winlive"
)

// The Windows platform with its system calls replaced, so what host mode does
// with them is tested on any machine.

type fixedRole struct{}

func (fixedRole) Collect(context.Context) ([]*metricspb.ResourceMetrics, error) { return nil, nil }

func windowsLikePlatform() hostPlatform {
	full := 4e9
	return hostPlatform{
		services: func(context.Context) (hostunits.Bus, error) { return noUnits{}, nil },
		use:      func(hostOptions, func() []string) sensorstream.RoleSource { return fixedRole{} },
		health: &platformHealth{collect: func(context.Context) (hosthealth.Snapshot, error) {
			size := 100e9
			return hosthealth.Snapshot{Volumes: []hosthealth.Volume{{ID: "C:", Size: &size, Free: &full}}}, nil
		}},
		noJournal: true, foldNames: true, namespaceFromCluster: true,
	}
}

func windowsLikeOptions(t *testing.T) hostOptions {
	return hostOptions{
		standalone: true, cluster: "DESKTOP-AB12", units: []string{"Spooler"},
		joinStateDir: filepath.Join(t.TempDir(), "join"), logMetrics: true,
		platform: windowsLikePlatform(),
	}
}

func TestWindowsHostDefaults(t *testing.T) {
	o := windowsLikeOptions(t)
	if err := o.validate(); err != nil {
		t.Fatal(err)
	}
	if o.cluster != "desktop-ab12" {
		t.Errorf("cluster = %q: the core joins lowercase names only", o.cluster)
	}
	if got := dnsLabel("LAB_PC.01-"); got != "lab-pc-01" {
		t.Errorf("dnsLabel = %q", got)
	}
	if o.namespace != "desktop-ab12" {
		t.Errorf("namespace = %q, want the computer's name", o.namespace)
	}
	if !slices.Equal(o.units, []string{"spooler"}) {
		t.Errorf("units = %q, want lowercase", o.units)
	}
	roles, loops := hostRoles(o, func() []string { return nil })
	if _, ok := roles[metricset.RoleNodeExporter].(fixedRole); !ok {
		t.Errorf("USE role = %T, want the platform's", roles[metricset.RoleNodeExporter])
	}
	if _, ok := roles[metricset.RoleLogExporter]; ok || len(loops) != 0 {
		t.Error("journald runs on a platform without it")
	}

	linux := hostOptions{standalone: true, cluster: "web-01"}
	if err := linux.validate(); err != nil {
		t.Fatal(err)
	}
	if linux.namespace != defaultHostNamespace {
		t.Errorf("linux namespace = %q, want %q", linux.namespace, defaultHostNamespace)
	}
	linux.healthFile = "x.json"
	if err := linux.validate(); err == nil {
		t.Error("--host-health-file accepted where no health is read")
	}
}

// The components reach the pusher as applications and a finding as a
// warning on its component.
func TestWindowsHostSendsComponentsAndFindings(t *testing.T) {
	o := windowsLikeOptions(t)
	o.units, o.logMetrics = nil, false
	if err := o.validate(); err != nil {
		t.Fatal(err)
	}
	rt, err := buildHost(o, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	seen := &frames{}
	rt.pusher.SetObserver(seen)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	for _, run := range rt.runnables {
		go func() { _ = run(ctx) }()
	}
	defer func() { cancel(); close(done) }()

	deadline := time.After(5 * time.Second)
	for {
		warnings, apps := seen.events(), rt.pusher.Apps()
		if len(warnings) > 0 && len(apps) > 0 {
			e := warnings[0]
			if e.Reason != "VolumeAlmostFull" || e.InvolvedObject.Name != "volume-c" || e.Namespace != "desktop-ab12" {
				t.Fatalf("warning = %s on %s/%s", e.Reason, e.Namespace, e.InvolvedObject.Name)
			}
			var names []string
			for _, a := range apps {
				names = append(names, a.Name)
			}
			if slices.Contains(names, "volume-c") && slices.Contains(names, "system") {
				return
			}
		}
		select {
		case <-deadline:
			t.Fatalf("warnings = %d, apps = %d", len(seen.events()), len(rt.pusher.Apps()))
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestSimulatedFindingsAreMarked(t *testing.T) {
	o := windowsLikeOptions(t)
	o.healthFile = filepath.Join("..", "..", "packaging", "windows", "sample-failing.json")
	if err := o.validate(); err != nil {
		t.Fatal(err)
	}
	pusher := push.NewHost(push.Options{Standalone: true, ClusterName: o.cluster, Tenant: o.tenant,
		Namespaces: []string{o.namespace}}, logr.Discard())
	seen := &frames{}
	pusher.SetObserver(seen)
	ho := healthOptions(o, pusher.SendHostEvent, pusher.HostLink, logr.Discard())
	if !strings.HasSuffix(ho.HistoryPath, "health-simulated.json") {
		t.Errorf("history = %q: a simulation must not touch the computer's history", ho.HistoryPath)
	}
	if !ho.Send(hosthealth.Finding{Component: "disk0", Kind: "Disk", Reason: "DiskUnhealthy", Message: "m"}) {
		t.Fatal("a standalone agent did not take a finding")
	}
	if got := seen.events(); len(got) != 1 || got[0].Message != "(simulated) m" {
		t.Fatalf("events = %+v", got)
	}
}

func TestHealthCheckPrintsTheReading(t *testing.T) {
	o := windowsLikeOptions(t)
	var out bytes.Buffer
	if code := runHealthCheck(context.Background(), o, &out); code != 0 {
		t.Fatalf("exit %d", code)
	}
	var r healthReport
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if len(r.Findings) != 1 || r.Findings[0].Reason != "VolumeAlmostFull" || len(r.Reading.Volumes) != 1 {
		t.Fatalf("report = %s", out.String())
	}
}

func TestPushedRoles(t *testing.T) {
	o := windowsLikeOptions(t)
	var faults int
	o.platform.logs = func(_ hostOptions, l liveSignals) (sensorstream.RoleSource, func(context.Context) error) {
		return fixedRole{}, func(context.Context) error {
			if slices.Contains(l.watched(), "spooler") {
				l.onFault()
			}
			return nil
		}
	}
	requests := 0
	o.platform.requests = func(hostOptions, liveSignals) (sensorstream.RoleSource, func(context.Context) error) {
		requests++
		return fixedRole{}, func(context.Context) error { return nil }
	}
	o.logMetrics, o.redMetrics = true, true
	roles := map[string]sensorstream.RoleSource{}
	loops := pushedRoles(o, roles, liveSignals{watched: func() []string { return []string{"spooler"} }, onFault: func() { faults++ }})
	for _, l := range loops {
		_ = l(context.Background())
	}
	if len(roles) != 2 || len(loops) != 2 || faults != 1 {
		t.Fatalf("roles %d loops %d faults %d", len(roles), len(loops), faults)
	}
	o.logMetrics, o.redMetrics = false, false
	roles = map[string]sensorstream.RoleSource{}
	if loops = pushedRoles(o, roles, liveSignals{}); len(roles) != 0 || len(loops) != 0 || requests != 1 {
		t.Fatal("a role ran with its collector off")
	}
}

func TestProgramsAreApplications(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan push.AppEvent, 4)
	go func() {
		_ = programSource{func() []string { return []string{"editor.exe"} }}.Watch(ctx, func(e push.AppEvent) { got <- e })
	}()
	select {
	case e := <-got:
		if e.Name != "editor.exe" || e.Kind != "Program" || !e.Ready {
			t.Fatalf("event = %+v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no application for the program")
	}
}

// One error of a watched program reaches the core by itself, redacted: the
// collectors' thresholds are not in its way.
func TestOneErrorIsSentAtOnce(t *testing.T) {
	o := windowsLikeOptions(t)
	o.units, o.platform.health = nil, nil
	o.logOptions = func() logmetrics.Options { return logmetrics.Options{} }
	o.platform.programs = func() []servicetable.Program { return []servicetable.Program{{Name: "editor.exe"}} }
	o.platform.logs = func(_ hostOptions, l liveSignals) (sensorstream.RoleSource, func(context.Context) error) {
		return fixedRole{}, func(ctx context.Context) error {
			if slices.Contains(l.watched(), "editor.exe") {
				l.report(winlive.Warning{App: "editor.exe", Reason: "ErrorLogged", Message: "login password=hunter2"})
			}
			<-ctx.Done()
			return nil
		}
	}
	if err := o.validate(); err != nil {
		t.Fatal(err)
	}
	rt, err := buildHost(o, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	seen := &frames{}
	rt.pusher.SetObserver(seen)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, run := range rt.runnables {
		go func() { _ = run(ctx) }()
	}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if got := seen.events(); len(got) > 0 {
			if e := got[0]; e.InvolvedObject.Name != "editor.exe" || e.InvolvedObject.Kind != "Program" || e.Message != "login password=***" {
				t.Fatalf("event = %+v", e)
			}
			return
		}
	}
	t.Fatal("the error was not sent")
}

func TestWatchListReadsTheMarksOnce(t *testing.T) {
	reads := 0
	marked := cached(time.Hour, func() []servicetable.Program {
		reads++
		return []servicetable.Program{{Name: "pool"}, {Name: "spooler"}, {Name: "pool"}}
	})
	watched, programs := watchList(func() []string { return []string{"spooler"} }, marked)
	for range 1000 {
		watched()
	}
	if got := watched(); !slices.Equal(got, []string{"spooler", "pool"}) {
		t.Errorf("watched = %v", got)
	}
	if got := programs(); !slices.Equal(got, []string{"pool"}) {
		t.Errorf("programs = %v: a service must not be listed twice", got)
	}
	if reads != 1 {
		t.Errorf("the marks were read %d times", reads)
	}
}

// With critical telemetry an error is counted, a crash is sent, and no
// collector runs.
func TestCriticalTelemetry(t *testing.T) {
	run := func(telemetry string) (reasons []string, loops int) {
		o := windowsLikeOptions(t)
		o.units, o.telemetry, o.useMetrics, o.redMetrics = nil, telemetry, true, true
		o.logOptions = func() logmetrics.Options { return logmetrics.Options{} }
		o.useOptions = func() usemetrics.Options { return usemetrics.Options{} }
		o.redOptions = func() redsource.Options { return redsource.Options{Profile: redsource.ProfileOBI, EnableRED: true} }
		o.platform.health = &platformHealth{collect: func(context.Context) (hosthealth.Snapshot, error) { return hosthealth.Snapshot{}, nil }}
		told := make(chan struct{})
		o.platform.logs = func(_ hostOptions, l liveSignals) (sensorstream.RoleSource, func(context.Context) error) {
			return fixedRole{}, func(ctx context.Context) error {
				defer close(told)
				crash, _ := winlive.LineOf(hosthealth.Event{Provider: "Application Error", ID: 1000, Level: 2, Data: []string{"erp.exe"}}, winlive.Names{}, []string{"erp.exe"})
				l.report(winlive.RequestWarning("erp.exe", "GET", "/", 500))
				l.report(winlive.Warning{App: crash.Service, Reason: crash.Reason, Key: crash.Key, Message: crash.Message})
				return nil
			}
		}
		if err := o.validate(); err != nil {
			t.Fatal(err)
		}
		rt, err := buildHost(o, logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		seen := &frames{}
		rt.pusher.SetObserver(seen)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		for _, r := range rt.runnables {
			go func() { _ = r(ctx) }()
		}
		<-told
		time.Sleep(200 * time.Millisecond)
		for _, e := range seen.events() {
			reasons = append(reasons, e.Reason)
		}
		slices.Sort(reasons)
		return reasons, len(rt.runnables)
	}
	full, fullLoops := run(telemetryFull)
	critical, criticalLoops := run(telemetryCritical)
	if !slices.Equal(full, []string{"ProgramCrashed", "RequestFailed"}) || !slices.Equal(critical, []string{"ProgramCrashed"}) {
		t.Errorf("full sent %v, critical %v", full, critical)
	}
	if fullLoops-criticalLoops != 3 {
		t.Errorf("full runs %d loops, critical %d: the three collectors must be off", fullLoops, criticalLoops)
	}
	o := windowsLikeOptions(t)
	o.telemetry = "some"
	if err := o.validate(); err == nil {
		t.Error("an unknown --host-telemetry was taken")
	}
}

// With critical telemetry the computer is one application and its parts are
// the components; a warning about a part is about the computer.
func TestCriticalTelemetryMakesOneComputer(t *testing.T) {
	o := windowsLikeOptions(t)
	o.units, o.logMetrics, o.telemetry = nil, false, telemetryCritical
	o.platform.programs = func() []servicetable.Program { return []servicetable.Program{{Name: "erp.exe"}} }
	o.platform.describe = func() computer {
		return computer{model: "Maker Book 5", memory: "16 GB", system: "Windows 11 Pro 24H2", version: "10.0.26100"}
	}
	if err := o.validate(); err != nil {
		t.Fatal(err)
	}
	rt, err := buildHost(o, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	seen := &frames{}
	rt.pusher.SetObserver(seen)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, run := range rt.runnables {
		go func() { _ = run(ctx) }()
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		warnings, apps := seen.events(), rt.pusher.Apps()
		if len(warnings) > 0 && len(apps) == 1 && len(apps[0].Status.Objects) == 7 {
			a, e := apps[0], warnings[0]
			if a.Name != "desktop-ab12" || a.Spec.Descriptor.Version != "10.0.26100" ||
				a.Spec.Descriptor.Description != "Maker Book 5 · 16 GB · Windows 11 Pro 24H2" {
				t.Errorf("app = %s %+v", a.Name, a.Spec.Descriptor)
			}
			// The nearly full volume makes the computer not ready, and says so.
			if c := a.Status.Conditions[0]; a.Status.ComponentsReady != "6/7" || string(c.Status) != "False" ||
				!strings.HasPrefix(c.Message, "checked ") || !strings.Contains(c.Message, "serious: 1 (volume C: has 4.0 GB free") {
				t.Errorf("status = %s %+v", a.Status.ComponentsReady, c)
			}
			if e.InvolvedObject.Name != "desktop-ab12" || !strings.HasPrefix(e.Message, "volume-c: volume C: has 4.0 GB free") {
				t.Errorf("warning on %s: %s", e.InvolvedObject.Name, e.Message)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d warnings, %d apps %+v", len(warnings), len(apps), apps)
		}
	}
}
