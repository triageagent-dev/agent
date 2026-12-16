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
	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/push"
	"github.com/triageagent-dev/agent/sensorstream"
)

// The Windows platform with its system calls replaced, so what host mode does
// with them is tested on any machine.

type fixedRole struct{}

func (fixedRole) Collect(context.Context) ([]*metricspb.ResourceMetrics, error) { return nil, nil }

func windowsLikePlatform() hostPlatform {
	full := 8.0
	return hostPlatform{
		services: func(context.Context) (hostunits.Bus, error) { return noUnits{}, nil },
		use:      func(hostOptions, func() []string) sensorstream.RoleSource { return fixedRole{} },
		health: &platformHealth{collect: func(context.Context) (hosthealth.Snapshot, error) {
			size := 100.0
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
	ho := healthOptions(o, pusher, logr.Discard())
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
