// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/tls"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc/credentials"

	"github.com/triageagent-dev/agent/fleet"
	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/otlpreceiver"
	"github.com/triageagent-dev/agent/push"
	"github.com/triageagent-dev/agent/sensorstream"
)

type partsSource []push.AppEvent

func (s partsSource) Watch(ctx context.Context, emit func(push.AppEvent)) error {
	for _, e := range s {
		emit(e)
	}
	<-ctx.Done()
	return nil
}

// A computer's spot exports its parts over OTLP to the agent's own OTLP
// receiver, as a stock Collector exports its metrics, and the agent lists the
// computer as one application with those parts. A computer that stops
// reporting stays listed with the last it said, past the minutes the
// receiver holds a metric for.
func TestOTLPRole_AComputerReportsItsPartsOverOTLP(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := writeCert(t, dir)
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	hub := sensorstream.NewHub(sensorstream.HubOptions{
		TLS: credentials.NewTLS(sensorstream.ServerTLS(pair)), PinnedPeer: pair.Certificate[0],
		SourceFilter: otlpreceiver.ScopeFilter(func(string) bool { return true }, nil), Log: logr.Discard(),
	})
	hubLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = hub.Serve(ctx, hubLis) }()

	buf := sensorstream.NewSourceBuffer(otlpQueuePoints)
	recv, err := newOTLPSensorReceiver(otlpSensorFlags{listen: "127.0.0.1:0", insecure: true}, buf.Put)
	if err != nil {
		t.Fatal(err)
	}
	otlpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = recv.Serve(ctx, otlpLis) }()
	go func() {
		_ = sensorstream.RunClient(ctx, sensorstream.ClientOptions{
			Addr: net.JoinHostPort("127.0.0.1", portOf(hubLis)), CAFile: certFile,
			ClientCertFile: certFile, ClientKeyFile: keyFile,
			Node: "otlp-pod-a", Pod: "otlp-pod-a", Version: "test",
			Feed: buf, Tick: 30 * time.Millisecond, Log: logr.Discard(),
		})
	}()

	// The computer: its spot in host mode with --export-otlp-endpoint.
	o := hostOptions{cluster: "dens-mac", export: exportFlags{endpoint: otlpLis.Addr().String(), insecure: true}}
	exp, err := o.otlpExporter(logr.Discard())
	if err != nil || exp == nil {
		t.Fatalf("exporter: %v", err)
	}
	fed := make(chan struct{}, 4)
	go func() {
		_ = exp.Tap(partsSource{
			{Name: "cpu", Kind: "CPU", Ready: true, Note: "17% of 8 cores in use", Description: "MacBook Pro · 16 GB", Version: "14.4"},
			{Name: "volume-root", Kind: "Volume", Ready: false, Note: "3% free (15 GB of 494 GB)", Description: "MacBook Pro · 16 GB", Version: "14.4"},
			{Name: "system", Kind: "System", Ready: true, Note: "shut down at 2026-12-18 18:02 UTC", Description: "MacBook Pro · 16 GB", Version: "14.4"},
		}).Watch(ctx, func(push.AppEvent) { fed <- struct{}{} })
	}()
	for range 3 {
		<-fed
	}
	if err := exp.Report(ctx); err != nil {
		t.Fatalf("report: %v", err)
	}
	if !exp.Send(push.HostEvent{Kind: "Volume", Name: "volume-root", Reason: "VolumeAlmostFull", Message: "3% free"}) {
		t.Fatal("the finding was not taken")
	}

	now := time.Now()
	table, err := fleet.NewTable(fleet.TableOptions{StatePath: filepath.Join(dir, "computers.json"), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	apps := otlpApps{hub: hub, computers: table}
	var got map[otlpAppKey]push.AppEvent
	for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if got = apps.current(); len(got) == 4 {
			break
		}
	}
	if len(got) != 4 {
		t.Fatalf("the agent lists %d workloads, want the 3 parts and the check-in: %+v", len(got), got)
	}
	want := push.AppEvent{Name: "volume-root", Kind: "Volume", Ready: false, Note: "3% free (15 GB of 494 GB)",
		Namespace: "dens-mac", Group: "dens-mac", Domain: "computer", Description: "MacBook Pro · 16 GB", Version: "14.4"}
	if v := got[otlpAppKey{"Volume", "dens-mac", "volume-root"}]; v != want {
		t.Fatalf("volume = %+v\nwant     %+v", v, want)
	}
	if l := got[otlpAppKey{fleet.LinkKind, "dens-mac", fleet.PartLink}]; !l.Ready || l.Note != "reports every 5m0s" {
		t.Fatalf("check-in part = %+v", l)
	}
	// The finding is counted with the computer's log records.
	var warns float64
	for _, target := range hub.Targets(metricset.RoleLogExporter) {
		if set, err := hub.Set(metricset.RoleLogExporter, target); err == nil {
			if m := set.Get("log.warns"); m != nil {
				for _, p := range m.Points {
					warns += p.Value
				}
			}
		}
	}
	if warns != 1 {
		t.Fatalf("the receiver counted %v warnings of the computer, want 1", warns)
	}

	// The laptop is shut: an hour later the receiver holds nothing of it,
	// and it is still a computer, saying how it left.
	now = now.Add(time.Hour)
	silent := otlpApps{hub: &fakeAppHub{}, computers: table}.current()
	if s := silent[otlpAppKey{"System", "dens-mac", "system"}]; s.Note != "shut down at 2026-12-18 18:02 UTC" {
		t.Fatalf("after an hour of silence the system part = %+v (of %d)", s, len(silent))
	}
	if l := silent[otlpAppKey{fleet.LinkKind, "dens-mac", fleet.PartLink}]; len(l.Note) < 13 || l.Note[:13] != "no word since" {
		t.Fatalf("after an hour of silence the check-in part = %+v", l)
	}
	// A restart of the agent: the computers are read from the state file.
	again, err := fleet.NewTable(fleet.TableOptions{StatePath: filepath.Join(dir, "computers.json"), Now: func() time.Time { return now }})
	if err != nil || again.Len() != 1 {
		t.Fatalf("after a restart the agent knows %d computers (%v), want 1", again.Len(), err)
	}
	// After the retention it is forgotten.
	now = now.Add(25 * 24 * time.Hour)
	if left := (otlpApps{hub: &fakeAppHub{}, computers: table}).current(); len(left) != 0 {
		t.Fatalf("after the retention %d workloads are left", len(left))
	}
}
