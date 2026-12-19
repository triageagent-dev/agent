// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/fleet"
	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/push"
	"github.com/triageagent-dev/agent/sensorstream"
)

type noHub struct{}

func (noHub) Targets(string) []string                   { return nil }
func (noHub) Set(string, string) (metricset.Set, error) { return nil, nil }
func (noHub) OTLPSources() []sensorstream.OTLPSource    { return nil }

// wire is a mesh of two replicas: what one publishes the other applies.
type wire struct {
	peer  string
	to    *wire
	apply func([]byte)
	sent  int
	down  bool
}

func (w *wire) SetApplyComputers(fn func([]byte)) { w.apply = fn }
func (w *wire) OutboundPeers() []string {
	if w.down {
		return nil
	}
	return []string{w.peer}
}
func (w *wire) PublishComputers(b []byte) bool {
	if w.down {
		return true
	}
	w.sent++
	w.to.apply(b)
	return true
}

func TestComputerKeeper_EveryReplicaHoldsTheSameComputers(t *testing.T) {
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	newKeeper := func(w *wire) *computerKeeper {
		table, _ := fleet.NewTable(fleet.TableOptions{Now: clock})
		k := &computerKeeper{hub: noHub{}, table: table, mesh: w, log: logr.Discard()}
		w.SetApplyComputers(func(b []byte) { k.apply(b) })
		return k
	}
	wa, wb := &wire{peer: "b"}, &wire{peer: "a"}
	wa.to, wb.to = wb, wa
	a, b := newKeeper(wa), newKeeper(wb)

	// Replica a's receiver heard a laptop; b's did not.
	a.table.Observe(map[string]fleet.Report{"ws~lap-1": {Host: "lap-1", At: now, Parts: []fleet.Part{{Name: "cpu", Kind: "CPU", Ready: true}}}})
	now = now.Add(computersEvery)
	a.round(now)
	b.round(now)
	if b.table.Len() != 1 {
		t.Fatalf("replica b holds %d computers after a told it, want 1", b.table.Len())
	}
	// Nothing new: nothing is sent again until the full round is due.
	before := wa.sent
	now = now.Add(computersEvery)
	a.round(now)
	if wa.sent != before {
		t.Fatalf("a sent %d messages with nothing new", wa.sent-before)
	}
	// A replica that starts with nothing (a rollout) learns the laptop that
	// is shut from the one that knows it, at the first round that sees it.
	wc := &wire{peer: "a"}
	c := newKeeper(wc)
	c.now = clock
	c.started.Store(now.UnixNano())
	if c.Ready(nil) == nil {
		t.Fatal("a replica that has heard from no other is ready at once")
	}
	wa.to, wa.peer = wc, "c"
	now = now.Add(computersEvery)
	a.round(now)
	if err := c.Ready(nil); err != nil {
		t.Fatalf("after a whole telling the replica is not ready: %v", err)
	}
	// One that never hears from another is ready after the wait.
	lone := newKeeper(&wire{peer: "x", down: true})
	lone.now = clock
	lone.started.Store(now.UnixNano())
	now = now.Add(computersWait)
	if err := lone.Ready(nil); err != nil {
		t.Fatalf("a replica alone is not ready after the wait: %v", err)
	}
	now = now.Add(-computersWait)
	if c.table.Len() != 1 {
		t.Fatalf("the new replica holds %d computers, want 1", c.table.Len())
	}
	// And it lists it as silent, with what it said last.
	now = now.Add(time.Hour)
	var link string
	for _, ev := range c.table.Parts() {
		if ev.Name == fleet.PartLink {
			link = ev.Note
		}
	}
	if link == "" || link[:7] != "no word" {
		t.Fatalf("check-in on the new replica reads %q", link)
	}
}

// A receiver that starts with nothing takes the computers the core holds,
// keeps a newer report of its own, and is ready once the core has told all.
func TestKeeperTakesTheComputersTheCoreHolds(t *testing.T) {
	table, _ := fleet.NewTable(fleet.TableOptions{})
	k := &computerKeeper{hub: noHub{}, table: table, log: logr.Discard()}
	at := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	table.Observe(map[string]fleet.Report{"lap-live": {Host: "lap-live", At: at.Add(time.Hour)}})
	k.FromCore("ws", []push.ComputerState{
		{Host: "lap-shut", Description: "ThinkPad", At: at, Parts: []push.ComputerStatePart{{Name: "volume-c", Kind: "Volume", Note: "3.1 GB free"}}},
		{Host: "lap-live", At: at},
	}, false)
	if k.heard.Load() {
		t.Fatal("ready before the core's last frame")
	}
	k.FromCore("ws", nil, true)
	if !k.heard.Load() {
		t.Fatal("not ready after the core's last frame")
	}
	all := table.Since(time.Time{})
	shut, live := all["lap-shut"], all["lap-live"]
	if len(all) != 2 || shut.Description != "ThinkPad" || len(shut.Parts) != 1 || shut.Parts[0].Note != "3.1 GB free" || shut.Parts[0].Ready {
		t.Fatalf("computers = %+v", all)
	}
	if !live.At.Equal(at.Add(time.Hour)) {
		t.Errorf("the core's older report replaced a newer one: %v", live.At)
	}
}
