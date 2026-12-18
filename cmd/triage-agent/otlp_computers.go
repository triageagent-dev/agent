// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/fleet"
	"github.com/triageagent-dev/agent/metricset"
)

const (
	// computersEvery is how often a replica reads the computers its
	// receiver holds and tells the others what is new.
	computersEvery = 5 * time.Second
	// computersAll is how often it tells them every computer it knows, so a
	// replica that missed a message, or started with nothing, catches up.
	computersAll = 2 * time.Minute
	// computersPerFrame bounds one message.
	computersPerFrame = 500
)

// computersMesh is the part of the replica mesh the computers travel on.
type computersMesh interface {
	SetApplyComputers(func([]byte))
	PublishComputers([]byte) bool
	// OutboundPeers are the replicas a publish reaches now.
	OutboundPeers() []string
}

// computerKeeper runs on every replica, leader or not. A receiver forgets a
// laptop three minutes after its last report, and only the leader lists
// applications, so without it a replica that becomes leader, or one a rollout
// just started, would know none of the laptops that are shut. Each replica
// reads the reports its hub holds (its own receiver's and, through the
// gossip of sources, the others') into its own table and passes what it
// learned on, so every replica holds the same computers.
type computerKeeper struct {
	hub   otlpAppHub
	table *fleet.Table
	mesh  computersMesh // nil with one replica
	log   logr.Logger

	sent, sentAll time.Time
	peers         []string
}

func (k *computerKeeper) NeedLeaderElection() bool { return false }

func (k *computerKeeper) observe() {
	for _, target := range k.hub.Targets(metricset.RoleEBPF) {
		if set, err := k.hub.Set(metricset.RoleEBPF, target); err == nil {
			k.table.Observe(fleet.ReportsOf(set))
		}
	}
}

// publish sends reports in bounded messages and says whether all went out.
func (k *computerKeeper) publish(reports map[string]fleet.Report) bool {
	keys := make([]string, 0, len(reports))
	for ns := range reports {
		keys = append(keys, ns)
	}
	slices.Sort(keys)
	ok := true
	for chunk := range slices.Chunk(keys, computersPerFrame) {
		part := make(map[string]fleet.Report, len(chunk))
		for _, ns := range chunk {
			part[ns] = reports[ns]
		}
		b, err := json.Marshal(part)
		if err != nil {
			k.log.Error(err, "computers: encode for the other replicas")
			return false
		}
		if !k.mesh.PublishComputers(b) {
			ok = false
		}
	}
	return ok
}

// apply takes what another replica learned.
func (k *computerKeeper) apply(b []byte) {
	var reports map[string]fleet.Report
	if err := json.Unmarshal(b, &reports); err != nil {
		k.log.V(1).Info("computers: a replica's message is not read", "error", err.Error())
		return
	}
	k.table.Observe(reports)
}

func (k *computerKeeper) Start(ctx context.Context) error {
	if k.mesh != nil {
		k.mesh.SetApplyComputers(k.apply)
	}
	tick := time.NewTicker(computersEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = k.table.Save()
			return nil
		case now := <-tick.C:
			k.round(now)
		}
	}
}

// round is one turn: read the hub, save, and tell the other replicas.
func (k *computerKeeper) round(now time.Time) {
	k.observe()
	_ = k.table.Save()
	if k.mesh == nil {
		return
	}
	// A new peer, or the time for it: everything; otherwise what is new.
	since := k.sent
	// Only the replicas a publish reaches count: one that was accepted but
	// not yet dialed back would be marked told and hear nothing.
	cur := k.mesh.OutboundPeers()
	all := !slices.Equal(cur, k.peers) || now.Sub(k.sentAll) >= computersAll
	if all {
		since = time.Time{}
	}
	reports := k.table.Since(since)
	if len(reports) == 0 || len(cur) == 0 {
		k.peers = cur
		return
	}
	if k.publish(reports) {
		k.sent, k.peers = now, cur
		if all {
			k.sentAll = now
		}
	}
}
