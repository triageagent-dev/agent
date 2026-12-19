// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/fleet"
	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/otlpreceiver"
	"github.com/triageagent-dev/agent/push"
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
	// computersSave is how often the leader writes the computers that
	// changed to the cluster.
	computersSave = 30 * time.Second
	// computersWait is how long a replica that hears from no other waits
	// before it counts as ready: the others may all be gone.
	computersWait = 45 * time.Second
)

// computersMsg is what one replica tells another. All marks a telling of
// every computer the sender knows, Last its final message: a replica that
// has taken one whole telling knows what the others know.
type computersMsg struct {
	All       bool                    `json:"all,omitempty"`
	Last      bool                    `json:"last,omitempty"`
	Computers map[string]fleet.Report `json:"computers"`
	// Findings are warnings of computers that the replica which received
	// them hands to the others: the one that leads sends them to the core.
	Findings []otlpreceiver.Finding `json:"findings,omitempty"`
}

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
	// store keeps the computers in the cluster (nil keeps them nowhere);
	// elected closes when this replica leads, and only the leader writes.
	store   *computerStore
	elected <-chan struct{}
	saved   time.Time
	// sendEvent sends a computer's warning to the core; nil sends none.
	sendEvent func(namespace string, e push.HostEvent) bool

	sent, sentAll time.Time
	peers         []string

	// heard is set once a whole telling of another replica has been taken;
	// started is when this one began.
	heard   atomic.Bool
	started atomic.Int64
	now     func() time.Time
}

func (k *computerKeeper) clock() time.Time {
	if k.now != nil {
		return k.now()
	}
	return time.Now()
}

// Ready is the readiness check of a replica: nil once it holds the
// computers the other replicas hold. Until then a rollout must not go on to
// stop the replicas that know them, and the replica should not lead. With
// no other replica to hear from it is ready after computersWait.
func (k *computerKeeper) Ready(*http.Request) error {
	if k.mesh == nil || k.heard.Load() {
		return nil
	}
	start := k.started.Load()
	if start != 0 && k.clock().Sub(time.Unix(0, start)) >= computersWait {
		return nil
	}
	return errors.New("the computers the other replicas know are not received yet")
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
// A telling of everything goes out even when it is empty, so the replica
// that hears it knows there is nothing more to wait for.
func (k *computerKeeper) publish(reports map[string]fleet.Report, all bool) bool {
	keys := make([]string, 0, len(reports))
	for ns := range reports {
		keys = append(keys, ns)
	}
	slices.Sort(keys)
	chunks := slices.Collect(slices.Chunk(keys, computersPerFrame))
	if len(chunks) == 0 {
		chunks = [][]string{nil}
	}
	ok := true
	for i, chunk := range chunks {
		msg := computersMsg{All: all, Last: i == len(chunks)-1, Computers: make(map[string]fleet.Report, len(chunk))}
		for _, ns := range chunk {
			msg.Computers[ns] = reports[ns]
		}
		b, err := json.Marshal(msg)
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

// leads says whether this replica is the one that talks to the core.
func (k *computerKeeper) leads() bool {
	if k.elected == nil {
		return true
	}
	select {
	case <-k.elected:
		return true
	default:
		return false
	}
}

// Finding takes a computer's warning from this replica's receiver. The core
// hears it from the replica that leads: this one when it does, otherwise the
// others are told and the leader among them sends it. A finding is the
// computer's own account of what is wrong ("volume data has 2.6% free"), so
// the core's issue says that, not only that a part is not ready.
func (k *computerKeeper) Finding(f otlpreceiver.Finding) {
	k.log.V(1).Info("computers: a finding arrived", "computer", f.Host, "reason", f.Reason, "leads", k.leads())
	if k.leads() {
		k.toCore(f)
		return
	}
	if k.mesh == nil {
		return
	}
	if b, err := json.Marshal(computersMsg{Findings: []otlpreceiver.Finding{f}}); err == nil {
		k.mesh.PublishComputers(b)
	}
}

func (k *computerKeeper) toCore(f otlpreceiver.Finding) {
	if k.sendEvent == nil {
		return
	}
	name := f.Part
	if name == "" {
		name = f.Host
	}
	kind := f.Kind
	if kind == "" {
		kind = "Computer"
	}
	if !k.sendEvent(f.Namespace, push.HostEvent{Kind: kind, Name: name, Reason: f.Reason, Message: f.Message}) {
		k.log.Info("computers: a finding was not taken for the core", "computer", f.Host, "namespace", f.Namespace, "reason", f.Reason)
		return
	}
	k.log.Info("computers: a finding goes to the core", "computer", f.Host, "part", name, "reason", f.Reason)
}

// apply takes what another replica learned.
func (k *computerKeeper) apply(b []byte) {
	var msg computersMsg
	if err := json.Unmarshal(b, &msg); err != nil {
		k.log.V(1).Info("computers: a replica's message is not read", "error", err.Error())
		return
	}
	if len(msg.Findings) > 0 {
		if k.leads() {
			for _, f := range msg.Findings {
				k.toCore(f)
			}
		}
		return
	}
	k.table.Observe(msg.Computers)
	if msg.All && msg.Last && !k.heard.Swap(true) {
		k.log.Info("computers: received what another replica knows", "computers", k.table.Len())
	}
}

func (k *computerKeeper) Start(ctx context.Context) error {
	if k.mesh != nil {
		k.mesh.SetApplyComputers(k.apply)
	}
	k.started.Store(k.clock().UnixNano())
	if k.store != nil {
		lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		known, err := k.store.load(lctx)
		cancel()
		k.table.Observe(known)
		if err != nil {
			k.log.Error(err, "computers: not all of the stored ones are read")
		} else if k.store.held {
			// What the cluster holds is what the last leader knew.
			k.heard.Store(true)
		}
		k.log.Info("computers: read from the cluster", "computers", len(known))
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
			k.save(ctx, now)
		}
	}
}

// save writes the computers to the cluster when this replica leads.
func (k *computerKeeper) save(ctx context.Context, now time.Time) {
	if k.store == nil || now.Sub(k.saved) < computersSave {
		return
	}
	if !k.leads() {
		return
	}
	k.saved = now
	sctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	n, err := k.store.save(sctx, k.table.Since(time.Time{}))
	if err != nil {
		k.log.Error(err, "computers: not all are stored in the cluster")
	}
	if n > 0 {
		k.log.V(1).Info("computers: stored in the cluster", "shards", n)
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
	if len(cur) == 0 || (len(reports) == 0 && !all) {
		k.peers = cur
		return
	}
	if k.publish(reports, all) {
		k.sent, k.peers = now, cur
		if all {
			k.sentAll = now
		}
	}
}
