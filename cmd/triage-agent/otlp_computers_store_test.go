// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/triageagent-dev/agent/fleet"
)

func TestComputerStore_TheComputersOutliveEveryReplica(t *testing.T) {
	ctx := context.Background()
	client := fake.NewClientset()
	for i := range 2 {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "triage", Name: fmt.Sprintf("agent-computers-%d", i)}}
		if _, err := client.CoreV1().ConfigMaps("triage").Create(ctx, cm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	at := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	all := map[string]fleet.Report{}
	for i := range 50 {
		ns := fmt.Sprintf("ws~lap-%d", i)
		all[ns] = fleet.Report{Host: fmt.Sprintf("lap-%d", i), At: at, Parts: []fleet.Part{{Name: "system", Kind: "System", Ready: true, Note: "shut down at 18:02"}}}
	}
	first := &computerStore{client: client, ns: "triage", prefix: "agent-computers", shards: 2}
	if _, err := first.load(ctx); err != nil {
		t.Fatalf("load of empty shards: %v", err)
	}
	if n, err := first.save(ctx, all); err != nil || n != 2 {
		t.Fatalf("first save wrote %d shards, err %v; want 2", n, err)
	}
	// Nothing changed: nothing is written.
	if n, _ := first.save(ctx, all); n != 0 {
		t.Fatalf("a save with nothing new wrote %d shards", n)
	}
	// One computer reports again: one shard is rewritten.
	r := all["ws~lap-7"]
	r.At = at.Add(time.Hour)
	all["ws~lap-7"] = r
	if n, _ := first.save(ctx, all); n != 1 {
		t.Fatalf("one changed computer rewrote %d shards, want 1", n)
	}
	// Every replica is gone; a new one reads them all back.
	second := &computerStore{client: client, ns: "triage", prefix: "agent-computers", shards: 2}
	got, err := second.load(ctx)
	if err != nil || len(got) != 50 {
		t.Fatalf("read back %d computers, err %v; want 50", len(got), err)
	}
	if !got["ws~lap-7"].At.Equal(at.Add(time.Hour)) || got["ws~lap-3"].Parts[0].Note != "shut down at 18:02" {
		t.Fatalf("read back %+v", got["ws~lap-7"])
	}
	// And writes nothing while nothing changed since.
	if n, _ := second.save(ctx, got); n != 0 {
		t.Fatalf("the new replica rewrote %d shards with nothing new", n)
	}
	// A missing shard is reported, the others still load.
	third := &computerStore{client: client, ns: "triage", prefix: "agent-computers", shards: 3}
	if got, err := third.load(ctx); err == nil || len(got) != 50 {
		t.Fatalf("with a missing shard: %d computers, err %v", len(got), err)
	}
}
