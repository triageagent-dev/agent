// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"sync"

	corev1 "k8s.io/api/core/v1"

	"github.com/triageagent-dev/agent/push"
)

// frames keeps the warnings a pusher queues.
type frames struct {
	mu   sync.Mutex
	list []*corev1.Event
}

func (f *frames) events() []*corev1.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*corev1.Event(nil), f.list...)
}

// Observe implements push.Observer.
func (f *frames) Observe(_ string, fr *push.Frame) {
	if fr.K8sEvent == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.list = append(f.list, fr.K8sEvent.Event)
}
