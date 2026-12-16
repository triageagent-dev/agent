// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// HostEvent is a warning a host agent raises itself, about one of its
// applications (docs/adr/0024-host-health-windows-macos.md). It travels as the
// k8s_event frame a cluster's Warning events use, so the core reads it with
// no change.
type HostEvent struct {
	// Kind and Name are the object the warning is about; Name is the
	// application's name.
	Kind, Name string
	// Reason is the event type, in the CamelCase of Kubernetes reasons.
	Reason, Message string
}

// HostLink numbers the connection a warning queued now would leave on, and
// reports whether there is one. A standalone agent has no core: its own UI
// observes, so there is always one.
func (p *Pusher) HostLink() (connection uint64, up bool) {
	if p == nil {
		return 0, false
	}
	if p.opts.Endpoint == "" {
		return 0, true
	}
	return p.epoch.Load(), p.live.Load()
}

// SendHostEvent queues one warning on a host Pusher and reports whether it
// was taken. Without a connection nothing is taken: the queues are emptied on
// every reconnect, so a warning queued while away would be lost. Taken is not
// delivered; the caller compares HostLink later.
func (p *Pusher) SendHostEvent(e HostEvent) bool {
	if p == nil || !p.host || e.Name == "" || e.Reason == "" {
		return false
	}
	if _, up := p.HostLink(); !up {
		return false
	}
	ns := p.hostAppNamespace()
	now := metav1.NewTime(p.opts.now())
	ok := p.enqueueOK(newK8sEvent(p.opts.ClusterName, &corev1.Event{
		ObjectMeta:          metav1.ObjectMeta{Name: fmt.Sprintf("%s.%x", e.Name, now.UnixNano()), Namespace: ns},
		InvolvedObject:      corev1.ObjectReference{Kind: e.Kind, Namespace: ns, Name: e.Name},
		Type:                corev1.EventTypeWarning,
		Reason:              e.Reason,
		Message:             e.Message,
		FirstTimestamp:      now,
		LastTimestamp:       now,
		Count:               1,
		ReportingController: "triage-spot",
	}))
	return ok || p.opts.Endpoint == ""
}
