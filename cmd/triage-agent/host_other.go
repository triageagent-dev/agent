// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package main

import (
	"context"
	"time"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/hostunits"

	ctrl "sigs.k8s.io/controller-runtime"
)

// defaultHostJoinStateDir is where a host keeps its join identity unless
// --join-state-dir says otherwise; the systemd unit grants write access to it.
var defaultHostJoinStateDir = "/var/lib/triage-agent/join"

// hostContext ends on SIGINT or SIGTERM.
func hostContext() (context.Context, func(code int)) {
	return ctrl.SetupSignalHandler(), func(int) {}
}

// howStopped asks systemd whether the system is going down. Without systemd
// (macOS) a stop is not explained.
func howStopped() string {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	switch state, err := hostunits.SystemState(ctx); {
	case err != nil || state == "":
		return hosthealth.LeftUnknown
	case state == "stopping":
		return hosthealth.LeftShutdown
	default:
		return hosthealth.LeftStopped
	}
}
