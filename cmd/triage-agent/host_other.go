// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package main

import (
	"context"

	ctrl "sigs.k8s.io/controller-runtime"
)

// defaultHostJoinStateDir is where a host keeps its join identity unless
// --join-state-dir says otherwise; the systemd unit grants write access to it.
var defaultHostJoinStateDir = "/var/lib/triage-agent/join"

// hostContext ends on SIGINT or SIGTERM.
func hostContext() (context.Context, func(code int)) {
	return ctrl.SetupSignalHandler(), func(int) {}
}
