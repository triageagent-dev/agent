// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"

	"github.com/triageagent-dev/agent/hosthealth"
)

// newHostPlatform is Linux: systemd units, cgroups and journald as before
// (the zero values), and hardware health (ADR-0024).
func newHostPlatform() hostPlatform {
	return hostPlatform{health: &platformHealth{
		collect: hosthealth.Native,
		// A journal event names the unit; the application is named without
		// its suffix.
		service: func(unit string) (string, bool) {
			app, ok := strings.CutSuffix(unit, ".service")
			return app, ok
		},
	}}
}
