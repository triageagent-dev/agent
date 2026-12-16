// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/hostunits"
	"github.com/triageagent-dev/agent/nodeexporter"
	"github.com/triageagent-dev/agent/sensorstream"
	"github.com/triageagent-dev/agent/servicetable"
)

// newHostPlatform is macOS (ADR-0024): installed launchd daemons, their
// processes for USE, and hardware health.
func newHostPlatform() hostPlatform {
	table := servicetable.New()
	return hostPlatform{
		services: func(context.Context) (hostunits.Bus, error) { return table, nil },
		poll:     time.Minute,
		use: func(o hostOptions, units func() []string) sensorstream.RoleSource {
			return nodeexporter.NewProcesses(nodeexporter.ProcessOptions{
				NodeName: o.cluster, Namespace: o.namespace,
				PIDs:          func() map[string]uint32 { return table.PIDs(units()) },
				Read:          nodeexporter.ReadProcess,
				MemTotalBytes: nodeexporter.TotalMemoryBytes(),
				Cores:         runtime.NumCPU(),
			})
		},
		health:       &platformHealth{collect: hosthealth.Native, service: table.App},
		joinStateDir: filepath.Join(macStateDir(), "join"),
		noJournal:    true,
		// A Mac's name has capitals, and the core joins lowercase names.
		foldNames:            true,
		namespaceFromCluster: true,
	}
}

// macStateDir is the agent's folder for a daemon run by root, and the
// person's own when it is tried without.
func macStateDir() string {
	if os.Geteuid() != 0 {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, "Library", "Application Support", "triage-spot")
		}
	}
	return "/Library/Application Support/triage-spot"
}
