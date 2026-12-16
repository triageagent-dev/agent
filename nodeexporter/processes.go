// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package nodeexporter

import (
	"context"
	"maps"
	"slices"

	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"

	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/usemetrics"
)

// Host mode USE where there are no cgroups (Windows, ADR-0024): one process
// per service, read by its id.

// ProcessStats is what one process uses.
type ProcessStats struct {
	// WorkingSetBytes is the memory resident now; CPUMicros the CPU time
	// since the process started.
	WorkingSetBytes, CPUMicros uint64
}

// ProcessOptions configures a ProcessExporter.
type ProcessOptions struct {
	NodeName, Namespace string
	// PIDs returns the process of each service to report, by service name.
	PIDs func() map[string]uint32
	// Read reads one process.
	Read func(pid uint32) (ProcessStats, error)
	// MemTotalBytes and Cores are the computer's capacity; zero memory is
	// left out.
	MemTotalBytes uint64
	Cores         int
}

// ProcessExporter implements sensorstream.RoleSource.
type ProcessExporter struct{ opts ProcessOptions }

// NewProcesses returns a ProcessExporter.
func NewProcesses(o ProcessOptions) *ProcessExporter { return &ProcessExporter{opts: o} }

// Collect reads every service's process. One that cannot be read (it ended,
// or Windows protects it) is skipped.
func (e *ProcessExporter) Collect(context.Context) ([]*metricspb.ResourceMetrics, error) {
	pids := e.opts.PIDs()
	b := metricset.NewBuilder("k8s.node.name", e.opts.NodeName)
	for _, name := range slices.Sorted(maps.Keys(pids)) {
		s, err := e.opts.Read(pids[name])
		if err != nil {
			continue
		}
		lbl := metricset.KV(usemetrics.LabelNamespace, e.opts.Namespace,
			usemetrics.LabelService, name, usemetrics.LabelPod, name)
		b.Gauge(usemetrics.MetricMemBytes, lbl, float64(s.WorkingSetBytes))
		b.Counter(usemetrics.MetricCPUUsageUsecTotal, lbl, float64(s.CPUMicros))
		if e.opts.MemTotalBytes > 0 {
			b.Gauge(usemetrics.MetricMemNodeTotalBytes, lbl, float64(e.opts.MemTotalBytes))
		}
		b.Gauge(usemetrics.MetricCPUNodeCores, lbl, float64(e.opts.Cores))
	}
	return b.ResourceMetrics(), nil
}
