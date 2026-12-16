// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package nodeexporter

import (
	"context"
	"errors"
	"testing"

	"github.com/triageagent-dev/agent/metricset"
	"github.com/triageagent-dev/agent/usemetrics"
)

func TestProcessExporter(t *testing.T) {
	e := NewProcesses(ProcessOptions{
		NodeName: "laptop", Namespace: "laptop", MemTotalBytes: 16e9, Cores: 8,
		PIDs: func() map[string]uint32 { return map[string]uint32{"a": 1, "gone": 2} },
		Read: func(pid uint32) (ProcessStats, error) {
			if pid == 2 {
				return ProcessStats{}, errors.New("ended")
			}
			return ProcessStats{WorkingSetBytes: 100, CPUMicros: 200}, nil
		},
	})
	rms, err := e.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	set := metricset.FromOTLP(rms)
	for name, want := range map[string]float64{
		usemetrics.MetricMemBytes: 100, usemetrics.MetricCPUUsageUsecTotal: 200,
		usemetrics.MetricMemNodeTotalBytes: 16e9, usemetrics.MetricCPUNodeCores: 8,
	} {
		m := set.Get(name)
		if m == nil || len(m.Points) != 1 || m.Points[0].Value != want {
			t.Errorf("%s = %+v, want one point of %v", name, m, want)
		}
	}
}
