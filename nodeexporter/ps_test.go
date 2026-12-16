// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package nodeexporter

import (
	"maps"
	"testing"
)

func TestParsePS(t *testing.T) {
	got := parsePS("    1   2048   1:02.50\n   22    100 1:00:01.00\nbad line\n")
	want := map[uint32]ProcessStats{
		1:  {WorkingSetBytes: 2048 * 1024, CPUMicros: 62_500_000},
		22: {WorkingSetBytes: 100 * 1024, CPUMicros: 3_601_000_000},
	}
	if !maps.Equal(got, want) {
		t.Fatalf("ps = %v", got)
	}
}
