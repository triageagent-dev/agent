// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package nodeexporter

import (
	"strconv"
	"strings"
)

// parsePS reads `ps -o pid=,rss=,time=`: resident size in KiB and CPU time as
// [hours:]minutes:seconds.
func parsePS(out string) map[uint32]ProcessStats {
	stats := map[uint32]ProcessStats{}
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			continue
		}
		pid, err1 := strconv.ParseUint(f[0], 10, 32)
		rss, err2 := strconv.ParseUint(f[1], 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		var seconds float64
		ok := true
		for _, part := range strings.Split(f[2], ":") {
			v, err := strconv.ParseFloat(part, 64)
			ok = ok && err == nil
			seconds = seconds*60 + v
		}
		if ok {
			stats[uint32(pid)] = ProcessStats{WorkingSetBytes: rss * 1024, CPUMicros: uint64(seconds * 1e6)}
		}
	}
	return stats
}
