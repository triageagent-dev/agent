// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package nodeexporter

import (
	"fmt"
	"os/exec"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// psMaxAge is how long one run of ps answers for, so a collect of many
// services starts it once.
const psMaxAge = 5 * time.Second

var ps struct {
	mu    sync.Mutex
	at    time.Time
	stats map[uint32]ProcessStats
}

// ReadProcess reads one process by id.
func ReadProcess(pid uint32) (ProcessStats, error) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if time.Since(ps.at) > psMaxAge {
		out, err := exec.Command("/bin/ps", "-axo", "pid=,rss=,time=").Output()
		if err != nil {
			return ProcessStats{}, fmt.Errorf("ps: %w", err)
		}
		ps.stats, ps.at = parsePS(string(out)), time.Now()
	}
	s, ok := ps.stats[pid]
	if !ok {
		return ProcessStats{}, fmt.Errorf("no process %d", pid)
	}
	return s, nil
}

// TotalMemoryBytes is the computer's physical memory, 0 when unknown.
func TotalMemoryBytes() uint64 {
	v, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return 0
	}
	return v
}
