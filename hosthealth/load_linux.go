// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"errors"
	"os"
	"runtime"
	"time"
)

// userHZ is the unit of /proc/stat: 100 on every Linux the agent runs on.
const userHZ = 100

// readLoad reads /proc. note is told what could not be read.
func readLoad(note func(string, error)) *Load {
	l := &Load{Cores: runtime.NumCPU()}
	read := func(part, path string) string {
		b, err := os.ReadFile(path)
		note(part, err)
		return string(b)
	}
	if v, ok := procStatBusy(read("processor load", "/proc/stat"), userHZ); ok {
		l.CPUSeconds = &v
	}
	if total, used, ok := procMeminfo(read("memory in use", "/proc/meminfo")); ok {
		l.MemoryTotal, l.MemoryUsed = &total, &used
	}
	if in, out, ok := procNetDev(read("network counters", "/proc/net/dev")); ok {
		l.NetIn, l.NetOut = &in, &out
	} else {
		note("network counters", errors.New("no adapter"))
	}
	return l
}

// bootTime reads when the kernel started.
func bootTime(note func(string, error)) *time.Time {
	b, err := os.ReadFile("/proc/stat")
	note("start time", err)
	if t, ok := procStatBoot(string(b)); ok {
		return &t
	}
	return nil
}
