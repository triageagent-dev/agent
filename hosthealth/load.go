// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Load is how busy the computer is. The processor and the network are
// counters that only grow while the computer runs, so two readings say what
// happened between them; a nil number is one the system did not give.
type Load struct {
	// CPUSeconds is the processor time used on all cores together.
	CPUSeconds *float64 `json:"cpuSeconds"`
	Cores      int      `json:"cores"`
	// MemoryTotal and MemoryUsed are bytes; used is what programs hold and
	// the system cannot hand out without taking it from one.
	MemoryTotal *float64 `json:"memoryTotal"`
	MemoryUsed  *float64 `json:"memoryUsed"`
	// NetIn and NetOut are the bytes received and sent on the computer's own
	// network adapters, not on the loopback.
	NetIn  *float64 `json:"netIn"`
	NetOut *float64 `json:"netOut"`
}

// Usage is the load between two readings.
type Usage struct {
	// Over is the time the processor and network numbers are an average of.
	Over time.Duration
	// CPUPct is the share of all cores in use, 0 to 100.
	CPUPct *float64
	Cores  int
	// MemoryPct is the share of memory in use at the reading.
	MemoryPct   *float64
	MemoryTotal *float64
	// InRate and OutRate are bytes a second; In and Out the bytes themselves.
	InRate, OutRate *float64
	In, Out         float64
}

// usageMin is the least time between two readings an average is made of: a
// reading a fault asked for can follow another closely.
const usageMin = 30 * time.Second

// usageOf is the load at a reading and, with the reading before it, between
// the two. A counter that went back is a computer that restarted: it has no
// average this time.
func usageOf(prev, cur *Load, over time.Duration) *Usage {
	if cur == nil {
		return nil
	}
	u := &Usage{Cores: cur.Cores, MemoryTotal: cur.MemoryTotal}
	if cur.MemoryTotal != nil && cur.MemoryUsed != nil && *cur.MemoryTotal > 0 {
		u.MemoryPct = ptr(clamp(100 * *cur.MemoryUsed / *cur.MemoryTotal))
	}
	if prev == nil || over < usageMin {
		return u
	}
	u.Over = over
	grown := func(a, b *float64) (float64, bool) {
		if a == nil || b == nil || *b < *a {
			return 0, false
		}
		return *b - *a, true
	}
	if d, ok := grown(prev.CPUSeconds, cur.CPUSeconds); ok && cur.Cores > 0 {
		u.CPUPct = ptr(clamp(100 * d / (over.Seconds() * float64(cur.Cores))))
	}
	if d, ok := grown(prev.NetIn, cur.NetIn); ok {
		u.In, u.InRate = d, ptr(d/over.Seconds())
	}
	if d, ok := grown(prev.NetOut, cur.NetOut); ok {
		u.Out, u.OutRate = d, ptr(d/over.Seconds())
	}
	return u
}

func ptr(v float64) *float64 { return &v }

func clamp(pct float64) float64 { return max(0, min(100, pct)) }

// bytesText is a size as a person reads it.
func bytesText(b float64) string {
	switch {
	case b >= 1e9:
		return fmt.Sprintf("%.1f GB", b/1e9)
	case b >= 1e6:
		return fmt.Sprintf("%.1f MB", b/1e6)
	case b >= 1e3:
		return fmt.Sprintf("%.0f kB", b/1e3)
	}
	return fmt.Sprintf("%.0f B", b)
}

func overText(d time.Duration) string {
	if d < 90*time.Second {
		return fmt.Sprintf("the last %d s", int(d.Seconds()+0.5))
	}
	return fmt.Sprintf("the last %d min", int(d.Minutes()+0.5))
}

// cpuNote, memoryNote and networkNote are what the computer's page says of
// each; empty when there is nothing to say yet.
func (u *Usage) cpuNote() string {
	if u == nil || u.CPUPct == nil {
		return ""
	}
	return fmt.Sprintf("%.0f%% of %d cores in use, on average over %s", *u.CPUPct, u.Cores, overText(u.Over))
}

func (u *Usage) memoryNote() string {
	if u == nil || u.MemoryPct == nil {
		return ""
	}
	return fmt.Sprintf("%.0f%% of %s in use", *u.MemoryPct, bytesText(*u.MemoryTotal))
}

func (u *Usage) networkNote() string {
	if u == nil || u.InRate == nil || u.OutRate == nil {
		return ""
	}
	return fmt.Sprintf("received %s/s and sent %s/s on average over %s (%s in, %s out)",
		bytesText(*u.InRate), bytesText(*u.OutRate), overText(u.Over), bytesText(u.In), bytesText(u.Out))
}

// The parsers below read what Linux and macOS print; they have no build tag
// so they are tested on any machine.

// procStatBusy is the processor time used, in seconds, from the first line
// of /proc/stat: everything but idle and waiting for a disk.
func procStatBusy(stat string, ticksPerSecond float64) (float64, bool) {
	line, _, _ := strings.Cut(stat, "\n")
	f := strings.Fields(line)
	if len(f) < 5 || f[0] != "cpu" {
		return 0, false
	}
	var busy float64
	for i, s := range f[1:] {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return 0, false
		}
		if i != 3 && i != 4 { // idle, iowait
			busy += v
		}
		if i == 7 { // guest time is inside user time
			break
		}
	}
	return busy / ticksPerSecond, true
}

// procMeminfo is the total and the used memory in bytes: used is what is
// not available to a new program.
func procMeminfo(info string) (total, used float64, ok bool) {
	kb := map[string]float64{}
	for _, line := range strings.Split(info, "\n") {
		name, rest, found := strings.Cut(line, ":")
		if f := strings.Fields(rest); found && len(f) > 0 {
			if v, err := strconv.ParseFloat(f[0], 64); err == nil {
				kb[name] = v
			}
		}
	}
	t, a := kb["MemTotal"], kb["MemAvailable"]
	if t <= 0 || a <= 0 || a > t {
		return 0, 0, false
	}
	return t * 1024, (t - a) * 1024, true
}

// virtualAdapter names the Linux interfaces that carry traffic a real one
// carries too, or none that leaves the computer.
func virtualAdapter(name string) bool {
	for _, p := range []string{"lo", "veth", "docker", "br-", "virbr", "tun", "tap", "cni", "flannel", "cali", "wg"} {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// procNetDev is the bytes received and sent on the real adapters of
// /proc/net/dev.
func procNetDev(dev string) (in, out float64, ok bool) {
	for _, line := range strings.Split(dev, "\n") {
		name, rest, found := strings.Cut(line, ":")
		f := strings.Fields(rest)
		if !found || len(f) < 9 || virtualAdapter(strings.TrimSpace(name)) {
			continue
		}
		rx, err1 := strconv.ParseFloat(f[0], 64)
		tx, err2 := strconv.ParseFloat(f[8], 64)
		if err1 != nil || err2 != nil {
			continue
		}
		in, out, ok = in+rx, out+tx, true
	}
	return in, out, ok
}

// psCPUSeconds adds the processor time of every process `ps -axo time=`
// lists, each as [[days-]hours:]minutes:seconds. A process that ended takes
// its time with it, so the sum can fall; usageOf then gives no average.
func psCPUSeconds(out string) (float64, bool) {
	var sum float64
	n := 0
	for _, line := range strings.Split(out, "\n") {
		t := strings.TrimSpace(line)
		if t == "" {
			continue
		}
		var days float64
		if d, rest, found := strings.Cut(t, "-"); found {
			v, err := strconv.ParseFloat(d, 64)
			if err != nil {
				continue
			}
			days, t = v, rest
		}
		var seconds float64
		ok := true
		for _, part := range strings.Split(t, ":") {
			v, err := strconv.ParseFloat(part, 64)
			ok = ok && err == nil
			seconds = seconds*60 + v
		}
		if ok {
			sum += days*86400 + seconds
			n++
		}
	}
	return sum, n > 0
}

// procStatBoot reads the kernel's start from /proc/stat: "btime <seconds>".
func procStatBoot(text string) (time.Time, bool) {
	for _, line := range strings.Split(text, "\n") {
		if rest, ok := strings.CutPrefix(line, "btime "); ok {
			if sec, err := strconv.ParseInt(strings.TrimSpace(rest), 10, 64); err == nil && sec > 0 {
				return time.Unix(sec, 0), true
			}
		}
	}
	return time.Time{}, false
}
