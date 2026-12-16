// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// What Linux says about itself in /sys, /proc and the journal. No build tags
// and every reader takes its root, so it is tested on any machine.

func readLine(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func readNum(path string, scale float64) *float64 {
	v, err := strconv.ParseFloat(readLine(path), 64)
	if err != nil || v <= 0 {
		return nil
	}
	v *= scale
	return &v
}

// sysBatteries reads the computer's own batteries, in mWh (or mAh where the
// driver counts charge: only their ratio is used). A mouse's or keyboard's
// battery has scope Device.
func sysBatteries(sys string) []Battery {
	dirs, _ := filepath.Glob(filepath.Join(sys, "class", "power_supply", "*"))
	var out []Battery
	for _, d := range dirs {
		if readLine(filepath.Join(d, "type")) != "Battery" || readLine(filepath.Join(d, "scope")) == "Device" {
			continue
		}
		b := Battery{CycleCount: readNum(filepath.Join(d, "cycle_count"), 1)}
		for _, unit := range []string{"energy", "charge"} {
			design := readNum(filepath.Join(d, unit+"_full_design"), 0.001)
			full := readNum(filepath.Join(d, unit+"_full"), 0.001)
			if design != nil && full != nil {
				b.DesignCapacity, b.FullCapacity = design, full
				break
			}
		}
		out = append(out, b)
	}
	return out
}

func sysThermal(sys string) []Thermal {
	dirs, _ := filepath.Glob(filepath.Join(sys, "class", "thermal", "thermal_zone*"))
	var out []Thermal
	for _, d := range dirs {
		if c := readNum(filepath.Join(d, "temp"), 0.001); c != nil {
			out = append(out, Thermal{Zone: readLine(filepath.Join(d, "type")), Celsius: *c})
		}
	}
	return out
}

// sysDisks lists the physical disks under /sys/block, without their health.
func sysDisks(sys string) []Disk {
	dirs, _ := filepath.Glob(filepath.Join(sys, "block", "*"))
	var out []Disk
	for _, d := range dirs {
		name := filepath.Base(d)
		virtual := slices.ContainsFunc([]string{"loop", "ram", "zram", "dm-", "md", "sr", "fd", "nbd"},
			func(p string) bool { return strings.HasPrefix(name, p) })
		if virtual || readLine(filepath.Join(d, "removable")) == "1" {
			continue
		}
		disk := Disk{ID: name, Model: readLine(filepath.Join(d, "device", "model"))}
		if strings.HasPrefix(name, "nvme") {
			disk.Bus = "NVMe"
		}
		out = append(out, disk)
	}
	return out
}

// mount is a file system worth watching for space.
type mount struct{ device, point string }

// parseMounts keeps one mount of each real device from /proc/self/mounts.
func parseMounts(mounts string) []mount {
	seen := map[string]bool{}
	var out []mount
	for _, line := range strings.Split(mounts, "\n") {
		f := strings.Fields(line)
		if len(f) < 3 || seen[f[0]] {
			continue
		}
		switch f[2] {
		case "ext2", "ext3", "ext4", "xfs", "btrfs", "f2fs", "zfs":
			seen[f[0]] = true
			out = append(out, mount{f[0], f[1]})
		}
	}
	return out
}

// Journal message ids (systemd).
const (
	journalUnitFailed = "d9b373ed55a64feb8242e02dbe79a49c"
	journalCoredump   = "fc2e22bc6ee647b6b90729ab34a250b1"
)

// kernelFaults maps what the kernel prints to the kind of fault.
var kernelFaults = []struct{ contains, kind string }{
	{"I/O error", KindDiskError},
	{"EXT4-fs error", KindFSCorrupt},
	{"Corruption detected", KindFSCorrupt},
	{"BTRFS error", KindFSCorrupt},
	{"[Hardware Error]", KindHardwareFatal},
	{" CE memory ", KindMemoryCorrected},
	{"GPU HANG", KindGPUReset},
	{"NVRM: Xid", KindGPUReset},
	{"Out of memory: Killed process", KindLowMemory},
	{"PCIe Bus Error: severity=Corrected", KindBusCorrected},
	{"corrupted or uncleanly shut down", KindUncleanShutdown},
}

// kernelPattern is what journalctl is asked to select.
func kernelPattern() string {
	parts := make([]string, len(kernelFaults))
	for i, f := range kernelFaults {
		parts[i] = strings.NewReplacer("[", `\[`, "]", `\]`).Replace(f.contains)
	}
	return strings.Join(parts, "|")
}

// parseJournal turns `journalctl -o json` lines into fault events. Only the
// kind, the time and a program's or unit's name are kept, never the message.
func parseJournal(out []byte) []Event {
	var events []Event
	for _, line := range strings.Split(string(out), "\n") {
		var e struct {
			At      string          `json:"__REALTIME_TIMESTAMP"`
			Message json.RawMessage `json:"MESSAGE"`
			ID      string          `json:"MESSAGE_ID"`
			Unit    string          `json:"UNIT"`
			Comm    string          `json:"COREDUMP_COMM"`
		}
		if json.Unmarshal([]byte(line), &e) != nil {
			continue
		}
		us, err := strconv.ParseInt(e.At, 10, 64)
		if err != nil {
			continue
		}
		at := time.UnixMicro(us).UTC()
		switch e.ID {
		case journalUnitFailed:
			events = append(events, Event{Kind: KindServiceCrash, Time: at, Data: []string{e.Unit}})
		case journalCoredump:
			events = append(events, Event{Kind: KindProgramCrash, Time: at, Data: []string{e.Comm}})
		default:
			// A message that is not text is an array of bytes; none of
			// the faults looked for are.
			var msg string
			if json.Unmarshal(e.Message, &msg) != nil {
				continue
			}
			for _, f := range kernelFaults {
				if strings.Contains(msg, f.contains) {
					events = append(events, Event{Kind: f.kind, Time: at})
					break
				}
			}
		}
	}
	return events
}
