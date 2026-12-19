// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"
)

// Components of the computer that are not a disk or a drive letter. Each is
// one application in the core's catalogue.
const (
	ComponentBattery = "battery"
	ComponentMemory  = "memory"
	ComponentCPU     = "cpu"
	ComponentGPU     = "gpu"
	ComponentSystem  = "system"
)

const (
	eventWindow = 7 * 24 * time.Hour

	diskWearHigh        = 80.0
	diskTemperatureHigh = 70.0
	// A volume under volumeFreeLow percent free is worth a word, and no more:
	// 3% of a large disk is many gigabytes, and the computer works. It is
	// serious under volumeFreeCritical bytes, where updates, swap and saving
	// start to fail, or when its own trend takes it there within
	// volumeFullSoon days.
	volumeFreeLow      = 10.0
	volumeFreeCritical = 5e9
	volumeFullSoon     = 7.0
	batteryHealthLow   = 70.0
	batteryHealthEnd   = 50.0
	thermalHigh        = 90.0

	// forecast horizons in days: a date further away is not worth a report.
	wearHorizon    = 365.0
	volumeHorizon  = 60.0
	batteryHorizon = 365.0
)

// Finding is one thing to report about one component.
type Finding struct {
	// Component is the application the finding is about.
	Component string
	// Kind is what the component is: Disk, Volume, Battery, ...
	Kind   string
	Reason string
	// Subject tells apart findings of one reason on one component, such as
	// two crashing programs.
	Subject string
	// Level is how far it has gone, higher is worse. A worse level is
	// reported at once. A value that wobbles back and forth over a step is
	// not reported again for it.
	Level int
	// Once marks a finding counted from events: they stay in the window for
	// a week, so it is reported again only when it gets worse. A reading
	// that still holds is repeated once a day.
	Once    bool
	Message string
	// Serious marks a finding that makes the computer not ready while it
	// stands: someone should act now. One counted from events is serious for
	// seriousFor after the last of them, not for the week they are counted.
	Serious bool
}

// seriousFor is how long after the last crash or error the computer is not
// ready for it.
const seriousFor = 24 * time.Hour

// Key identifies the finding between readings. A service is known by its
// display name alone: which application it belongs to can be unknown for a
// moment, and the finding is the same one.
func (f Finding) Key() string {
	component := f.Component
	if f.Kind == "Service" {
		component = "service"
	}
	return component + "/" + f.Reason + "/" + f.Subject
}

// ServiceName maps a service's display name, as an event carries it, to the
// service's application name.
type ServiceName func(display string) (app string, ok bool)

// Analyze turns a reading and the history into findings, sorted by key.
func Analyze(now time.Time, s Snapshot, h *History, service ServiceName) []Finding {
	var out []Finding
	add := func(component, kind, reason, subject string, level int, format string, args ...any) {
		out = append(out, Finding{Component: component, Kind: kind, Reason: reason, Subject: subject,
			Level: level, Message: fmt.Sprintf(format, args...)})
	}

	serious := func() { out[len(out)-1].Serious = true }

	for _, d := range s.Disks {
		if removable(d) {
			continue
		}
		c := diskName(d)
		label := strings.TrimSpace(d.Model)
		if d.Health != "" && !strings.EqualFold(d.Health, "Healthy") {
			level := 1
			if strings.EqualFold(d.Health, "Unhealthy") {
				level = 2
			}
			add(c, "Disk", "DiskUnhealthy", "", level,
				"the system reports disk %q as %s. Back up its data now.", label, d.Health)
			serious()
		}
		if w := d.Wear; w != nil {
			if *w >= diskWearHigh {
				add(c, "Disk", "DiskWearHigh", "", step(*w-diskWearHigh, 5),
					"disk %q has used %.0f%% of its rated write endurance", label, *w)
			}
			if rate, ok := h.Trend(c+".wear", now); ok && rate > 0 {
				if days := (100 - *w) / rate; days > 0 && days <= wearHorizon {
					add(c, "Disk", "DiskWearForecast", "", nearer(days, 30),
						"disk %q is at %.0f%% wear and rises %.2f%% a week: it reaches its rated endurance in about %s",
						label, *w, rate*7, span(days))
				}
			}
		}
		for _, e := range []struct {
			series, what string
			v            *float64
		}{{c + ".readErrors", "read", d.ReadErrors}, {c + ".writeErrors", "write", d.WriteErrors}} {
			if e.v == nil || *e.v <= 0 {
				continue
			}
			grew := ""
			if prev, ok := h.Before(e.series, now); ok && *e.v > prev {
				grew = fmt.Sprintf(", %.0f more than on the previous day read", *e.v-prev)
			}
			add(c, "Disk", "DiskUncorrectedErrors", e.what, countLevel(int(math.Min(*e.v, 1<<30))),
				"disk %q has %.0f uncorrected %s errors%s", label, *e.v, e.what, grew)
		}
		if t := d.Temperature; t != nil && *t >= diskTemperatureHigh {
			add(c, "Disk", "DiskTemperatureHigh", "", 1, "disk %q is at %.0f C", label, *t)
		}
	}

	for _, v := range s.Volumes {
		p, ok := freePct(v)
		if !ok {
			continue
		}
		c := volumeName(v)
		switch {
		case *v.Free < volumeFreeCritical:
			add(c, "Volume", "VolumeAlmostFull", "", step(volumeFreeLow-p, 2),
				"volume %s has %.1f GB free (%.1f%%)", v.ID, *v.Free/1e9, p)
			serious()
		case p < volumeFreeLow:
			add(c, "Volume", "VolumeLow", "", step(volumeFreeLow-p, 2),
				"volume %s has %.1f%% free (%.1f GB)", v.ID, p, *v.Free/1e9)
		}
		if rate, ok := h.Trend(c+".freePct", now); ok && rate < 0 && *v.Free >= volumeFreeCritical {
			perDay := -rate / 100 * *v.Size // bytes a day
			if days := (*v.Free - volumeFreeCritical) / perDay; days > 0 && days <= volumeHorizon {
				add(c, "Volume", "VolumeFillingUp", "", nearer(days, 7),
					"volume %s has %.1f GB free and loses %.1f GB a week: under %.0f GB in about %s",
					v.ID, *v.Free/1e9, perDay*7/1e9, volumeFreeCritical/1e9, span(days))
				if days <= volumeFullSoon {
					serious()
				}
			}
		}
	}

	if p, ok := batteryHealthPct(s.Batteries); ok {
		if p < batteryHealthLow {
			add(ComponentBattery, "Battery", "BatteryDegraded", "", step(batteryHealthLow-p, 5),
				"the battery holds %.0f%% of its design capacity%s", p, cycles(s.Batteries))
		}
		if rate, ok := h.Trend("battery.healthPct", now); ok && rate < 0 {
			if days := (p - batteryHealthEnd) / -rate; days > 0 && days <= batteryHorizon {
				add(ComponentBattery, "Battery", "BatteryWearForecast", "", nearer(days, 30),
					"battery capacity is at %.0f%% of design and falls %.1f%% a week: under %.0f%% in about %s",
					p, -rate*7, batteryHealthEnd, span(days))
			}
		}
	}

	for _, t := range s.Thermal {
		if t.Celsius >= thermalHigh {
			add(ComponentCPU, "CPU", "TemperatureHigh", "", 1, "a thermal zone reads %.0f C", t.Celsius)
			break
		}
	}

	once := func(component, kind, reason, subject string, level int, format string, args ...any) {
		add(component, kind, reason, subject, level, format, args...)
		out[len(out)-1].Once = true
	}
	analyzeEvents(now, s.Events, service, once, serious)
	analyzeApps(now, h, once)
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

type addFunc func(component, kind, reason, subject string, level int, format string, args ...any)

// eventRule counts events of one kind over the window and reports them from
// min of them on.
type eventRule struct {
	component, kind, reason, what string
	min                           int
	// serious is a fault someone should act on while it is fresh.
	serious bool
}

// Kinds of fault event.
const (
	KindDiskError       = "disk-error"
	KindFSCorrupt       = "fs-corrupt"
	KindHardwareFatal   = "hardware-fatal"
	KindCPUCorrected    = "cpu-corrected"
	KindMemoryCorrected = "memory-corrected"
	KindBusCorrected    = "bus-corrected"
	KindUncleanShutdown = "unclean-shutdown"
	KindSystemCrash     = "system-crash"
	KindGPUReset        = "gpu-reset"
	KindUpdateFailure   = "update-failure"
	KindLowMemory       = "low-memory"
	KindProgramCrash    = "program-crash"
	KindServiceCrash    = "service-crash"
	// KindShutdown is the system being told to shut down or restart. It
	// reports nothing itself.
	KindShutdown = "shutdown"
)

var rules = map[string]eventRule{
	KindDiskError:       {ComponentSystem, "Storage", "DiskErrorsLogged", "disk input/output errors or controller resets", 3, true},
	KindFSCorrupt:       {ComponentSystem, "Storage", "FileSystemCorrupt", "file system corruption reports", 1, true},
	KindHardwareFatal:   {ComponentCPU, "CPU", "HardwareFatalError", "fatal hardware errors", 1, true},
	KindCPUCorrected:    {ComponentCPU, "CPU", "HardwareErrorsCorrected", "corrected processor errors", 5, false},
	KindMemoryCorrected: {ComponentMemory, "Memory", "MemoryErrorsCorrected", "corrected memory errors", 5, false},
	KindBusCorrected:    {ComponentSystem, "Bus", "BusErrorsCorrected", "corrected PCI Express errors", 20, false},
	KindUncleanShutdown: {ComponentSystem, "System", "UnexpectedShutdowns", "restarts without a clean shutdown", 2, false},
	KindSystemCrash:     {ComponentSystem, "System", "SystemCrash", "system crashes", 1, true},
	KindGPUReset:        {ComponentGPU, "GPU", "DisplayDriverResets", "display driver resets or hangs", 3, false},
	KindUpdateFailure:   {ComponentSystem, "System", "UpdateFailures", "failed system updates", 3, false},
	KindLowMemory:       {ComponentMemory, "Memory", "MemoryExhaustion", "out of memory events", 2, false},
}

// IsFault reports whether a finding can follow from this event, so it is
// worth reading the computer at once.
func IsFault(e Event) bool {
	if k := kindOf(e); k == KindShutdown {
		return false
	} else if e.Kind != "" {
		return true
	}
	// By provider and id, as the log is queried: a provider also logs what
	// no rule reads.
	return slices.ContainsFunc(eventQueries, func(q eventQuery) bool {
		return strings.EqualFold(q.provider, e.Provider) && slices.Contains(q.ids, e.ID)
	})
}

// kindOf is what an event says happened: its own Kind, or what its Windows
// provider and id mean. Empty is an event nothing reports.
func kindOf(e Event) string {
	if e.Kind != "" {
		return e.Kind
	}
	switch strings.ToLower(e.Provider) {
	case "application error", "application hang":
		return KindProgramCrash
	case "service control manager":
		return KindServiceCrash
	case "user32":
		return KindShutdown
	case "disk", "stornvme", "storahci":
		return KindDiskError
	case "ntfs", "microsoft-windows-ntfs":
		return KindFSCorrupt
	case "microsoft-windows-whea-logger":
		switch e.ID {
		case 18:
			return KindHardwareFatal
		case 19:
			return KindCPUCorrected
		case 47:
			return KindMemoryCorrected
		case 17:
			return KindBusCorrected
		}
	case "microsoft-windows-kernel-power":
		return KindUncleanShutdown
	case "microsoft-windows-wer-systemerrorreporting":
		return KindSystemCrash
	case "display":
		return KindGPUReset
	case "microsoft-windows-windowsupdateclient":
		return KindUpdateFailure
	case "microsoft-windows-resource-exhaustion-detector":
		return KindLowMemory
	}
	return ""
}

// Programs and services are reported from this many failures in the window.
const crashMin = 3

// A service that Windows ends while it shuts down is logged as one that
// stopped unexpectedly, and its recovery action starts it again only for it
// to be ended once more. Those are not crashes: a stop this soon after the
// system was told to shut down is left out. Both events carry whole seconds
// and either can be first in the log, hence the second before.
const (
	shutdownTakes = 2 * time.Minute
	shutdownSlack = time.Second
)

func duringShutdown(at time.Time, shutdowns []time.Time) bool {
	return slices.ContainsFunc(shutdowns, func(s time.Time) bool {
		d := at.Sub(s)
		return d >= -shutdownSlack && d <= shutdownTakes
	})
}

func analyzeEvents(now time.Time, events []Event, service ServiceName, add addFunc, serious func()) {
	counts, last := map[eventRule]int{}, map[eventRule]time.Time{}
	stopCodes := map[string]bool{}
	apps, services, lastStop := map[string]int{}, map[string]int{}, map[string]time.Time{}
	later := func(a, b time.Time) time.Time {
		if b.After(a) {
			return b
		}
		return a
	}
	var shutdowns []time.Time
	for _, e := range events {
		if kindOf(e) == KindShutdown {
			shutdowns = append(shutdowns, e.Time)
		}
	}
	for _, e := range events {
		if now.Sub(e.Time) > eventWindow {
			continue
		}
		first := ""
		if len(e.Data) > 0 {
			first = e.Data[0]
		}
		kind := kindOf(e)
		switch kind {
		case KindProgramCrash:
			if name := programName(first); name != "" {
				apps[name]++
			}
			continue
		case KindServiceCrash:
			if first != "" && !duringShutdown(e.Time, shutdowns) {
				services[first]++
				lastStop[first] = later(lastStop[first], e.Time)
			}
			continue
		}
		r, ok := rules[kind]
		if !ok {
			continue
		}
		counts[r]++
		last[r] = later(last[r], e.Time)
		if kind == KindSystemCrash {
			if code, _, _ := strings.Cut(strings.TrimSpace(first), " "); strings.HasPrefix(code, "0x") {
				stopCodes[code] = true
			}
		}
	}
	for r, n := range counts {
		if n < r.min {
			continue
		}
		detail := ""
		if r == rules[KindSystemCrash] && len(stopCodes) > 0 {
			detail = " (stop codes " + strings.Join(sortedKeys(stopCodes), ", ") + ")"
		}
		add(r.component, r.kind, r.reason, "", countLevel(n), "%d %s in the last 7 days%s", n, r.what, detail)
		if r.serious && now.Sub(last[r]) < seriousFor {
			serious()
		}
	}
	for name, n := range apps {
		if n >= crashMin {
			add(ComponentSystem, "Program", "ProgramCrashes", name, countLevel(n),
				"%s crashed or hung %d times in the last 7 days", name, n)
		}
	}
	for display, n := range services {
		if n < crashMin {
			continue
		}
		component := ComponentSystem
		if service != nil {
			if app, ok := service(display); ok {
				component = app
			}
		}
		add(component, "Service", "ServiceCrashes", display, countLevel(n),
			"service %q stopped unexpectedly %d times in the last 7 days", display, n)
		if now.Sub(lastStop[display]) < seriousFor {
			serious()
		}
	}
}

// programName keeps only the file name of a crashed program: a path can
// name the user.
func programName(s string) string {
	if i := strings.LastIndexAny(s, `\/`); i >= 0 {
		s = s[i+1:]
	}
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, strings.TrimSpace(s))
	if len(s) > 80 {
		s = strings.ToValidUTF8(s[:80], "")
	}
	return s
}

// countLevel steps by powers of two, so a growing count is reported again
// without every new event being one.
func countLevel(n int) int { return bits.Len(uint(max(n, 0))) }

// step is the level of a value this far past its threshold, in steps of
// width.
func step(past, width float64) int { return 1 + int(past/width) }

// nearer is the level of a forecast: the closer the date, the higher.
func nearer(days, width float64) int { return 1000 - int(days/width) }

func span(days float64) string {
	switch {
	case days < 14:
		return fmt.Sprintf("%.0f days", math.Max(1, days))
	case days < 90:
		return fmt.Sprintf("%.0f weeks", days/7)
	}
	return fmt.Sprintf("%.0f months", days/30)
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// removable reports a disk that comes and goes with the person, not with the
// computer.
func removable(d Disk) bool {
	return strings.EqualFold(d.Bus, "USB") || strings.EqualFold(d.Bus, "SD")
}

// alnum keeps the letters and digits of s, lowercased.
func alnum(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, strings.ToLower(s))
}

// diskName is disk0 for a numbered disk and the kernel's own name, such as
// nvme0n1 or sda, where disks have names.
func diskName(d Disk) string {
	id := alnum(d.ID)
	if id == "" || id[0] >= '0' && id[0] <= '9' {
		return "disk" + id
	}
	return id
}

// volumeName names a drive letter or a mount point: "C:" is volume-c, "/" is
// volume-root.
func volumeName(v Volume) string {
	if n := alnum(v.ID); n != "" {
		return "volume-" + n
	}
	return "volume-root"
}

func freePct(v Volume) (float64, bool) {
	if v.Size == nil || v.Free == nil || *v.Size <= 0 {
		return 0, false
	}
	return *v.Free / *v.Size * 100, true
}

// batteryHealthPct is full charge capacity over design capacity, across all
// batteries that report both.
func batteryHealthPct(bs []Battery) (float64, bool) {
	var full, design float64
	for _, b := range bs {
		if b.FullCapacity != nil && b.DesignCapacity != nil && *b.DesignCapacity > 0 {
			full, design = full+*b.FullCapacity, design+*b.DesignCapacity
		}
	}
	if design <= 0 {
		return 0, false
	}
	return math.Min(100, full/design*100), true
}

func cycles(bs []Battery) string {
	for _, b := range bs {
		if b.CycleCount != nil && *b.CycleCount > 0 {
			return fmt.Sprintf(" after %.0f charge cycles", *b.CycleCount)
		}
	}
	return ""
}
