// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"io/fs"
	"regexp"
	"strconv"
	"strings"
)

// What macOS's tools and report folders say. No build tags, so it is tested
// on any machine.

// plistInt and plistString read one value of an XML property list by key,
// wherever it is nested.
func plistInt(doc, key string) *float64 {
	m := regexp.MustCompile(`<key>` + regexp.QuoteMeta(key) + `</key>\s*<integer>(\d+)</integer>`).FindStringSubmatch(doc)
	if m == nil {
		return nil
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return nil
	}
	return &v
}

func plistString(doc, key string) string {
	m := regexp.MustCompile(`<key>` + regexp.QuoteMeta(key) + `</key>\s*<string>([^<]*)</string>`).FindStringSubmatch(doc)
	if m == nil {
		return ""
	}
	return strings.TrimSpace(m[1])
}

// macBattery reads `ioreg -a -r -c AppleSmartBattery`. On Apple silicon
// MaxCapacity is a percentage, so the raw capacity is read.
func macBattery(doc string) (Battery, bool) {
	b := Battery{DesignCapacity: plistInt(doc, "DesignCapacity"), FullCapacity: plistInt(doc, "AppleRawMaxCapacity"),
		CycleCount: plistInt(doc, "CycleCount")}
	return b, b.DesignCapacity != nil && b.FullCapacity != nil
}

// macDisk reads `diskutil info -plist <disk>`.
func macDisk(id, doc string) Disk {
	d := Disk{ID: id, Model: plistString(doc, "MediaName"), Bus: plistString(doc, "BusProtocol")}
	switch plistString(doc, "SMARTStatus") {
	case "Verified":
		d.Health = "Healthy"
	case "Failing":
		d.Health = "Unhealthy"
	}
	d.Wear = plistInt(doc, "PERCENTAGE_USED")
	if k := plistInt(doc, "TEMPERATURE"); k != nil && *k > 273 {
		c := *k - 273
		d.Temperature = &c
	}
	d.ReadErrors = plistInt(doc, "MEDIA_ERRORS_0")
	d.PowerOnHours = plistInt(doc, "POWER_ON_HOURS_0")
	return d
}

// reportTime is the date and time in a diagnostic report's file name, which
// splits it from the program's name.
var reportTime = regexp.MustCompile(`[-_.]\d{4}-\d{2}-\d{2}-\d{6}`)

// macReports turns the diagnostic reports of a folder into fault events, by
// file name and time alone: a report's content names the person's files.
func macReports(dir fs.FS) []Event {
	entries, err := fs.ReadDir(dir, ".")
	if err != nil {
		return nil
	}
	var out []Event
	for _, e := range entries {
		name := e.Name()
		info, err := e.Info()
		if e.IsDir() || err != nil {
			continue
		}
		event := Event{Time: info.ModTime().UTC()}
		switch {
		case strings.HasSuffix(name, ".panic"):
			event.Kind = KindSystemCrash
		case strings.HasSuffix(name, ".ips"), strings.HasSuffix(name, ".crash"), strings.HasSuffix(name, ".hang"):
			at := reportTime.FindStringIndex(name)
			if at == nil || at[0] == 0 {
				continue
			}
			program := name[:at[0]]
			// Resource reports and analytics are .ips files that are not
			// crashes.
			if strings.Contains(name, "cpu_resource") || strings.Contains(name, "diskwrites") ||
				strings.HasPrefix(program, "JetsamEvent") || strings.HasPrefix(program, "Analytics") ||
				strings.HasPrefix(program, "panic") {
				if strings.HasPrefix(program, "panic") {
					event.Kind = KindSystemCrash
					break
				}
				continue
			}
			event.Kind, event.Data = KindProgramCrash, []string{program}
		default:
			continue
		}
		out = append(out, event)
	}
	return out
}
