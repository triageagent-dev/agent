// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"slices"
	"testing"
	"testing/fstest"
)

func TestMacBatteryAndDisk(t *testing.T) {
	b, ok := macBattery(`<key>AppleRawMaxCapacity</key>
	<integer>4000</integer><key>CycleCount</key><integer>300</integer>
	<key>DesignCapacity</key><integer>5000</integer><key>MaxCapacity</key><integer>100</integer>`)
	if p, k := batteryHealthPct([]Battery{b}); !ok || !k || p != 80 || *b.CycleCount != 300 {
		t.Fatalf("battery = %+v", b)
	}
	d := macDisk("0", `<key>BusProtocol</key><string>Apple Fabric</string><key>MediaName</key><string>APPLE SSD</string>
	<key>SMARTDeviceSpecificKeys</key><dict><key>PERCENTAGE_USED</key><integer>6</integer>
	<key>TEMPERATURE</key><integer>308</integer></dict><key>SMARTStatus</key><string>Verified</string>`)
	if d.Health != "Healthy" || *d.Wear != 6 || *d.Temperature != 35 || d.Model != "APPLE SSD" {
		t.Fatalf("disk = %+v", d)
	}
}

func TestMacReports(t *testing.T) {
	dir := fstest.MapFS{}
	for _, name := range []string{
		"Editor-2026-03-19-101010.ips", "Kernel-2026-03-19-101010.panic", "panic-full-2026-03-19-101010.0002.ips",
		"Editor_2026-03-19-101010_host.cpu_resource.diag", "JetsamEvent-2026-03-19-101010.ips", "notes.txt",
	} {
		dir[name] = &fstest.MapFile{ModTime: testNow}
	}
	var got []string
	for _, e := range macReports(dir) {
		name := e.Kind
		if len(e.Data) > 0 {
			name += " " + e.Data[0]
		}
		got = append(got, name)
	}
	slices.Sort(got)
	want := []string{"program-crash Editor", "system-crash", "system-crash"}
	if !slices.Equal(got, want) {
		t.Fatalf("events = %q, want %q", got, want)
	}
}
