// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"
)

func tree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestSysfs(t *testing.T) {
	sys := tree(t, map[string]string{
		"class/power_supply/BAT0/type":               "Battery",
		"class/power_supply/BAT0/energy_full_design": "57000000",
		"class/power_supply/BAT0/energy_full":        "45600000",
		"class/power_supply/BAT0/cycle_count":        "210",
		"class/power_supply/AC/type":                 "Mains",
		"class/power_supply/hidpp/type":              "Battery",
		"class/power_supply/hidpp/scope":             "Device",
		"class/thermal/thermal_zone0/temp":           "47500",
		"class/thermal/thermal_zone0/type":           "x86_pkg_temp",
		"block/nvme0n1/removable":                    "0",
		"block/nvme0n1/device/model":                 "Fast Disk",
		"block/sda/removable":                        "1",
		"block/loop0/removable":                      "0",
	})
	b := sysBatteries(sys)
	if p, ok := batteryHealthPct(b); len(b) != 1 || !ok || p != 80 || *b[0].CycleCount != 210 {
		t.Fatalf("batteries = %+v (%v %v)", b, p, ok)
	}
	if th := sysThermal(sys); len(th) != 1 || th[0].Celsius != 47.5 {
		t.Fatalf("thermal = %+v", th)
	}
	d := sysDisks(sys)
	if len(d) != 1 || d[0].ID != "nvme0n1" || d[0].Bus != "NVMe" || d[0].Model != "Fast Disk" || diskName(d[0]) != "nvme0n1" {
		t.Fatalf("disks = %+v", d)
	}
}

func TestParseMounts(t *testing.T) {
	got := parseMounts(`/dev/sda2 / ext4 rw 0 0
proc /proc proc rw 0 0
/dev/sda2 /var/snap ext4 rw 0 0
/dev/loop0 /snap/x squashfs ro 0 0
/dev/sda3 /home xfs rw 0 0`)
	if !slices.Equal(got, []mount{{"/dev/sda2", "/"}, {"/dev/sda3", "/home"}}) {
		t.Fatalf("mounts = %v", got)
	}
	if volumeName(Volume{ID: "/"}) != "volume-root" || volumeName(Volume{ID: "/home"}) != "volume-home" {
		t.Fatal("volume names")
	}
}

func TestParseJournal(t *testing.T) {
	got := parseJournal([]byte(`{"__REALTIME_TIMESTAMP":"1773914400000000","MESSAGE":"blk_update_request: I/O error, dev sda"}
{"__REALTIME_TIMESTAMP":"1773914400000000","MESSAGE":"mce: [Hardware Error]: Machine check"}
{"__REALTIME_TIMESTAMP":"1773914400000000","MESSAGE":[1,2,3]}
{"__REALTIME_TIMESTAMP":"1773914400000000","MESSAGE":"nothing wrong"}
{"__REALTIME_TIMESTAMP":"1773914400000000","MESSAGE_ID":"d9b373ed55a64feb8242e02dbe79a49c","UNIT":"nginx.service"}
{"__REALTIME_TIMESTAMP":"1773914400000000","MESSAGE_ID":"fc2e22bc6ee647b6b90729ab34a250b1","COREDUMP_COMM":"editor"}
not json`))
	var kinds []string
	for _, e := range got {
		kinds = append(kinds, e.Kind)
	}
	if !slices.Equal(kinds, []string{KindDiskError, KindHardwareFatal, KindServiceCrash, KindProgramCrash}) {
		t.Fatalf("kinds = %v", kinds)
	}
	re := regexp.MustCompile(kernelPattern())
	for _, f := range kernelFaults {
		if !re.MatchString("x " + f.contains + " y") {
			t.Errorf("the journal is not asked for %q", f.contains)
		}
	}
}
