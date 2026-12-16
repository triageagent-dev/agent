// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/push"
)

var testNow = time.Date(2026, 3, 20, 12, 0, 0, 0, time.UTC)

func num(v float64) *float64 { return &v }

func events(provider string, id, n int, data ...string) []Event {
	var out []Event
	for range n {
		out = append(out, Event{Provider: provider, ID: id, Time: testNow.Add(-time.Hour), Data: data})
	}
	return out
}

func keys(fs []Finding) []string {
	var out []string
	for _, f := range fs {
		out = append(out, f.Key())
	}
	return out
}

func find(t *testing.T, fs []Finding, key string) Finding {
	t.Helper()
	for _, f := range fs {
		if f.Key() == key {
			return f
		}
	}
	t.Fatalf("no finding %q in %q", key, keys(fs))
	return Finding{}
}

func TestParse(t *testing.T) {
	s, err := Parse([]byte("\xef\xbb\xbf" + `{"disks":[{"id":"0","model":"X","health":"Healthy","wear":3,"temperature":null}],
"volumes":[],"batteries":[{"designCapacity":50000,"fullCapacity":40000,"cycleCount":null}],"thermal":[],
"events":[{"provider":"disk","id":7,"time":"2026-03-19T10:00:00.1234567Z","data":["a"]}],"errors":["temperature: Not supported"]}` + "\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Disks) != 1 || *s.Disks[0].Wear != 3 || s.Disks[0].Temperature != nil {
		t.Fatalf("disks = %+v", s.Disks)
	}
	if p, ok := batteryHealthPct(s.Batteries); !ok || p != 80 {
		t.Fatalf("battery health = %v %v", p, ok)
	}
	if len(s.Events) != 1 || s.Events[0].Time.IsZero() {
		t.Fatalf("events = %+v", s.Events)
	}
	for _, bad := range []string{"", "  \n", "Access is denied."} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("Parse(%q) accepted", bad)
		}
	}
}

func TestSampleReadingGivesFindings(t *testing.T) {
	s, err := File(filepath.Join("..", "packaging", "windows", "sample-failing.json"))(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := keys(Analyze(time.Now(), s, NewHistory(), nil))
	want := []string{
		"battery/BatteryDegraded/", "disk0/DiskTemperatureHigh/", "disk0/DiskUncorrectedErrors/read",
		"disk0/DiskUnhealthy/", "disk0/DiskWearHigh/", "system/DiskErrorsLogged/",
		"system/ProgramCrashes/editor.exe", "system/SystemCrash/", "system/UnexpectedShutdowns/",
		"volume-c/VolumeAlmostFull/",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("findings = %q\nwant %q", got, want)
	}
}

func TestHealthyComputerHasNoFindings(t *testing.T) {
	s := Snapshot{
		Disks:     []Disk{{ID: "0", Health: "Healthy", Wear: num(4), Temperature: num(40), ReadErrors: num(0)}},
		Volumes:   []Volume{{ID: "C:", Size: num(1000), Free: num(500)}},
		Batteries: []Battery{{DesignCapacity: num(100), FullCapacity: num(95)}},
		Thermal:   []Thermal{{Celsius: 55}},
		Events: slices.Concat(events("disk", 153, 2), events("Microsoft-Windows-Kernel-Power", 41, 1),
			events("Application Error", 1000, 2, "a.exe")),
	}
	if got := Analyze(testNow, s, NewHistory(), nil); len(got) != 0 {
		t.Fatalf("findings = %q", keys(got))
	}
}

func TestForecasts(t *testing.T) {
	h := NewHistory()
	for i := 13; i >= 0; i-- {
		at := testNow.AddDate(0, 0, -i)
		h.Record(at, Snapshot{
			Disks:     []Disk{{ID: "0", Wear: num(60 + float64(13-i)*0.5)}},
			Volumes:   []Volume{{ID: "C:", Size: num(100), Free: num(40 - float64(13-i))}},
			Batteries: []Battery{{DesignCapacity: num(100), FullCapacity: num(90 - float64(13-i)*0.5)}},
		})
	}
	s := Snapshot{
		Disks:     []Disk{{ID: "0", Model: "X", Health: "Healthy", Wear: num(66.5)}},
		Volumes:   []Volume{{ID: "C:", Size: num(100), Free: num(27)}},
		Batteries: []Battery{{DesignCapacity: num(100), FullCapacity: num(83.5)}},
	}
	got := Analyze(testNow, s, h, nil)
	for key, want := range map[string]string{
		"disk0/DiskWearForecast/":      "in about 10 weeks",
		"volume-c/VolumeFillingUp/":    "in about 3 weeks",
		"battery/BatteryWearForecast/": "in about 10 weeks",
	} {
		if msg := find(t, got, key).Message; !strings.Contains(msg, want) {
			t.Errorf("%s = %q, want %q", key, msg, want)
		}
	}
}

func TestTrendNeedsDaysAndAFit(t *testing.T) {
	h := NewHistory()
	for i := range 6 {
		h.Days[testNow.AddDate(0, 0, -i).Format(dayLayout)] = map[string]float64{"a": float64(i)}
	}
	if _, ok := h.Trend("a", testNow); ok {
		t.Fatal("six days gave a trend")
	}
	for i, v := range []float64{10, 90, 15, 80, 20, 70, 12, 85} {
		h.Days[testNow.AddDate(0, 0, -i).Format(dayLayout)] = map[string]float64{"b": v}
	}
	if rate, ok := h.Trend("b", testNow); ok {
		t.Fatalf("noise gave a trend of %v", rate)
	}
}

func TestEventFindings(t *testing.T) {
	old := events("disk", 7, 50)
	for i := range old {
		old[i].Time = testNow.AddDate(0, 0, -8)
	}
	s := Snapshot{Events: slices.Concat(old,
		events("Microsoft-Windows-WHEA-Logger", 47, 5),
		events("Microsoft-Windows-WER-SystemErrorReporting", 1001, 2, "0x0000009f (0x3, 0x0)"),
		events("Application Error", 1000, 4, `C:\Users\alice\app\editor.exe`),
		events("Service Control Manager", 7034, 3, "Print Spooler"),
	)}
	got := Analyze(testNow, s, NewHistory(), func(d string) (string, bool) { return "spooler", d == "Print Spooler" })
	want := []string{"memory/MemoryErrorsCorrected/", "spooler/ServiceCrashes/Print Spooler",
		"system/ProgramCrashes/editor.exe", "system/SystemCrash/"}
	if !slices.Equal(keys(got), want) {
		t.Fatalf("findings = %q, want %q", keys(got), want)
	}
	if msg := find(t, got, "system/SystemCrash/").Message; !strings.Contains(msg, "stop codes 0x0000009f") {
		t.Errorf("crash = %q", msg)
	}
	for _, f := range got {
		if strings.Contains(f.Message, "alice") || strings.Contains(f.Key(), "alice") {
			t.Errorf("a user's path left the machine: %q", f.Message)
		}
	}
}

func TestRemovableDisksAreIgnored(t *testing.T) {
	s := Snapshot{Disks: []Disk{{ID: "1", Bus: "USB", Health: "Unhealthy"}}}
	if got := Analyze(testNow, s, NewHistory(), nil); len(got) != 0 {
		t.Fatalf("findings = %q", keys(got))
	}
	for _, c := range Components(s) {
		if c.Name == "disk1" {
			t.Fatal("a USB disk became an application")
		}
	}
}

func TestMonitorReportsOnceADayAndOnANewLevel(t *testing.T) {
	now := testNow
	free := 8.0
	var sent []Finding
	accept := false
	o := Options{
		Collect: func(context.Context) (Snapshot, error) {
			return Snapshot{Volumes: []Volume{{ID: "C:", Size: num(100), Free: num(free)}}}, nil
		},
		HistoryPath: filepath.Join(t.TempDir(), "health.json"),
		Send: func(f Finding) bool {
			if accept {
				sent = append(sent, f)
			}
			return accept
		},
		Log: logr.Discard(), Now: func() time.Time { return now },
	}
	m := New(o)
	check := func(want int, why string) {
		t.Helper()
		m.Check(context.Background())
		if len(sent) != want {
			t.Fatalf("%s: %d sent, want %d", why, len(sent), want)
		}
	}
	check(0, "not connected")
	accept = true
	m.flush()
	if len(sent) != 1 {
		t.Fatalf("after connecting: %d sent, want 1", len(sent))
	}
	now = now.Add(time.Hour)
	check(1, "same level an hour later")
	m = New(o)
	check(1, "after a restart")
	free = 4
	check(2, "a worse level")
	free = 8
	check(2, "back to the better level")
	free = 4
	check(2, "and worse again within the day")
	now = now.Add(25 * time.Hour)
	check(3, "a day later")
}

func TestEventFindingsAreNotRepeatedDaily(t *testing.T) {
	now := testNow
	crashes := 1
	sent := 0
	m := New(Options{
		Collect: func(context.Context) (Snapshot, error) {
			return Snapshot{Events: events("Microsoft-Windows-WER-SystemErrorReporting", 1001, crashes, "0x1")}, nil
		},
		Send: func(Finding) bool { sent++; return true },
		Log:  logr.Discard(), Now: func() time.Time { return now },
	})
	check := func(want int, why string) {
		t.Helper()
		m.Check(context.Background())
		if sent != want {
			t.Fatalf("%s: %d sent, want %d", why, sent, want)
		}
	}
	check(1, "the first crash")
	now = now.Add(25 * time.Hour)
	check(1, "the same crash a day later")
	crashes = 2
	check(2, "a second crash")
}

func TestWatchEmitsComponentsAndChanges(t *testing.T) {
	health := "Healthy"
	m := New(Options{Log: logr.Discard(), Collect: func(context.Context) (Snapshot, error) {
		return Snapshot{Disks: []Disk{{ID: "0", Health: health}}}, nil
	}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan push.AppEvent, 32)
	m.Check(ctx)
	go func() { _ = m.Watch(ctx, func(e push.AppEvent) { got <- e }) }()
	wait := func(name string) push.AppEvent {
		t.Helper()
		for {
			select {
			case e := <-got:
				if e.Name == name {
					return e
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("no event for %s", name)
			}
		}
	}
	if !wait("disk0").Ready {
		t.Fatal("a healthy disk is not ready")
	}
	health = "Unhealthy"
	m.Check(ctx)
	if wait("disk0").Ready {
		t.Fatal("an unhealthy disk is ready")
	}
}

func TestAFindingSentOnALostConnectionIsSentAgain(t *testing.T) {
	connection, up, sent := uint64(1), true, 0
	m := New(Options{
		Collect: func(context.Context) (Snapshot, error) {
			return Snapshot{Events: events("Microsoft-Windows-WER-SystemErrorReporting", 1001, 1, "0x1")}, nil
		},
		Send: func(Finding) bool { sent++; return up },
		Link: func() (uint64, bool) { return connection, up },
		Log:  logr.Discard(), Now: func() time.Time { return testNow },
	})
	tick := func() { m.confirm(); m.flush() }
	m.Check(context.Background())
	m.Check(context.Background())
	if sent != 1 {
		t.Fatalf("in flight: %d sends, want 1", sent)
	}
	tick()
	connection = 2 // the socket was dead; the agent reconnected
	tick()
	if sent != 2 {
		t.Fatalf("after a reconnect: %d sends, want 2", sent)
	}
	for range confirmAfter {
		tick()
	}
	connection = 3
	tick()
	m.Check(context.Background())
	if sent != 2 {
		t.Fatalf("after delivery: %d sends, want 2", sent)
	}
}
