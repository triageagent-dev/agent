// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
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
		Volumes:   []Volume{{ID: "C:", Size: num(1000e9), Free: num(500e9)}},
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
			Volumes:   []Volume{{ID: "C:", Size: num(100e9), Free: num((40 - float64(13-i)) * 1e9)}},
			Batteries: []Battery{{DesignCapacity: num(100), FullCapacity: num(90 - float64(13-i)*0.5)}},
		})
	}
	s := Snapshot{
		Disks:     []Disk{{ID: "0", Model: "X", Health: "Healthy", Wear: num(66.5)}},
		Volumes:   []Volume{{ID: "C:", Size: num(100e9), Free: num(27e9)}},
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
	want := []string{"memory/MemoryErrorsCorrected/", "service/ServiceCrashes/Print Spooler",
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

// Every check reaches the core, also one that found nothing; a fresh crash
// makes the computer not ready for a day, a busy app never does.
func TestEachCheckReportsTheComputersStatus(t *testing.T) {
	now := testNow
	var s Snapshot
	m := New(Options{Log: logr.Discard(), Now: func() time.Time { return now },
		Collect: func(context.Context) (Snapshot, error) { return s, nil }})
	check := func(ready bool, note string) {
		t.Helper()
		m.Check(context.Background())
		if got := m.components[componentCheck]; got.Ready != ready || got.Note != note {
			t.Fatalf("status = %v %q, want %v %q", got.Ready, got.Note, ready, note)
		}
	}
	check(true, "checked 2026-03-20 12:00 UTC, findings: 0")
	now = now.Add(15 * time.Minute)
	check(true, "checked 2026-03-20 12:15 UTC, findings: 0")
	for range 20 {
		m.Count("demo", AppErrors)
	}
	s.Events = events("Service Control Manager", 7031, 3, "Print Spooler")
	// No service list here, so the crashes are the system's own: that part
	// says them and is not ready.
	check(true, `checked 2026-03-20 12:15 UTC, findings: 2, serious: 1 (service "Print Spooler" stopped unexpectedly 3 times in the last 7 days)`)
	if got := m.components[ComponentSystem]; got.Ready || got.Note != `service "Print Spooler" stopped unexpectedly 3 times in the last 7 days` {
		t.Fatalf("system = %v %q", got.Ready, got.Note)
	}
	// A service that is an application of its own is not a part read here:
	// the check carries its crashes.
	if _, elsewhere := Components(s, nil, []Finding{{Component: "spooler", Serious: true, Message: "x"}}); elsewhere != 1 {
		t.Fatalf("elsewhere = %d", elsewhere)
	}
	now = testNow.Add(23*time.Hour + time.Minute) // the crashes were an hour before testNow
	check(true, "checked 2026-03-21 11:01 UTC, findings: 1")
	s.Volumes = []Volume{{ID: "C:", Size: num(100e9), Free: num(4e9)}}
	// The full volume says so itself; the check is not the part at fault.
	check(true, "checked 2026-03-21 11:01 UTC, findings: 2, serious: 1 (volume C: has 4.0 GB free (4.0%))")
	if got := m.components["volume-c"]; got.Ready || got.Note != "volume C: has 4.0 GB free (4.0%)" {
		t.Fatalf("volume = %v %q", got.Ready, got.Note)
	}
}

// Each part of the computer says what it measures, and the processor and the
// network say what happened between two checks.
func TestPartsSayTheirFigures(t *testing.T) {
	now := testNow
	load := func(cpu, in, out float64) *Load {
		return &Load{CPUSeconds: num(cpu), Cores: 4, MemoryTotal: num(16e9), MemoryUsed: num(4e9), NetIn: num(in), NetOut: num(out)}
	}
	s := Snapshot{Load: load(100, 1e6, 2e6),
		Disks:     []Disk{{ID: "0", Health: "Healthy", Wear: num(3), Temperature: num(46)}},
		Volumes:   []Volume{{ID: "C:", Size: num(100e9), Free: num(40e9)}},
		Batteries: []Battery{{DesignCapacity: num(5000), FullCapacity: num(4000), CycleCount: num(415)}}}
	m := New(Options{Log: logr.Discard(), Now: func() time.Time { return now },
		Collect: func(context.Context) (Snapshot, error) { return s, nil }})
	note := func(name string) string { t.Helper(); return m.components[name].Note }
	m.Check(context.Background())
	for name, want := range map[string]string{
		"memory": "25% of 16.0 GB in use", "cpu": "", "network": "",
		"disk0": "healthy, 3% worn, 46 C", "volume-c": "40% free (40.0 GB of 100.0 GB)",
		"battery": "holds 80% of its design capacity after 415 charge cycles",
	} {
		if got := note(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	// 15 minutes later: 360 of 3600 core-seconds used, 9 MB in, 900 kB out.
	now, s.Load = now.Add(15*time.Minute), load(460, 10e6, 2.9e6)
	m.Check(context.Background())
	if got, want := note("cpu"), "10% of 4 cores in use, on average over the last 15 min"; got != want {
		t.Errorf("cpu = %q, want %q", got, want)
	}
	if got, want := note("network"), "received 10 kB/s and sent 1 kB/s on average over the last 15 min (9.0 MB in, 900 kB out)"; got != want {
		t.Errorf("network = %q, want %q", got, want)
	}
	// A restart sets the counters back: no average is made of that.
	now, s.Load = now.Add(15*time.Minute), load(5, 1e3, 1e3)
	m.Check(context.Background())
	if note("cpu") != "" || note("network") != "" {
		t.Errorf("after a restart: cpu %q, network %q", note("cpu"), note("network"))
	}
}

func TestLoadIsReadFromLinuxAndMacText(t *testing.T) {
	if v, ok := procStatBusy("cpu  100 0 50 800 30 0 20 0 0 0\ncpu0 1 2 3 4\n", 100); !ok || v != 1.7 {
		t.Errorf("busy = %v %v", v, ok)
	}
	total, used, ok := procMeminfo("MemTotal:       2000 kB\nMemFree:  100 kB\nMemAvailable:    500 kB\n")
	if !ok || total != 2000*1024 || used != 1500*1024 {
		t.Errorf("memory = %v %v %v", total, used, ok)
	}
	in, out, ok := procNetDev("Inter-|   Receive\n face |bytes\n    lo: 999 1 0 0 0 0 0 0 999 1 0 0 0 0 0 0\n  ens4: 5000 9 0 0 0 0 0 0 700 8 0 0 0 0 0 0\ndocker0: 50 1 0 0 0 0 0 0 50 1 0 0 0 0 0 0\n")
	if !ok || in != 5000 || out != 700 {
		t.Errorf("network = %v %v %v", in, out, ok)
	}
	if v, ok := psCPUSeconds("  0:01.50\n 12:00.00\n1-00:00:10\n   TIME\n"); !ok || v != 1.5+720+86410 {
		t.Errorf("ps = %v %v", v, ok)
	}
}

// As the agent starts, the service list may not be there yet: the finding is
// the same one under either application.
func TestARestartDoesNotRepeatAServiceFinding(t *testing.T) {
	known, sent := true, 0
	o := Options{
		HistoryPath: filepath.Join(t.TempDir(), "health.json"),
		Collect: func(context.Context) (Snapshot, error) {
			return Snapshot{Events: events("Service Control Manager", 7031, 3, "Print Spooler")}, nil
		},
		Service: func(string) (string, bool) { return "spooler", known },
		Send:    func(Finding) bool { sent++; return true },
		Log:     logr.Discard(), Now: func() time.Time { return testNow },
	}
	New(o).Check(context.Background())
	for _, known = range []bool{false, true} {
		New(o).Check(context.Background())
	}
	if sent != 1 {
		t.Fatalf("%d sent, want 1", sent)
	}
}

func TestRemovableDisksAreIgnored(t *testing.T) {
	s := Snapshot{Disks: []Disk{{ID: "1", Bus: "USB", Health: "Unhealthy"}}}
	if got := Analyze(testNow, s, NewHistory(), nil); len(got) != 0 {
		t.Fatalf("findings = %q", keys(got))
	}
	parts, _ := Components(s, nil, nil)
	for _, c := range parts {
		if c.Name == "disk1" {
			t.Fatal("a USB disk became an application")
		}
	}
}

func TestMonitorReportsOnceADayAndOnANewLevel(t *testing.T) {
	now := testNow
	free := 4.5
	var sent []Finding
	accept := false
	o := Options{
		Collect: func(context.Context) (Snapshot, error) {
			return Snapshot{Volumes: []Volume{{ID: "C:", Size: num(100e9), Free: num(free * 1e9)}}}, nil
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
	m.beat() // it ran until now
	m.save()
	m = New(o)
	check(1, "after a restart")
	free = 2.5
	check(2, "a worse level")
	free = 4.5
	check(2, "back to the better level")
	free = 2.5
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

// A failing disk logs without end; the computer is not read without end.
func TestPokesShareReadings(t *testing.T) {
	var reads atomic.Int32
	m := New(Options{
		Collect: func(context.Context) (Snapshot, error) { reads.Add(1); return Snapshot{}, nil },
		Log:     logr.Discard(),
	})
	m.settle, m.gap = 10*time.Millisecond, 300*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = m.Run(ctx) }()
	for start := time.Now(); time.Since(start) < 150*time.Millisecond; time.Sleep(time.Millisecond) {
		m.Poke()
	}
	if n := reads.Load(); n != 2 {
		t.Fatalf("%d readings, want the first and one for the faults", n)
	}
	for deadline := time.Now().Add(2 * time.Second); reads.Load() < 3; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the faults after the reading were forgotten")
		}
	}
}

func TestIsFault(t *testing.T) {
	if !IsFault(Event{Provider: "Disk", ID: 153}) || IsFault(Event{Provider: "disk", ID: 9999}) ||
		IsFault(Event{Provider: "Service Control Manager", ID: 7000}) {
		t.Error("a fault is a provider and one of its ids")
	}
}

func TestAnUnusualDayOfAnApplicationIsAFinding(t *testing.T) {
	now := testNow
	var sent []Finding
	m := New(Options{
		Collect: func(context.Context) (Snapshot, error) { return Snapshot{}, nil },
		Send:    func(f Finding) bool { sent = append(sent, f); return true },
		Log:     logr.Discard(), Now: func() time.Time { return now },
	})
	day := func(errors int) {
		for range errors {
			m.Count("erp.client", AppErrors)
		}
		m.Check(context.Background())
	}
	for range 5 {
		day(8)
		now = now.Add(24 * time.Hour)
	}
	day(20)
	if len(sent) != 0 {
		t.Fatalf("sent %+v: 20 is under three usual days of 8", sent)
	}
	day(10)
	if len(sent) != 1 || sent[0].Component != "erp.client" || sent[0].Reason != "AppErrorsRising" ||
		sent[0].Message != "erp.client logged 30 errors today; a usual day has 8" {
		t.Fatalf("sent %+v", sent)
	}
	day(1)
	if len(sent) != 1 {
		t.Fatal("one more error was reported again")
	}
	day(10)
	if len(sent) != 2 {
		t.Fatal("a doubling was not reported")
	}
	now = now.Add(24 * time.Hour)
	day(9)
	if len(sent) != 2 {
		t.Fatal("a quiet day was reported")
	}
}

// Windows logs a service it ends at shutdown as one that stopped
// unexpectedly: four restarts of a healthy computer made it degraded.
func TestAServiceEndedByAShutdownDidNotCrash(t *testing.T) {
	at := func(d time.Duration) time.Time { return testNow.Add(-24*time.Hour + d) }
	stop := func(d time.Duration) Event {
		return Event{Provider: "Service Control Manager", ID: 7031, Time: at(d), Data: []string{"OpenSSH SSH Server", "1"}}
	}
	shutdown := Event{Provider: "User32", ID: 1074, Time: at(0)}
	name := func(d string) (string, bool) { return "sshd", true }
	// The same second as the shutdown, and twice while it ran.
	ended := []Event{stop(0), stop(8 * time.Second), stop(13 * time.Second), shutdown}
	if got := Analyze(testNow, Snapshot{Events: ended}, NewHistory(), name); len(got) != 0 {
		t.Fatalf("findings = %q, want none", keys(got))
	}
	// Without a shutdown, and long after one, the same stops are crashes.
	for _, evs := range [][]Event{ended[:3], {stop(time.Hour), stop(2 * time.Hour), stop(3 * time.Hour), shutdown}} {
		got := Analyze(testNow, Snapshot{Events: evs}, NewHistory(), name)
		if !slices.Equal(keys(got), []string{"service/ServiceCrashes/OpenSSH SSH Server"}) || !got[0].Serious {
			t.Fatalf("findings = %q", keys(got))
		}
	}
	if IsFault(shutdown) {
		t.Error("a shutdown is read as a fault")
	}
}

// The spot says why the computer was not heard from: what it noted when it
// stopped, when the system started and what the system's log has decide it.
func TestAReturnSaysWhyTheComputerWasAway(t *testing.T) {
	seen := testNow
	back := seen.Add(14 * time.Hour)
	shutdown := []Event{{Kind: KindShutdown, Time: seen.Add(-time.Minute)}}
	for _, c := range []struct {
		name, how string
		boot      time.Time
		events    []Event
		want      string
	}{
		{"told of the shutdown", LeftShutdown, time.Time{}, nil, WhyShutDown},
		{"stopped, then the system started", LeftUnknown, back.Add(-time.Minute), nil, WhyShutDown},
		{"not told, the log has the shutdown", "", time.Time{}, shutdown, WhyShutDown},
		{"not told, the system started", "", back.Add(-time.Minute), nil, WhyPowerLost},
		{"stopped, the system stayed up", LeftStopped, seen.Add(-time.Hour), nil, WhySpotStopped},
		{"not told, the system stayed up", "", seen.Add(-time.Hour), nil, WhySpotDied},
	} {
		a := returned(seen, c.how, back, c.boot, c.events)
		if a == nil || a.Why != c.want {
			t.Errorf("%s: %+v, want %s", c.name, a, c.want)
		}
	}
	if a := returned(seen, "", seen.Add(2*time.Minute), time.Time{}, nil); a != nil {
		t.Errorf("a restart of the spot was told as an absence: %+v", a)
	}
}

// A computer that slept is told by the gap between two beats, a core that
// could not be reached by the link, and a stop by the note it leaves.
func TestTheSpotNotesSleepLostCoreAndItsStop(t *testing.T) {
	now := testNow
	up := true
	var sent []Finding
	boot := testNow.Add(-48 * time.Hour)
	o := Options{
		Collect:     func(context.Context) (Snapshot, error) { return Snapshot{Boot: &boot}, nil },
		HistoryPath: filepath.Join(t.TempDir(), "health.json"),
		Send:        func(f Finding) bool { sent = append(sent, f); return true },
		Link:        func() (uint64, bool) { return 1, up },
		Log:         logr.Discard(), Now: func() time.Time { return now },
	}
	m := New(o)
	system := func() string {
		t.Helper()
		m.Check(context.Background())
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.components[ComponentSystem].Note
	}
	if got, want := system(), "up since "+boot.Format(stamp); got != want {
		t.Fatalf("system note = %q, want %q", got, want)
	}
	now = now.Add(30 * time.Second)
	if m.beat() {
		t.Fatal("a beat in time found an absence")
	}
	now = now.Add(8 * time.Hour)
	if !m.beat() {
		t.Fatal("eight hours between two beats is not told")
	}
	if got := system(); !strings.Contains(got, "before that the computer was asleep from") {
		t.Fatalf("system note after sleep = %q", got)
	}
	if len(sent) != 0 {
		t.Fatalf("sleep was reported as a finding: %+v", sent)
	}

	up = false
	now = now.Add(30 * time.Second)
	m.beat()
	now = now.Add(20 * time.Minute)
	m.beatAt = now.Add(-30 * time.Second) // it ran all the while
	up = true
	if !m.beat() {
		t.Fatal("twenty minutes without the core is not told")
	}
	system()
	if len(sent) != 1 || sent[0].Reason != "SpotCouldNotConnect" {
		t.Fatalf("sent = %+v, want one SpotCouldNotConnect", sent)
	}

	go func() { _ = m.Watch(t.Context(), func(push.AppEvent) {}) }()
	m.Goodbye(LeftShutdown)
	m.mu.Lock()
	note := m.components[ComponentSystem].Note
	m.mu.Unlock()
	if want := "shut down at " + now.UTC().Format(stamp); note != want {
		t.Fatalf("goodbye note = %q, want %q", note, want)
	}
	m.save()
	now = now.Add(10 * time.Hour)
	m = New(o)
	if got := system(); !strings.Contains(got, "before that the computer was shut down from") {
		t.Fatalf("system note after the return = %q", got)
	}
	if len(sent) != 1 {
		t.Fatalf("a shutdown was reported as a finding: %+v", sent)
	}
}
