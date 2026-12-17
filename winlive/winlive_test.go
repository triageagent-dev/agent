// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package winlive

import (
	"context"
	"encoding/binary"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/metricset"
)

func byDisplay(m map[string]string) Names {
	return Names{Display: func(d string) (string, bool) { a, ok := m[d]; return a, ok }}
}

func TestLineOf(t *testing.T) {
	services := byDisplay(map[string]string{"Print Spooler": "spooler"})
	l, ok := LineOf(hosthealth.Event{Provider: "Service Control Manager", ID: 7034, Level: 2, Data: []string{"Print Spooler", "1"}},
		services, []string{"spooler"})
	if !ok || l.Service != "spooler" || l.Priority != 3 || l.Message != "Service Control Manager event 7034: Print Spooler | 1" {
		t.Fatalf("line = %+v %v", l, ok)
	}
	l, ok = LineOf(hosthealth.Event{Provider: "MSSQLSERVER", ID: 9, Level: 3, Data: []string{`C:\Users\alice\db.mdf`, ""}},
		services, []string{"mssqlserver"})
	if !ok || l.Service != "mssqlserver" || l.Priority != 4 || l.Message != "MSSQLSERVER event 9: db.mdf" {
		t.Fatalf("line = %+v %v", l, ok)
	}
	l, ok = LineOf(hosthealth.Event{Provider: "Application Error", ID: 1000, Level: 2, Data: []string{"Editor.exe"}},
		Names{}, []string{"editor.exe"})
	if !ok || l.Service != "editor.exe" {
		t.Fatalf("a marked program = %+v %v", l, ok)
	}
	if l, ok = LineOf(hosthealth.Event{Provider: "disk", ID: 7, Level: 2}, Names{}, nil); !ok || l.Service != systemService {
		t.Fatalf("a disk fault = %+v %v", l, ok)
	}
	for _, e := range []hosthealth.Event{
		{Provider: "Application Error", ID: 1000, Level: 2, Data: []string{"other.exe"}},
		{Provider: "SomeApp", ID: 1, Level: 2},
		{Provider: "disk", ID: 9999, Level: 3},
		{Provider: "Service Control Manager", ID: 7034, Level: 2, Data: []string{"Unwatched"}},
	} {
		if l, ok := LineOf(e, services, []string{"spooler"}); ok {
			t.Errorf("an unwatched event was kept: %+v", l)
		}
	}
}

func TestRoute(t *testing.T) {
	for in, want := range map[string]string{
		"http://host:80/Api/Users/12345?token=x":     "/api/users/:id",
		"https://h/a/b/c/d/e":                        "/a/b/c",
		"http://h":                                   "/",
		"/orders/3f2a9c1e-77aa-4b1e-9d3e-0123456789": "/orders/:id",
		"/u/alice@example.com":                       "/u/:id",
	} {
		if got := Route(in); got != want {
			t.Errorf("Route(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestRequests(t *testing.T) {
	r := NewRequests("laptop")
	at := time.Now()
	key := func(n byte) [16]byte { return [16]byte{n} }
	for i := range byte(3) {
		r.Add(HTTPEvent{Key: key(i), Start: true, At: at})
		r.Add(HTTPEvent{Key: key(i), At: at, Queue: "DefaultAppPool", URL: "http://h/api/1", Method: "GET"})
		r.Add(HTTPEvent{Key: key(i), At: at.Add(30 * time.Millisecond), Status: 500})
		// A second event with a status, and one for a request never seen.
		r.Add(HTTPEvent{Key: key(i), At: at.Add(time.Second), Status: 500})
	}
	rms, err := r.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m := metricset.FromOTLP(rms).Get("http.server.request.duration")
	if m == nil || len(m.Points) != 1 {
		t.Fatalf("metric = %+v", m)
	}
	p := m.Points[0]
	if p.Value != 3 || p.Attr("service.name") != "defaultapppool" || p.Attr("k8s.namespace.name") != "laptop" ||
		p.Attr("http.response.status_code") != "500" || p.Attr("http.route") != "/api/:id" || p.Attr("http.request.method") != "GET" {
		t.Fatalf("point = %+v", p)
	}
	last := p.Buckets[len(p.Buckets)-1]
	if last.CumulativeCount != 3 {
		t.Fatalf("buckets = %+v", p.Buckets)
	}
}

func TestETWLayout(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("the layouts are the 64-bit ones")
	}
	var (
		p traceProperties
		l traceLogfile
		e eventRecord
	)
	for name, got := range map[string][2]uintptr{
		"WNODE_HEADER":             {unsafe.Sizeof(p.Wnode), 48},
		"EVENT_TRACE_PROPERTIES":   {unsafe.Sizeof(p), 120},
		"LoggerNameOffset":         {unsafe.Offsetof(p.LoggerNameOffset), 116},
		"EVENT_TRACE_LOGFILEW":     {unsafe.Sizeof(l), 448},
		"LogfileHeader":            {unsafe.Offsetof(l.logfileHeader), 120},
		"BufferCallback":           {unsafe.Offsetof(l.BufferCallback), 400},
		"EventRecordCallback":      {unsafe.Offsetof(l.EventCallback), 424},
		"Context":                  {unsafe.Offsetof(l.Context), 440},
		"EVENT_RECORD":             {unsafe.Sizeof(e), 112},
		"ActivityId":               {unsafe.Offsetof(e.ActivityID), 64},
		"UserDataLength":           {unsafe.Offsetof(e.UserDataLength), 86},
		"PROPERTY_DATA_DESCRIPTOR": {unsafe.Sizeof(propertyDescriptor{}), 16},
	} {
		if got[0] != got[1] {
			t.Errorf("%s = %d, want %d", name, got[0], got[1])
		}
	}
}

func TestLineOfFindsTheApplication(t *testing.T) {
	names := Names{
		Process: func(pid uint32) (string, bool) { return "mssql-prod", pid == 42 },
		Source: func(n string) (string, bool) {
			return "spooler", n == "microsoft-windows-printservice/admin"
		},
	}
	for name, c := range map[string]struct {
		event hosthealth.Event
		want  string
	}{
		"named instance": {hosthealth.Event{Provider: "MSSQL$PROD", Level: 2}, "mssql-prod"},
		"claimed log":    {hosthealth.Event{Provider: "Microsoft-Windows-PrintService", Channel: "Microsoft-Windows-PrintService/Admin", Level: 2}, "spooler"},
		"process":        {hosthealth.Event{Provider: "Some-Component", PID: 42, Level: 2}, "mssql-prod"},
	} {
		if l, ok := LineOf(c.event, names, []string{"mssql-prod", "spooler"}); !ok || l.Service != c.want {
			t.Errorf("%s: %+v %v, want %s", name, l, ok, c.want)
		}
	}
	// A crash report's process is the reporter's, not the program's.
	if l, ok := LineOf(hosthealth.Event{Provider: "Application Error", ID: 1000, PID: 42, Level: 2,
		Data: []string{"other.exe"}}, names, []string{"mssql-prod"}); ok {
		t.Errorf("a crash went to the process that reported it: %+v", l)
	}
}

func TestClean(t *testing.T) {
	people := People([]string{"alice", "Bob Stone", "MSSQLSERVER"}, []string{"mssqlserver"})
	for in, want := range map[string]string{
		`CORP\jdoe`:                                  "***",
		`CORP\John Doe`:                              "***",
		`C:\Users\jdoe`:                              "***",
		`C:\Users\John Doe`:                          "***",
		`C:\Users\jdoe\db.mdf`:                       "db.mdf",
		`C:\Program Files\App\a.dll`:                 "a.dll",
		`\\files\home\q3.xlsx`:                       "q3.xlsx",
		`\Device\Harddisk0\DR0`:                      "DR0",
		"alice":                                      "***",
		"for alice, alice and bob stone.":            "for ***, *** and ***.",
		"malice in MSSQLSERVER":                      "malice in MSSQLSERVER",
		`Login failed for user 'CORP\j doe'.`:        "Login failed for user ***.",
		`denied to CORP\jdoe on port 80`:             "denied to *** on port 80",
		"S-1-5-21-1004336348-1177238915-1001x":       "***x",
		"Print Spooler":                              "Print Spooler",
		`open C:\Users\jdoe\orders.db for CORP\jdoe`: "open orders.db for ***",
		`open C:\data\orders.db for CORP\jdoe`:       "open orders.db for ***",
		`folder C:\data for CORP\jdoe.smith`:         "folder data for ***",
		`C:\Users\jdoe for CORP\bob`:                 "***",
		`C:\Users\John Doe\orders.db`:                "***",
		`C:\My Stuff\jdoe`:                           "My ***",
		`\\files\home for CORP\jdoe`:                 "home for ***",
	} {
		if got := clean(in, people); got != want {
			t.Errorf("clean(%q) = %q, want %q", in, got, want)
		}
	}
	if People(nil, nil) != nil {
		t.Error("no names must mask nothing")
	}
}

func count(r *Requests) (n uint64, seconds float64) {
	for _, h := range r.series {
		n, seconds = n+h.count, seconds+h.sum
	}
	return n, seconds
}

// The system goes on writing events after the answer, and uses keys again.
func TestRequestsUnderLoad(t *testing.T) {
	r := NewRequests("l")
	at := time.Now()
	for i := range 3 * maxInFlight {
		var k [16]byte
		binary.LittleEndian.PutUint32(k[:], uint32(i+1))
		a := at.Add(time.Duration(i) * 10 * time.Millisecond)
		r.Add(HTTPEvent{Key: k, Start: true, At: a})
		r.Add(HTTPEvent{Key: k, At: a.Add(5 * time.Millisecond), Status: 200})
		r.Add(HTTPEvent{Key: k, At: a.Add(6 * time.Millisecond)})
	}
	if n, _ := count(r); n != 3*maxInFlight || len(r.open) != 0 {
		t.Errorf("counted %d, left open %d", n, len(r.open))
	}

	r = NewRequests("l")
	k := [16]byte{1}
	r.Add(HTTPEvent{Key: k, Start: true, At: at}) // never answered
	r.Add(HTTPEvent{Key: k, Start: true, At: at.Add(time.Minute)})
	r.Add(HTTPEvent{Key: k, At: at.Add(time.Minute + 5*time.Millisecond), Status: 200})
	if n, s := count(r); n != 1 || s > 0.01 {
		t.Errorf("a key used again: %d requests, %.3f s", n, s)
	}
	r.Add(HTTPEvent{Key: k, Start: true, At: at})
	r.Add(HTTPEvent{Key: k, End: true, At: at})
	if len(r.open) != 0 {
		t.Error("a cached answer left its request open")
	}
}

func TestFailedRequestsAreTold(t *testing.T) {
	r := NewRequests("l")
	var got []string
	r.Watched = func(s string) bool { return s == "pool" }
	r.Failed = func(s, m, route string, status int) { got = append(got, RequestWarning(s, m, route, status).Message) }
	for i, c := range []struct {
		queue  string
		status int
	}{{"pool", 503}, {"pool", 404}, {"other", 500}} {
		k := [16]byte{byte(i + 1)}
		r.Add(HTTPEvent{Key: k, Start: true})
		r.Add(HTTPEvent{Key: k, URL: "http://h/api/7", Method: "GET"})
		r.Add(HTTPEvent{Key: k, Queue: c.queue, Status: c.status})
	}
	if !slices.Equal(got, []string{"GET /api/:id answered 503"}) {
		t.Errorf("told %q", got)
	}
}

func TestReporter(t *testing.T) {
	now := time.Now()
	up := true
	var sent []string
	r := NewReporter(func(w Warning) bool {
		if up {
			sent = append(sent, w.App+": "+w.Message)
		}
		return up
	})
	r.now = func() time.Time { return now }
	expect := func(why string, want ...string) {
		t.Helper()
		r.flush()
		if !slices.Equal(sent, want) {
			t.Fatalf("%s: sent %q, want %q", why, sent, want)
		}
		sent = nil
	}
	w := Warning{App: "a", Reason: "ErrorLogged", Key: "x/1", Message: "m"}
	r.Add(w)
	expect("one error", "a: m")
	for range 3 {
		r.Add(w)
	}
	expect("its repeats wait")
	now = now.Add(repeatMin)
	expect("and go as one", "a: m (3 times)")
	up = false
	r.Add(Warning{App: "b", Message: "n"})
	expect("no connection")
	up = true
	expect("sent once there is one", "b: n")
	now = now.Add(4 * repeatMax)
	r.flush()
	if len(r.kinds) != 0 {
		t.Errorf("%d quiet kinds are kept", len(r.kinds))
	}
	for i := range 3 * reportBurst {
		r.Add(Warning{App: "a", Key: strconv.Itoa(i), Message: "m"})
	}
	r.flush()
	if len(sent) != reportBurst {
		t.Errorf("a storm sent %d at once, want %d", len(sent), reportBurst)
	}
	now = now.Add(reportRefill)
	r.flush()
	if len(sent) != reportBurst+1 {
		t.Errorf("a minute later %d, want one more", len(sent))
	}
}

func TestWhile(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var wanted atomic.Bool
	var running, starts atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		While(ctx, time.Millisecond, wanted.Load, func(ctx context.Context) {
			starts.Add(1)
			running.Add(1)
			defer running.Add(-1)
			<-ctx.Done()
		})
	}()
	wait := func(why string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Second); !ok(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal(why)
			}
		}
	}
	time.Sleep(20 * time.Millisecond)
	if starts.Load() != 0 {
		t.Fatal("ran with nothing wanted")
	}
	wanted.Store(true)
	wait("did not start", func() bool { return running.Load() == 1 })
	wanted.Store(false)
	wait("did not stop", func() bool { return running.Load() == 0 })
	wanted.Store(true)
	wait("did not start again", func() bool { return running.Load() == 1 })
	cancel()
	<-done
	if running.Load() != 0 || starts.Load() != 2 {
		t.Fatalf("running %d, starts %d", running.Load(), starts.Load())
	}
}

// The events Windows Server 2025 writes for a page, a missing page and a page
// of a stopped application pool, over one connection.
func TestRequestsAsWindowsWritesThem(t *testing.T) {
	r := NewRequests("l")
	var failed []string
	r.Failed = func(s, m, route string, status int) {
		failed = append(failed, s+": "+RequestWarning(s, m, route, status).Message)
	}
	at := time.Now()
	for i, events := range [][]HTTPEvent{
		{{Start: true, URL: "http://localhost:80/iisstart.htm", Method: "GET"}, {Queue: "DefaultAppPool"}, {Status: 200}, {Status: 200}},
		{{Start: true, URL: "http://localhost:80/missing/123", Method: "GET"}, {Queue: "DefaultAppPool"}, {Status: 404}},
		{{Start: true, URL: "http://localhost:80/a503", Method: "GET"}, {Queue: "DefaultAppPool"}, {Status: 503}},
	} {
		for _, e := range events {
			e.Key, e.At = [16]byte{byte(i + 2)}, at
			r.Add(e)
		}
	}
	if n, _ := count(r); n != 3 || len(r.open) != 0 {
		t.Errorf("counted %d, left open %d", n, len(r.open))
	}
	if !slices.Equal(failed, []string{"defaultapppool: GET /a503 answered 503"}) {
		t.Errorf("failed = %q", failed)
	}
}
