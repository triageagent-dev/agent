// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
	"golang.org/x/sys/windows/svc"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/hostunits"
	"github.com/triageagent-dev/agent/logexporter"
	"github.com/triageagent-dev/agent/nodeexporter"
	"github.com/triageagent-dev/agent/sensorstream"
	"github.com/triageagent-dev/agent/servicetable"
	"github.com/triageagent-dev/agent/winlive"
)

// windowsServiceName is the name packaging/windows/install.ps1 registers.
const windowsServiceName = "triage-spot"

// servicePoll is how often the service list is read; Windows sends no change
// signal the agent listens to.
const servicePoll = time.Minute

// defaultHostJoinStateDir is under ProgramData; the agent limits who reads it.
var defaultHostJoinStateDir = filepath.Join(programData(), windowsServiceName, "join")

func programData() string {
	if d := os.Getenv("ProgramData"); d != "" {
		return d
	}
	return `C:\ProgramData`
}

// newHostPlatform is Windows (ADR-0024): services from the service manager,
// their processes for USE, hardware health from the system's own calls.
func newHostPlatform() hostPlatform {
	table := servicetable.New()
	return hostPlatform{
		services: func(context.Context) (hostunits.Bus, error) { return table, nil },
		poll:     servicePoll,
		use: func(o hostOptions, units func() []string) sensorstream.RoleSource {
			return nodeexporter.NewProcesses(nodeexporter.ProcessOptions{
				NodeName: o.cluster, Namespace: o.namespace,
				PIDs:          func() map[string]uint32 { return table.PIDs(units()) },
				Read:          nodeexporter.ReadProcess,
				MemTotalBytes: nodeexporter.TotalMemoryBytes(),
				Cores:         runtime.NumCPU(),
			})
		},
		health:               &platformHealth{collect: hosthealth.Native, service: table.App},
		noJournal:            true,
		foldNames:            true,
		namespaceFromCluster: true,
		programs:             servicetable.Programs,
		logs:                 windowsLogs(table),
		requests:             windowsRequests,
		describe:             describeWindows,
	}
}

// describeWindows reads what the computer is from the registry.
func describeWindows() computer {
	read := func(path string, names ...string) []string {
		out := make([]string, len(names))
		k, err := registry.OpenKey(registry.LOCAL_MACHINE, path, registry.QUERY_VALUE)
		if err != nil {
			return out
		}
		defer func() { _ = k.Close() }()
		for i, n := range names {
			if v, _, err := k.GetStringValue(n); err == nil {
				out[i] = strings.TrimSpace(v)
			}
		}
		return out
	}
	bios := read(`HARDWARE\DESCRIPTION\System\BIOS`, "SystemManufacturer", "SystemProductName")
	cpu := read(`HARDWARE\DESCRIPTION\System\CentralProcessor\0`, "ProcessorNameString")
	system := read(`SOFTWARE\Microsoft\Windows NT\CurrentVersion`, "ProductName", "DisplayVersion")
	v := windows.RtlGetVersion()
	c := computer{cpu: cpu[0], version: fmt.Sprintf("%d.%d.%d", v.MajorVersion, v.MinorVersion, v.BuildNumber)}
	c.model = strings.TrimSpace(bios[0] + " " + bios[1])
	if strings.HasPrefix(bios[1], bios[0]) {
		c.model = bios[1]
	}
	// Windows 11 still calls itself 10 there; its builds start at 22000.
	if v.BuildNumber >= 22000 {
		system[0] = strings.Replace(system[0], "Windows 10", "Windows 11", 1)
	}
	c.system = strings.TrimSpace(system[0] + " " + system[1])
	if b := nodeexporter.TotalMemoryBytes(); b > 0 {
		c.memory = fmt.Sprintf("%.0f GB", float64(b)/(1<<30))
	}
	return c
}

// namesTTL is how long what the marks and the account list say is used.
const namesTTL = time.Minute

// claimed is the providers and logs the marks give to applications.
type claimed struct {
	apps     map[string]string // provider or log, lowercase -> application
	channels []string          // the logs among them, to subscribe to
}

func claims(table *servicetable.Table) claimed {
	c := claimed{apps: map[string]string{}}
	add := func(app string, names []string) {
		for _, n := range names {
			c.apps[strings.ToLower(n)] = app
			// A log of a provider is named Provider/Type.
			if strings.Contains(n, "/") {
				c.channels = append(c.channels, n)
			}
		}
	}
	for app, names := range table.Logs() {
		add(app, names)
	}
	for _, p := range servicetable.Programs() {
		add(p.Name, p.Logs)
	}
	return c
}

// windowsLogs counts the event log's entries as Windows pushes them: the
// watched applications' errors and warnings, and the computer's own faults,
// which also have it read again at once (ADR-0024). Each error of a watched
// application is reported as it is written.
func windowsLogs(table *servicetable.Table) func(hostOptions, liveSignals) (sensorstream.RoleSource, func(context.Context) error) {
	return func(o hostOptions, l liveSignals) (sensorstream.RoleSource, func(context.Context) error) {
		log := ctrl.Log.WithName("eventlog")
		claim := cached(namesTTL, func() claimed { return claims(table) })
		people := cached(namesTTL, func() *regexp.Regexp { return winlive.People(servicetable.People(), l.watched()) })
		names := winlive.Names{
			Display: table.App,
			Process: func(pid uint32) (string, bool) {
				if app, ok := table.Process(pid); ok {
					return app, true
				}
				return servicetable.ProgramOf(pid)
			},
			Source: func(name string) (string, bool) { app, ok := claim().apps[name]; return app, ok },
		}
		role, err := logexporter.NewHostLog(logexporter.HostLogOptions{
			Node: o.cluster, Namespace: o.namespace, Units: l.watched,
			Follow: func(ctx context.Context, add func(string, int, string)) error {
				return winlive.Subscribe(ctx, func() []string { return claim().channels },
					func(channel string, err error) {
						log.Error(err, "a log named by a triageagent.dev/logs mark is not followed", "log", channel)
					},
					func(e hosthealth.Event) {
						if hosthealth.IsFault(e) {
							l.onFault()
						}
						known := names
						known.People = people()
						watched := l.watched()
						line, ok := winlive.LineOf(e, known, watched)
						if !ok {
							return
						}
						add(line.Service, line.Priority, line.Message)
						// The computer's own faults are the health findings'.
						if line.Priority == 3 && slices.Contains(watched, line.Service) {
							l.report(winlive.Warning{App: line.Service, Reason: line.Reason, Key: line.Key, Message: line.Message})
						}
					})
			},
		}, log)
		if err != nil {
			setupLog.Error(err, "the event log is not followed")
			return nil, nil
		}
		return role, role.Run
	}
}

// traceRetry is the pause before a failed trace is started again, and how
// often the marks are looked at to start or end it.
const traceRetry = time.Minute

// windowsRequests counts the requests of the system's web server from its
// trace events, for the watched applications. With nothing watched nothing is
// traced.
func windowsRequests(o hostOptions, l liveSignals) (sensorstream.RoleSource, func(context.Context) error) {
	log := ctrl.Log.WithName("webtrace")
	requests := winlive.NewRequests(o.namespace)
	requests.Watched = func(service string) bool { return slices.Contains(l.watched(), service) }
	requests.Skipped = func(service string) {
		log.Info("web requests of an application that is not watched are not counted",
			"application", service, "toWatchIt", `add the key HKLM\SOFTWARE\triageagent.dev\Apps\`+service)
	}
	requests.Failed = func(service, method, route string, status int) {
		l.report(winlive.RequestWarning(service, method, route, status))
	}
	return requests, func(ctx context.Context) error {
		winlive.While(ctx, traceRetry, func() bool { return len(l.watched()) > 0 }, func(ctx context.Context) {
			if err := winlive.Trace(ctx, requests); err != nil {
				log.Error(err, "the web server's requests are not traced")
			}
		})
		return nil
	}
}

// serviceHandler answers the service manager while the agent runs.
type serviceHandler struct {
	cancel context.CancelFunc
	// exited carries the agent's exit code once it has stopped.
	exited chan int
}

// Execute implements svc.Handler.
func (h *serviceHandler) Execute(_ []string, requests <-chan svc.ChangeRequest, status chan<- svc.Status) (bool, uint32) {
	status <- svc.Status{State: svc.Running, Accepts: svc.AcceptStop | svc.AcceptShutdown}
	for {
		select {
		case c := <-requests:
			switch c.Cmd {
			case svc.Interrogate:
				status <- c.CurrentStatus
			case svc.Stop, svc.Shutdown:
				shuttingDown.Store(c.Cmd == svc.Shutdown)
				status <- svc.Status{State: svc.StopPending}
				h.cancel()
				<-h.exited
				return false, 0
			}
		case code := <-h.exited:
			// The agent stopped by itself; a non-zero code lets the service
			// manager's recovery start it again.
			return code != 0, uint32(code)
		}
	}
}

// hostContext ends on the service manager's stop when the agent runs as a
// service, else on Ctrl+C. The returned function reports that it has stopped.
func hostContext() (context.Context, func(code int)) {
	stayOutOfTheWay()
	if isService, err := svc.IsWindowsService(); err != nil || !isService {
		return ctrl.SetupSignalHandler(), func(int) {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &serviceHandler{cancel: cancel, exited: make(chan int, 1)}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		if err := svc.Run(windowsServiceName, h); err != nil {
			setupLog.Error(err, "windows service")
			cancel()
		}
	}()
	return ctx, func(code int) {
		h.exited <- code
		<-finished
	}
}

// stayOutOfTheWay keeps the agent behind the person's own programs: below
// normal priority, two processors at most and a heap collected early.
// (Windows' background mode is not used: it caps the working set so low that
// the agent would page.)
func stayOutOfTheWay() {
	if err := windows.SetPriorityClass(windows.CurrentProcess(), windows.BELOW_NORMAL_PRIORITY_CLASS); err != nil {
		setupLog.Info("could not lower the process priority", "error", err.Error())
	}
	runtime.GOMAXPROCS(min(2, runtime.NumCPU()))
	debug.SetGCPercent(50)
}

// shuttingDown is set when the service manager stops the spot for a shutdown.
var shuttingDown atomic.Bool

// howStopped is what the service manager said.
func howStopped() string {
	if shuttingDown.Load() {
		return hosthealth.LeftShutdown
	}
	return hosthealth.LeftStopped
}
