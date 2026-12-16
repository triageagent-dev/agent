// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"time"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/svc"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/triageagent-dev/agent/hosthealth"
	"github.com/triageagent-dev/agent/hostunits"
	"github.com/triageagent-dev/agent/nodeexporter"
	"github.com/triageagent-dev/agent/sensorstream"
	"github.com/triageagent-dev/agent/servicetable"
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
