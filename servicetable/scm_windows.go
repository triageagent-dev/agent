// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package servicetable

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

// configTTL is how long a service's start type is trusted: it changes when
// somebody changes it, and reading it opens the service.
const configTTL = 10 * time.Minute

// perUser matches the instance of a per-user service, which ends in the
// logon session's id.
var perUser = regexp.MustCompile(`_[0-9a-f]{4,}$`)

type config struct {
	auto, triggered bool
	at              time.Time
}

type manager struct {
	mu      sync.Mutex
	configs map[string]config
}

// New returns the table of this computer's services.
func New() *Table {
	m := &manager{configs: map[string]config{}}
	return NewTable(m.list).OptIn()
}

// MarkKey is the annotation's value name, the key Kubernetes workloads carry.
const MarkKey = "triageagent.dev/triage"

// programKey holds the marks of what is not a service: a program, or an IIS
// application pool, one subkey each.
const programKey = `SOFTWARE\triageagent.dev\Apps`

// LogsKey names the event log providers and logs that belong to the marked
// application, where they do not carry its name.
const LogsKey = "triageagent.dev/logs"

func mark(path string) (mark string, logs []string) {
	k, err := registry.OpenKey(registry.LOCAL_MACHINE, path, registry.QUERY_VALUE)
	if err != nil {
		return "", nil
	}
	defer func() { _ = k.Close() }()
	if s, _, err := k.GetStringValue(LogsKey); err == nil {
		logs = ParseLogs(s)
	}
	if s, _, err := k.GetStringValue(MarkKey); err == nil {
		return ParseMark(s), logs
	}
	if n, _, err := k.GetIntegerValue(MarkKey); err == nil {
		return ParseMark(strconv.FormatUint(n, 10)), logs
	}
	return "", logs
}

const profileKey = `SOFTWARE\Microsoft\Windows NT\CurrentVersion\ProfileList`

// People lists the computer's own accounts by the names of their profile
// folders, so they can be masked.
func People() []string {
	k, err := registry.OpenKey(registry.LOCAL_MACHINE, profileKey, registry.ENUMERATE_SUB_KEYS)
	if err != nil {
		return nil
	}
	defer func() { _ = k.Close() }()
	sids, err := k.ReadSubKeyNames(-1)
	if err != nil {
		return nil
	}
	var out []string
	for _, sid := range sids {
		// People's accounts, local or of a domain, and of Entra ID; the
		// others are the system's.
		if !strings.HasPrefix(sid, "S-1-5-21-") && !strings.HasPrefix(sid, "S-1-12-1-") {
			continue
		}
		p, err := registry.OpenKey(registry.LOCAL_MACHINE, profileKey+`\`+sid, registry.QUERY_VALUE)
		if err != nil {
			continue
		}
		path, _, err := p.GetStringValue("ProfileImagePath")
		_ = p.Close()
		if i := strings.LastIndexByte(path, '\\'); err == nil && i >= 0 {
			out = append(out, path[i+1:])
		}
	}
	return out
}

// ProgramOf returns the application name of a running process: its file name.
func ProgramOf(pid uint32) (string, bool) {
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return "", false
	}
	defer func() { _ = windows.CloseHandle(h) }()
	buf := make([]uint16, windows.MAX_LONG_PATH)
	size := uint32(len(buf))
	if err := windows.QueryFullProcessImageName(h, 0, &buf[0], &size); err != nil {
		return "", false
	}
	path := windows.UTF16ToString(buf[:size])
	return AppName(path[strings.LastIndexByte(path, '\\')+1:]), true
}

// Programs lists the marked programs and application pools, by application
// name. A subkey without the value is marked: it was added to be watched.
func Programs() []Program {
	k, err := registry.OpenKey(registry.LOCAL_MACHINE, programKey, registry.ENUMERATE_SUB_KEYS)
	if err != nil {
		return nil
	}
	defer func() { _ = k.Close() }()
	names, err := k.ReadSubKeyNames(-1)
	if err != nil {
		return nil
	}
	var out []Program
	for _, n := range names {
		if m, logs := mark(programKey + `\` + n); m != "false" {
			out = append(out, Program{Name: AppName(n), Logs: logs})
		}
	}
	return out
}

func (m *manager) list(context.Context) ([]Service, error) {
	scm, err := windows.OpenSCManager(nil, nil, windows.SC_MANAGER_CONNECT|windows.SC_MANAGER_ENUMERATE_SERVICE)
	if err != nil {
		return nil, fmt.Errorf("open the service manager: %w", err)
	}
	defer func() { _ = windows.CloseServiceHandle(scm) }()

	var buf []byte
	var needed, count, resume uint32
	var out []Service
	for {
		var ptr *byte
		if len(buf) > 0 {
			ptr = &buf[0]
		}
		err := windows.EnumServicesStatusEx(scm, windows.SC_ENUM_PROCESS_INFO, windows.SERVICE_WIN32,
			windows.SERVICE_STATE_ALL, ptr, uint32(len(buf)), &needed, &count, &resume, nil)
		if count > 0 {
			for _, e := range unsafe.Slice((*windows.ENUM_SERVICE_STATUS_PROCESS)(unsafe.Pointer(ptr)), count) {
				s := Service{
					Name:     windows.UTF16PtrToString(e.ServiceName),
					Display:  windows.UTF16PtrToString(e.DisplayName),
					State:    e.ServiceStatusProcess.CurrentState,
					ExitCode: e.ServiceStatusProcess.Win32ExitCode,
					PID:      e.ServiceStatusProcess.ProcessId,
				}
				s.PerUser = perUser.MatchString(s.Name)
				out = append(out, s)
			}
		}
		if err == nil {
			break
		}
		if !errors.Is(err, windows.ERROR_MORE_DATA) {
			return nil, fmt.Errorf("list services: %w", err)
		}
		buf = make([]byte, max(needed, 64*1024))
	}
	for i := range out {
		c := m.config(scm, out[i].Name)
		out[i].AutoStart, out[i].Triggered = c.auto, c.triggered
		// Read on every listing, so a mark takes effect without a restart.
		out[i].Mark, out[i].Logs = mark(`SYSTEM\CurrentControlSet\Services\` + out[i].Name)
	}
	return out, nil
}

// config reads a service's start type and whether it has a trigger. A
// service that does not let itself be read is not selected by default.
func (m *manager) config(scm windows.Handle, name string) config {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.configs[name]; ok && time.Since(c.at) < configTTL {
		return c
	}
	c := config{at: time.Now()}
	p, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return c
	}
	h, err := windows.OpenService(scm, p, windows.SERVICE_QUERY_CONFIG)
	if err != nil {
		m.configs[name] = c
		return c
	}
	defer func() { _ = windows.CloseServiceHandle(h) }()

	var needed uint32
	_ = windows.QueryServiceConfig(h, nil, 0, &needed)
	if needed > 0 {
		b := make([]byte, needed)
		q := (*windows.QUERY_SERVICE_CONFIG)(unsafe.Pointer(&b[0]))
		if windows.QueryServiceConfig(h, q, needed, &needed) == nil {
			c.auto = q.StartType == windows.SERVICE_AUTO_START
		}
	}
	// The trigger information starts with the number of triggers.
	needed = 0
	_ = windows.QueryServiceConfig2(h, windows.SERVICE_CONFIG_TRIGGER_INFO, nil, 0, &needed)
	if needed >= 4 {
		b := make([]byte, needed)
		if windows.QueryServiceConfig2(h, windows.SERVICE_CONFIG_TRIGGER_INFO, &b[0], needed, &needed) == nil {
			c.triggered = *(*uint32)(unsafe.Pointer(&b[0])) > 0
		}
	}
	m.configs[name] = c
	return c
}
