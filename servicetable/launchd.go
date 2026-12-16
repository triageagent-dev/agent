// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package servicetable

import (
	"strconv"
	"strings"
)

// parseLaunchctl reads `launchctl list` (pid, last exit status, label) and
// keeps the labels in daemons: the services somebody installed, not the
// system's own hundreds. A pid of "-" is a job that is not running; it failed
// when its last status is an error. A negative status is the signal that
// ended it, and SIGTERM or SIGKILL is how a job is stopped on purpose.
func parseLaunchctl(out string, daemons map[string]bool) []Service {
	var services []Service
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) != 3 || !daemons[f[2]] {
			continue
		}
		s := Service{Name: f[2], AutoStart: true}
		if pid, err := strconv.ParseUint(f[0], 10, 32); err == nil {
			s.PID = uint32(pid)
		} else {
			s.State = stateStopped
			if status, err := strconv.Atoi(f[1]); err == nil && status != 0 && status != -15 && status != -9 {
				s.ExitCode = 1
			}
		}
		services = append(services, s)
	}
	return services
}
