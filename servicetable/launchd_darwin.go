// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package servicetable

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// daemonDir holds the property lists of installed daemons, each named by its
// label.
const daemonDir = "/Library/LaunchDaemons"

// New returns the table of this Mac's installed daemons. Run as root,
// `launchctl list` reports the system's.
func New() *Table {
	return NewTable(func(ctx context.Context) ([]Service, error) {
		entries, err := os.ReadDir(daemonDir)
		if err != nil {
			return nil, err
		}
		daemons := map[string]bool{}
		for _, e := range entries {
			if label, ok := strings.CutSuffix(e.Name(), ".plist"); ok {
				daemons[label] = true
			}
		}
		out, err := exec.CommandContext(ctx, "/bin/launchctl", "list").Output()
		if err != nil {
			return nil, fmt.Errorf("launchctl list: %w", err)
		}
		return parseLaunchctl(string(out), daemons), nil
	})
}
