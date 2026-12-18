// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

// Native reads this Mac: the data volume, the internal disk through
// diskutil, the battery through ioreg, and the diagnostic reports. macOS
// gives no temperature without a private interface.
func Native(ctx context.Context) (Snapshot, error) {
	var s Snapshot
	note := func(part string, err error) {
		if err != nil {
			s.Errors = append(s.Errors, part+": "+err.Error())
		}
	}

	// APFS volumes share their space; the data volume is the person's.
	for _, point := range []string{"/System/Volumes/Data", "/"} {
		var st syscall.Statfs_t
		if err := syscall.Statfs(point, &st); err != nil || st.Blocks == 0 {
			note("volumes", err)
			continue
		}
		size, free := float64(st.Blocks)*float64(st.Bsize), float64(st.Bavail)*float64(st.Bsize)
		s.Volumes = []Volume{{ID: "data", Size: &size, Free: &free}}
		break
	}

	if doc, err := tool(ctx, "/usr/sbin/diskutil", "info", "-plist", "disk0"); err != nil {
		note("disk", err)
	} else {
		s.Disks = []Disk{macDisk("0", doc)}
	}
	if doc, err := tool(ctx, "/usr/sbin/ioreg", "-a", "-r", "-c", "AppleSmartBattery"); err != nil {
		note("battery", err)
	} else if b, ok := macBattery(doc); ok {
		s.Batteries = []Battery{b}
	}

	folders := []string{"/Library/Logs/DiagnosticReports"}
	users, _ := filepath.Glob("/Users/*/Library/Logs/DiagnosticReports")
	for _, dir := range append(folders, users...) {
		if _, err := os.ReadDir(dir); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				note("reports", err)
			}
			continue
		}
		s.Events = append(s.Events, macReports(os.DirFS(dir))...)
	}
	s.Load = readLoad(ctx, note)
	s.Boot = bootTime(note)
	return s, ctx.Err()
}

// tool runs one of the system's own tools by its full path.
func tool(ctx context.Context, path string, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, path, args...).Output()
	if err != nil {
		return "", fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return string(out), nil
}
