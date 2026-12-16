// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package logexporter

import (
	"errors"
	"os"
)

// The file tailer is not used on Windows (ADR-0024): host mode there reads
// the event log and refuses --host-log-files. These let the package build.

func openNoFollow(string) (*os.File, error) {
	return nil, errors.New("host log files are not supported on Windows")
}

func fileIno(os.FileInfo) (uint64, bool) { return 0, false }
