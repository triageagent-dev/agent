// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package logexporter

import (
	"os"
	"syscall"
)

// openNoFollow opens a host log file: a symlink fails with ELOOP and a FIFO
// does not hang the open.
func openNoFollow(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
}

// fileIno extracts the inode from an os.FileInfo via its platform Sys() value.
// syscall.Stat_t.Ino is present (as uint64) on Linux and Darwin.
func fileIno(fi os.FileInfo) (uint64, bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return uint64(st.Ino), true
}
