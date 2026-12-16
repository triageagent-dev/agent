// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package push

// secureDir has nothing to add where the directory's mode is honoured.
func secureDir(string) error { return nil }
