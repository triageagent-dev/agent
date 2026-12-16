// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows && !linux && !darwin

package hosthealth

import (
	"context"
	"errors"
)

// Native reads this computer. Windows, Linux and macOS are read.
func Native(context.Context) (Snapshot, error) {
	return Snapshot{}, errors.New("hardware health is not read on this system")
}
