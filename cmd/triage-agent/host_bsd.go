// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

//go:build !windows && !linux && !darwin

package main

// newHostPlatform is any other system: the zero platform.
func newHostPlatform() hostPlatform { return hostPlatform{} }
