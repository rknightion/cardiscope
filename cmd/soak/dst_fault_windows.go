// SPDX-License-Identifier: Apache-2.0

//go:build windows

package main

import "golang.org/x/sys/windows"

var (
	errDSTDiskFull = windows.ERROR_DISK_FULL
	errDSTQuota    = windows.ERROR_DISK_FULL
	errDSTIO       = windows.ERROR_IO_DEVICE
)
