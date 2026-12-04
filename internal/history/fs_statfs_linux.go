// SPDX-License-Identifier: Apache-2.0

//go:build linux

package history

import (
	"fmt"
	"math"

	"golang.org/x/sys/unix"
)

func statFS(path string) (fsStats, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return fsStats{}, err
	}
	if st.Bsize <= 0 {
		return fsStats{}, fmt.Errorf("invalid filesystem block size: %d", st.Bsize)
	}
	bsize := uint64(st.Bsize)
	var freeBytes uint64
	if st.Bavail > math.MaxUint64/bsize {
		freeBytes = math.MaxUint64
	} else {
		freeBytes = st.Bavail * bsize
	}
	return fsStats{
		freeBytes: freeBytes,
		isTmpfs:   st.Type == unix.TMPFS_MAGIC,
	}, nil
}
