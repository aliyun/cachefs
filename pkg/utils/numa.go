/*
 * Copyright 2026 Alibaba Cloud, Inc. or its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package utils

import (
	"unsafe"

	"golang.org/x/sys/unix"
)

// NUMA policy values accepted by --buffer-numa-policy.
const (
	NumaPolicyAuto       = "auto"
	NumaPolicyInterleave = "interleave"
	NumaPolicyPreferred  = "preferred"
)

// mbind modes from linux/mempolicy.h.
const (
	mpolDefault       = 0
	mpolInterleave    = 3
	mpolPreferredMany = 5
)

// mbindBuffer applies a NUMA memory policy to buf. The node mask covers all
// possible nodes; the kernel filters out nodes that don't exist or have no
// memory, so no node detection is needed.
func mbindBuffer(buf []byte, mode int) error {
	if len(buf) == 0 {
		return nil
	}
	mask := ^uint64(0)
	_, _, errno := unix.Syscall6(
		unix.SYS_MBIND,
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(len(buf)),
		uintptr(mode),
		uintptr(unsafe.Pointer(&mask)),
		64, // maxnode
		0,  // flags
	)
	if errno != 0 {
		return errno
	}
	return nil
}

// probeNumaPolicy tests whether the kernel supports the given mbind mode.
func probeNumaPolicy(mode int) error {
	buf, err := unix.Mmap(-1, 0, pageSize, unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_ANONYMOUS|unix.MAP_PRIVATE)
	if err != nil {
		return err
	}
	defer unix.Munmap(buf)
	return mbindBuffer(buf, mode)
}

// resolveNumaMode maps a policy string to an mbind mode.
func resolveNumaMode(policy string) int {
	switch policy {
	case NumaPolicyInterleave:
		return mpolInterleave
	case NumaPolicyPreferred:
		return mpolPreferredMany
	default:
		return mpolDefault
	}
}
