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
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"golang.org/x/sys/unix"
)

func TestResolveNumaMode(t *testing.T) {
	assert.Equal(t, mpolDefault, resolveNumaMode(NumaPolicyAuto))
	assert.Equal(t, mpolDefault, resolveNumaMode(""))
	assert.Equal(t, mpolDefault, resolveNumaMode("invalid"))
	assert.Equal(t, mpolInterleave, resolveNumaMode(NumaPolicyInterleave))
	assert.Equal(t, mpolPreferredMany, resolveNumaMode(NumaPolicyPreferred))
}

// getMempolicyMode queries the NUMA policy of the VMA containing buf.
func getMempolicyMode(t *testing.T, buf []byte) int {
	t.Helper()
	var mode int
	const mpolFAddr = 1 << 1 // MPOL_F_ADDR: query VMA policy for address
	_, _, errno := unix.Syscall6(
		unix.SYS_GET_MEMPOLICY,
		uintptr(unsafe.Pointer(&mode)),
		0, // nodemask (not queried)
		0, // maxnode
		uintptr(unsafe.Pointer(&buf[0])),
		mpolFAddr,
		0,
	)
	if errno != 0 {
		t.Fatalf("get_mempolicy: %v", errno)
	}
	return mode
}

func TestMbindBuffer(t *testing.T) {
	buf, err := unix.Mmap(-1, 0, pageSize, unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_ANONYMOUS|unix.MAP_PRIVATE)
	assert.NoError(t, err)
	defer unix.Munmap(buf)

	// Default policy
	assert.Equal(t, mpolDefault, getMempolicyMode(t, buf))

	// Set interleave. The kernel filters out nonexistent nodes from the
	// all-nodes mask, so this succeeds on any NUMA topology.
	err = mbindBuffer(buf, mpolInterleave)
	assert.NoError(t, err)
	assert.Equal(t, mpolInterleave, getMempolicyMode(t, buf))
}
