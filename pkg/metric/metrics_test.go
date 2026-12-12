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

package metric

import "testing"

func TestInitRegister(t *testing.T) {
	_, registry := InitRegister("test_", "", "")
	families, err := registry.Gather()
	if err != nil {
		t.Error(err)
		return
	}
	names := map[string]bool{}
	for _, family := range families {
		names[family.GetName()] = true
	}
	// One metric per collector: process, Go runtime, build info, then the package's own.
	for _, name := range []string{
		"test_process_cpu_seconds_total", "test_go_goroutines", "test_go_build_info",
		"test_cpu_usage", "test_memory", "test_alloc_mem_size", "test_uptime",
	} {
		if !names[name] {
			t.Errorf("InitRegister did not register %s", name)
		}
	}
}
