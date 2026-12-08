/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// diagnosticReason opens the reason of a result whose run was a diagnostic.
const diagnosticReason = "a diagnostic run is never qualifying evidence"

// A run that changed the registered topology to answer a question, such as a
// slave-isolated network partition that also cut the read-write Brokers off
// the original master, records the diagnosticOnly measurement. It is filed
// under the same variant and lane as the registered run, so the verifier must
// never count it, whatever its raw verdict says: not as a pass, and not as a
// fail caused by time limits alone. The candidate is No-Go with the reason
// shown.
func TestVerifierNeverCountsADiagnosticRun(t *testing.T) {
	why := "the read-write Brokers were also cut off the original master"
	tests := []struct {
		name    string
		variant string
		key     string
		change  func(*evidence.Scenario)
	}{
		{"a pass of the slave-isolated control", s07Slave, slaveIsolatedKey,
			func(sc *evidence.Scenario) {}},
		{"a fail of time limits alone", s07Slave, slaveIsolatedKey, func(sc *evidence.Scenario) {
			sc.Result, sc.Reason = evidence.Fail, "quarantine_limit exceeded"
			sc.TimeLimitOnly, sc.ExceededLimits = true, map[string]string{"quarantine_limit": "41s > 30s"}
		}},
		{"a marker that is not a reason", s07MasterIsolated, masterIsolatedKey, func(sc *evidence.Scenario) {
			sc.Measurements[evidence.DiagnosticOnly] = false
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
				sc := scenarioOf(runs, vmRunID, tc.variant)
				sc.Measurements[evidence.DiagnosticOnly] = why
				tc.change(sc)
			})
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) {
				t.Fatalf("%s did not make the candidate No-Go:\n%s", tc.name, out)
			}
			if row := requiredRow(t, out, tc.key); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(row, diagnosticReason) {
				t.Errorf("the required row of %s does not show %q: %s", tc.key, diagnosticReason, row)
			}
			if row := recordedRow(t, out, tc.key); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(row, diagnosticReason) {
				t.Errorf("the recorded row of %s does not show %q: %s", tc.key, diagnosticReason, row)
			}
		})
	}
}
