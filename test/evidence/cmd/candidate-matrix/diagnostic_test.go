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
// shown. The time-limit fail is a master-isolated overrun of
// quarantine_limit, which qualifies as a disclosed measurement without the
// marker: an overrun of the slave-isolated cut never qualifies, so it could
// not show that the marker is checked before a disclosure is accepted.
func TestVerifierNeverCountsADiagnosticRun(t *testing.T) {
	why := "the read-write Brokers were also cut off the original master"
	tests := []struct {
		name    string
		variant string
		key     string
		// record, when set, records the result before the marker is added;
		// such a record qualifies without the marker.
		record func([]evidence.Summary)
		change func(*evidence.Scenario)
	}{
		{"a pass of the slave-isolated cut", s07Slave, slaveIsolatedKey, nil,
			func(sc *evidence.Scenario) {}},
		{"a fail of time limits alone", s07MasterIsolated, masterIsolatedKey,
			timeLimitOnly(vmRunID, s07MasterIsolated, quarantineLimit, "30s", "41s > 30s"),
			func(sc *evidence.Scenario) {}},
		{"a marker that is not a reason", s07MasterIsolated, masterIsolatedKey, nil, func(sc *evidence.Scenario) {
			sc.Measurements[evidence.DiagnosticOnly] = false
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.record != nil {
				root, manifest := buildCandidate(t, tc.record)
				out, ok := runVerifier(t, root, manifest, v01Families)
				if !ok || !strings.Contains(out, overallGo) ||
					!strings.Contains(recordedRow(t, out, tc.key), failDisclosed) {
					t.Fatalf("without the marker, %s does not qualify as a disclosed measurement:\n%s", tc.name, out)
				}
			}
			root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
				if tc.record != nil {
					tc.record(runs)
				}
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
