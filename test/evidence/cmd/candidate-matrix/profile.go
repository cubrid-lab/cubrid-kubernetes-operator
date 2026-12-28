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
	"fmt"
	"slices"
	"strings"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	// fullProfileName is the v0.1 HA acceptance contract of
	// docs/testing/scenario-contract.md, which -verify applies by default.
	fullProfileName = "full"
	// standaloneProfileName is the one-member contract proposed in
	// docs/testing/standalone-release-profile.md.
	standaloneProfileName = "standalone"
	// manualEvidence is the reason of a standalone requirement that the
	// maintainer decision of 2026-12-23 UTC (#126) accepts on recorded manual
	// evidence reviewed in #94. By the decision of 2026-12-25 UTC (#127) the
	// maintainer reviews an automated run instead of repeating it by hand.
	// No registered result and no runner records it until v0.2.
	manualEvidence = "recorded manual evidence, or an automated reproduction run where it covers this, " +
		"reviewed by the maintainer replaces the registered runner, " +
		"which moves to v0.2"
	// backupFamily and restoreFamily are the S11 and S12 families the
	// standalone backup and restore results belong to.
	backupFamily  = "S11"
	restoreFamily = "S12"
)

// candidateProfile is the acceptance contract -verify judges a candidate by.
// The full profile requires every registered v0.1 result of its families. The
// standalone profile has its own list of required results rather than a
// filter of the HA families: required and allowed are the registered results
// a standalone index may hold, and pending the requirements that no
// registered result records, each of which stays No-Go.
type candidateProfile struct {
	name     string
	families []string
	required []string
	allowed  []string
	pending  []pendingRequirement
	// manual are the requirements the maintainer decision of 2026-12-23 UTC
	// accepts on recorded manual evidence instead of a registered runner. The
	// verifier does not judge them: they are listed with the manual gates and
	// never count as Go.
	manual []pendingRequirement
	gates  []string
}

// pendingRequirement is a requirement of the standalone profile that no
// registered result can meet: a required row that stays No-Go, or a manual
// requirement. key is the proposed result key, or "-" for a requirement that
// is not one scenario result.
type pendingRequirement struct {
	id, variant, key, reason string
}

func fullProfile(families []string) candidateProfile {
	return candidateProfile{name: fullProfileName, families: families, gates: manualGates}
}

// standaloneProfile is the standalone contract. S00 and both S13 variants
// are the Kind results of a standalone cluster and LAB00 the installed
// standalone smoke; the preallocated smoke is a standalone result as well
// and is judged when recorded, but not required.
//
// The standalone backup and restore results keep the S11 and S12 family IDs,
// whose contract sections and artifact, SQL and safety oracles they share,
// with variants that start with "standalone-" and keys that start with
// "installed-standalone-". An HA record keeps its own variant and key, so it
// cannot resolve to a standalone result by being renamed, and a record of a
// standalone variant before its runner registers it has no key and is refused
// as outside the profile.
func standaloneProfile() candidateProfile {
	backup := func(variant, what string) pendingRequirement {
		return pendingRequirement{backupFamily, standaloneProfileName + "-" + variant,
			"installed-standalone-backup-" + variant, what + "; " + manualEvidence}
	}
	restore := func(variant, what string) pendingRequirement {
		return pendingRequirement{restoreFamily, standaloneProfileName + "-" + variant,
			"installed-standalone-restore-new-cluster-" + variant, what + "; " + manualEvidence}
	}
	return candidateProfile{
		name:     standaloneProfileName,
		required: []string{"installed-standalone-sql-smoke"},
		allowed: []string{"installed-preallocated-standalone-smoke", "standalone-database-sql",
			"cluster-deletion-retention-retain", "cluster-deletion-retention-delete"},
		pending: []pendingRequirement{
			{"Installer identity", standaloneProfileName, "-", "index version 2 records no installer profile or installer " +
				"digest, so no run is bound to the standalone installer"},
			{"Installation and isolation", standaloneProfileName, "-", "no registered result records a fresh standalone " +
				"install, the admission of a standalone cluster, the refusal of a three-member cluster by the " +
				"profile rule, unsupported HA and rebuild actions unable to run, and deletion and cleanup"},
			{"Authentication and security", standaloneProfileName, "-", "no registered standalone result records the DBA " +
				"credentials, Instance Manager authorization and refused requests, the search for leaked " +
				"credentials and the built image toolchain provenance; the registered S14 results come only " +
				"from the full Kind lane"},
		},
		manual: []pendingRequirement{
			{"S00 and S13", standaloneProfileName, "-", "real SQL (standalone-database-sql) and the retain and delete " +
				"retention variants (cluster-deletion-retention-retain, cluster-deletion-retention-delete) of a " +
				"standalone cluster; the standalone-only Kind lane that would record them moves to v0.2; " + manualEvidence},
			backup("complete", "full backup of the standalone database with a verified manifest and checksums, "+
				"the source unchanged"),
			backup("denied-credentials", "denied credentials never reported Completed"),
			backup("interrupted-upload", "a failed upload never reported Completed; an agent run on 2026-12-24 UTC "+
				"covered one interrupted upload, but it is not accepted as manual evidence yet"),
			restore("exact", "restore into a fresh single-member target with the exact known-point data and "+
				"successful new writes"),
			restore("tampered", "a tampered artifact refused and no incomplete data started; agent runs from "+
				"2026-12-24 UTC checked that the engine stays unstarted after a failed restore, but they are not "+
				"accepted as manual evidence yet"),
			restore("occupied-target", "an occupied target refused"),
		},
		gates: []string{
			"standalone workload and capacity observation",
			"an explicit decision on the soak duration and the repetition count, and runs that meet it",
			"index completeness: every attempt on the candidate indexed, failures, reruns and attempts refused " +
				"before they created anything included; an attempt whose bundle is not under -runs cannot be " +
				"detected here",
			"an automated reproduction of the installation and of standalone backup and restore, " +
				"reviewed by the maintainer (#127)",
			"release approval",
		},
	}
}

// profileNamed is the profile -profile selects; an unknown name is an error.
func profileNamed(name string) (candidateProfile, error) {
	switch name {
	case fullProfileName:
		return fullProfile(v01Families), nil
	case standaloneProfileName:
		return standaloneProfile(), nil
	}
	return candidateProfile{}, fmt.Errorf("unknown profile %q: want %s or %s", name, fullProfileName,
		standaloneProfileName)
}

// admits reports whether a run of the profile may record the result.
func (p candidateProfile) admits(key string) bool {
	return key != "" && (slices.Contains(p.required, key) || slices.Contains(p.allowed, key))
}

// admit refuses, for the standalone profile, a run whose registered lane
// requires a result outside the profile, as every HA, LAB01 and Kind lane
// does, and every result outside it. The full profile admits every run.
func (p candidateProfile) admit(vr *verifiedRun) {
	if p.name == fullProfileName {
		return
	}
	// The lane is the more telling reason, so it comes first.
	if problem := p.laneProblem(vr.source.Lane); problem != "" {
		if vr.problem != "" {
			problem += "; " + vr.problem
		}
		vr.problem = problem
	}
	for i := range vr.results {
		r := &vr.results[i]
		switch {
		case !p.admits(r.result.Key):
			name := r.result.Key
			if name == "" {
				name = r.result.Scenario.Name()
			}
			r.verdict, r.reason = verdictNoGo, name+" is outside the standalone profile: HA, LAB01, "+
				"multi-member or unregistered evidence cannot establish it"
		case vr.problem != "" && countsAsGo(r.verdict):
			r.verdict, r.reason = verdictNoGo, vr.problem
		}
	}
}

// laneProblem is why a run of the lane cannot stand for the profile, or "":
// the registered results the lane requires that the profile does not admit.
func (p candidateProfile) laneProblem(lane string) string {
	var outside []string
	for _, level := range []string{evidence.LevelKind, evidence.LevelVMLab} {
		for _, key := range evidence.RegisteredKeys(level) {
			resolved, err := evidence.ResolveKey(key)
			if err == nil && slices.Contains(resolved.Lanes, lane) && !p.admits(key) {
				outside = append(outside, key)
			}
		}
	}
	if len(outside) == 0 {
		return ""
	}
	shown := outside
	if len(shown) > 3 {
		shown = append(slices.Clone(shown[:3]), fmt.Sprintf("and %d more", len(outside)-3))
	}
	return fmt.Sprintf("lane %s requires results outside the standalone profile (%s)", lane,
		strings.Join(shown, ", "))
}

// requiredRows are the required rows of the profile: for the full profile
// every registered v0.1 result of its families, for the standalone profile
// each required key and each pending requirement, which is No-Go.
func (p candidateProfile) requiredRows(byKey map[string][]verifiedResult) []requiredVerdict {
	if p.name == fullProfileName {
		return requiredVariants(p.families, byKey)
	}
	rows := make([]requiredVerdict, 0, len(p.required)+len(p.pending))
	for _, key := range p.required {
		entry, err := evidence.ResolveKey(key)
		if err != nil || len(entry.Aliases) == 0 {
			rows = append(rows, requiredVerdict{id: "-", key: key, scope: scopeUnmapped, verdict: verdictNoGo,
				reason: "the registry does not hold this result"})
			continue
		}
		id, variant, _ := strings.Cut(entry.Aliases[0], "/")
		rows = append(rows, requiredVariant(id, variant, key, scopeOf(scenario{ID: id, Variant: variant}),
			byKey[key]))
	}
	for _, pending := range p.pending {
		rows = append(rows, requiredVerdict{id: pending.id, variant: pending.variant, key: pending.key,
			scope: scopeMustPass, verdict: verdictNoGo, reason: pending.reason})
	}
	return rows
}

// writeStandaloneHeader is the start of the standalone profile's report.
func writeStandaloneHeader(report *strings.Builder, c candidate, shown string) {
	fmt.Fprintf(report, "# Candidate standalone profile verdict\n\n- Profile: `%s` "+
		"(docs/testing/standalone-release-profile.md)\n- Candidate commit: `%s`\n- Operator image: `%s`\n"+
		"- CUBRID image: `%s`\n- Workload client image: `%s`\n- Installer: not recorded by index version %s\n\n"+
		"**Overall standalone profile verdict: %s**\n\n", standaloneProfileName, c.Commit, c.Operator, c.CUBRID,
		c.Workload, indexVersion, shown)
	report.WriteString("The standalone profile is judged by its own required results, not by a filter of the " +
		"HA matrix. A run whose registered lane requires a result outside the profile is No-Go, and so is every " +
		"result outside it: HA, LAB01, multi-member and unregistered evidence cannot establish the profile. " +
		"Each required result is checked as the full profile checks it, on finished, indexed runs of this " +
		"commit and these images. A requirement that no registered result records is No-Go, except the ones the " +
		"maintainer decision of 2026-12-23 UTC accepts on recorded manual evidence: they are listed with the " +
		"manual gates, are not judged here and never count as Go. Raw and judged verdicts are shown unchanged. " +
		"This is not release approval.\n\n")
}
