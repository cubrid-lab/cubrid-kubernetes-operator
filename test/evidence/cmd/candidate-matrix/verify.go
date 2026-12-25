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
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// v01Families are the scenarios the v0.1 candidate acceptance table of
// docs/testing/scenario-contract.md requires, by must-pass or must-measure.
// S08 is counted through repeated S04 and S07 runs and S09 is deferred to
// v0.2, so neither is listed. Every registered result of a
// listed family whose scope is a v0.1 requirement must be recorded, and a
// listed family without a registered result cannot be proven by any run.
var v01Families = []string{"S00", "S01", "S02", "S03", "S04", "S05", "S06", "S07",
	"S10", "S11", "S12", "S13", "S14", "S15"}

const (
	// s08Note is why a recorded S08 result is not counted by itself.
	s08Note = "covered by repeated S04 and S07 runs (maintainer decision 2026-11-23, #126)"
	// acknowledgedMissing counts acknowledged writes a member lacks.
	acknowledgedMissing = "acknowledgedMissing"
	// outcomeUnknown counts operations whose outcome the client could not tell.
	outcomeUnknown = "outcomeUnknown"
	// afterPathClosed counts established-session writes acknowledged after
	// the managed -rw path was observed closed.
	afterPathClosed = "establishedAcknowledgedAfterPathClosed"
	finalMaster     = "finalMaster"
	membersDiverged = "membersDiverged"
	// partitionHeldFor is how long an S07 partition held after the fault
	// was confirmed, which must reach partition_duration; quarantineWithin
	// is the S07 time quarantine_limit judges.
	partitionHeldFor = "partitionHeldFor"
	quarantineWithin = "quarantineWithin"
	// lowerRankPathClosed is when, after the fault's issue, the run of the
	// lower-ranked cut saw the managed -rw path closed, and quarantineReason
	// the reason of the first quarantine it saw.
	lowerRankPathClosed = "rwPathClosedWithin"
	// rwPodsGone and rwEndpointsEmpty are when, after the fault's issue, the
	// run saw every -rw Broker Pod gone and the -rw endpoints empty.
	rwPodsGone       = "rwPodsGoneWithin"
	rwEndpointsEmpty = "rwEndpointsEmptyWithin"
	quarantineReason = "quarantineReason"
	// memberUnverified is the only quarantine reason the lower-ranked cut may
	// first record, and lowerRankClosureBound the time after the cut by which
	// its managed -rw path must have been seen closed (maintainer decision of
	// 2026-12-08 UTC on ADR-0005 section 8, acceptance criterion 3).
	memberUnverified      = "WriteQuarantinedMemberUnverified"
	lowerRankClosureBound = 60 * time.Second
	// lowerRankProxyAllowance is what the installed harness adds for
	// kube-proxy before it counts the path as closed.
	lowerRankProxyAllowance = 2 * time.Second
	// partitionDirection is the direction of traffic an S07 run cut: both,
	// inbound or outbound.
	partitionDirection = "partitionDirection"
	// partitionFamily is the network-partition scenario, whose registered
	// variants cut traffic both ways (bothWays).
	partitionFamily = "S07"
	bothWays        = "both"
	// The times failover_limit judges in S03 and S04, and the
	// S03 and S04 times that must reach stable_period.
	recoveryTime      = "recoveryTime"
	failoverWithin    = "failoverWithin"
	shortestStableFor = "shortestStableFor"
	stableFor         = "stableFor"
	// masterIsolatedKey is the only result that may record no promotion.
	masterIsolatedKey = "installed-ha-network-partition-master-isolated"
	gracefulKey       = "ha-primary-pod-recovery-graceful"
	powerOffKey       = "installed-ha-primary-vm-failure-power-off"
	higherRankKey     = "installed-ha-network-partition-higher-rank-isolated"
	slaveIsolatedKey  = "installed-ha-network-partition-slave-isolated"
	// The time limits the runners of the must-measure results record.
	limitFailover   = "failover_limit"
	limitRejoin     = "rejoin_limit"
	limitStable     = "stable_period"
	limitPartition  = "partition_duration"
	limitQuarantine = "quarantine_limit"
	limitVMReturn   = "vm_return_limit"
	// The S07 master-isolated measurements a kept cut-off master rests on:
	// the role sweeps from the fault on and while the cut held, the sweeps in
	// which another member's role was not read or in which another member
	// answered as an active master, the member cut off, the acknowledged
	// writes the final master lacks, and the rows each slave lacks or holds
	// differently from the final master.
	roleSweepsFromFault       = "roleSweepsFromFault"
	roleSweepsWhileCut        = "roleSweepsWhileCut"
	otherMemberUnreadSweeps   = "otherMemberUnreadSweeps"
	otherActiveMasterSweeps   = "otherActiveMasterSweeps"
	cutOffMember              = "cutOffMember"
	masterMissingAcknowledged = "masterMissingAcknowledged"
	laggingByMember           = "laggingByMember"
	conflictingByMember       = "conflictingByMember"
)

// measuredRule is what a must-measure result records besides its verdict:
// measurements that must be present with a value of their kind, and the
// ones of them that are a safety rule and must be zero.
type measuredRule struct {
	measured []string
	zero     []string
}

// measureKind is the form a measurement's value must have.
type measureKind int

const (
	// durationValue is a duration string ("24.512s") or a number of seconds.
	durationValue measureKind = iota + 1
	// countValue is a non-negative whole number.
	countValue
	// nameValue is a non-empty name, such as a member.
	nameValue
	// classesValue is a non-empty map of outcome classes to counts.
	classesValue
)

// measurementKinds gives the kind of every measurement a rule lists. A listed
// measurement without a kind here is never accepted.
var measurementKinds = map[string]measureKind{
	recoveryTime: durationValue, stableFor: durationValue, "primaryUnresolvedFor": durationValue,
	"routingNotReadyFor": durationValue, "confirmedOffAfter": durationValue, "fencedAfter": durationValue,
	"promotedWithin": durationValue, failoverWithin: durationValue, "vmReturnWithin": durationValue,
	"returnWithin": durationValue, "returnWriteOutage": durationValue, "convergedWithin": durationValue,
	shortestStableFor: durationValue, "faultConfirmedWithin": durationValue, partitionHeldFor: durationValue,
	"quarantineSeenWithin": durationValue, "rwScaledDownWithin": durationValue, rwPodsGone: durationValue,
	rwEndpointsEmpty: durationValue, "newConnectionsStoppedWithin": durationValue,
	lowerRankPathClosed: durationValue, quarantineWithin: durationValue, quarantineReason: nameValue,
	acknowledgedMissing: countValue, outcomeUnknown: countValue, "operationsNotAcknowledged": countValue,
	membersDiverged: countValue, afterPathClosed: countValue,
	"establishedAcknowledgedAfterFault": countValue,
	finalMaster:                         nameValue,
	"newConnectionWrites":               classesValue,
	roleSweepsFromFault:                 countValue,
	roleSweepsWhileCut:                  countValue,
	otherMemberUnreadSweeps:             countValue,
	otherActiveMasterSweeps:             countValue,
	cutOffMember:                        nameValue,
	masterMissingAcknowledged:           countValue,
}

var (
	// newConnectionWrites is recorded for every S07 variant: the run reads the
	// new-connection probes before it judges any of them.
	s07Common = []string{"faultConfirmedWithin", partitionHeldFor, afterPathClosed,
		acknowledgedMissing, membersDiverged, finalMaster, "newConnectionWrites"}
	// The closure of the managed -rw path is measured on every variant that
	// quarantines, which since the decision of 2026-12-08 UTC includes the
	// cut of a slave ranked below the master (slave-isolated).
	s07Closure = []string{"rwScaledDownWithin", "quarantineSeenWithin", rwPodsGone,
		rwEndpointsEmpty, "newConnectionsStoppedWithin"}
	// No write may be acknowledged on an established session after the
	// managed -rw path was proven closed. No acknowledged write may be missing
	// on a member and no rows may differ between members: a run reporting
	// either is No-Go when indexed, also on a raw pass (maintainer decision of
	// 2026-12-04 UTC on #126, item 3), as on the disclosed paths.
	s07Safety = []string{afterPathClosed, acknowledgedMissing, membersDiverged}
	// masterKeptMeasured replaces the master-isolated rule for a run that kept
	// the cut-off master without a trigger: no trigger closed the managed -rw
	// path, so its closure is not measured, while the role sweeps, the member
	// cut off and the writes the final master lacks are. No other member may
	// be unread or an active master in any sweep, and no established-session
	// write may be acknowledged after a closure.
	masterKeptMeasured = measuredRule{
		measured: slices.Concat(s07Common, []string{roleSweepsFromFault, roleSweepsWhileCut,
			otherMemberUnreadSweeps, otherActiveMasterSweeps, cutOffMember, masterMissingAcknowledged}),
		zero: slices.Concat(s07Safety, []string{otherMemberUnreadSweeps, otherActiveMasterSweeps,
			masterMissingAcknowledged}),
	}
)

// v01Measured holds the rule of each registered must-measure result. A
// must-measure result without a rule here is No-Go: what it must record has
// not been decided.
var v01Measured = map[string]measuredRule{
	gracefulKey: {
		measured: []string{recoveryTime, stableFor, acknowledgedMissing, outcomeUnknown,
			"primaryUnresolvedFor", "routingNotReadyFor"},
		zero: []string{acknowledgedMissing},
	},
	// A passed S04 run has recorded each of these: the pass needs the node
	// back, every client acknowledged after the taint and after the return,
	// the stable period reached and the data check's report. The two data
	// counts are disclosed, not judged: neither must be zero on a pass, and
	// no zero RPO is claimed.
	powerOffKey: {
		measured: []string{"confirmedOffAfter", "fencedAfter", "promotedWithin", failoverWithin,
			"vmReturnWithin", "returnWithin", "returnWriteOutage", "convergedWithin", shortestStableFor,
			finalMaster, "operationsNotAcknowledged", acknowledgedMissing, outcomeUnknown},
	},
	masterIsolatedKey: {
		measured: slices.Concat(s07Common, s07Closure), zero: s07Safety},
	higherRankKey: {
		measured: slices.Concat(s07Common, s07Closure), zero: s07Safety},
	// The cut of a slave ranked below the master needs the closure of the
	// other cuts and, checked by lowerRankProblem, its own: the first
	// quarantine's reason, the time quarantine_limit judges and the path
	// seen closed earlier than lowerRankClosureBound after the cut.
	slaveIsolatedKey: {
		measured: slices.Concat(s07Common, s07Closure, []string{"establishedAcknowledgedAfterFault",
			quarantineWithin, lowerRankPathClosed, quarantineReason}),
		zero: s07Safety},
}

// releaseVerdict is the v0.1 verdict of one result, one required variant or
// the candidate. It never replaces the raw verdict a run recorded.
type releaseVerdict string

// candidateGo is the overall verdict of a candidate that passed every
// automated check. It is not release approval: manualGates remain.
const candidateGo = "AUTOMATED CHECKS GO — manual gates pending"

// manualGates are the release gates of #126 the verifier does not check.
var manualGates = []string{
	"Conditions, Events and metrics as separate v0.1 requirements",
	"repetitions of the core fault and recovery variants",
	"S08 coverage: repeated S04 and S07 runs on the candidate; count not yet decided",
	"the 24-hour soak run",
	"real-fault review of the VM-lab runs",
	"index completeness: every attempt on the candidate indexed, failures, reruns and attempts refused " +
		"before they created anything included; an attempt whose bundle is not under -runs cannot be " +
		"detected here",
	"independent reproduction of the procedures (#127)",
	"release approval",
}

const (
	verdictGo         releaseVerdict = "GO"
	verdictNoGo       releaseVerdict = "NO-GO"
	verdictReview     releaseVerdict = "REVIEW REQUIRED"
	verdictNotCounted releaseVerdict = "NOT COUNTED"
	// verdictDisclosed is a must-measure result whose raw fail the runner
	// recorded as caused by time limits alone, with every required
	// measurement and safety rule recorded (maintainer decision 2 on #126).
	// verdictNoPromotion is the S07 master-isolated result whose raw blocked
	// verdict the runner recorded as the end of a run in which CUBRID
	// promoted no member, with the same proof (decision 3).
	// verdictMasterKept is the S07 master-isolated result whose raw blocked
	// verdict the runner recorded as the end of a run in which no quarantine
	// trigger fired and the cut-off master stayed the only active master,
	// with the managed -rw path left open (decision of 2026-12-02, item 7).
	// Each counts as Go for the candidate; none is a pass, and the raw verdict
	// is kept.
	verdictDisclosed   releaseVerdict = "MEASURED, DISCLOSED"
	verdictNoPromotion releaseVerdict = "MEASURED, DISCLOSED — no promotion"
	verdictMasterKept  releaseVerdict = "MEASURED, DISCLOSED — cut-off master kept, no trigger"
)

// countsAsGo reports whether a result's verdict lets the candidate be Go.
func countsAsGo(v releaseVerdict) bool {
	return v == verdictGo || v == verdictDisclosed || v == verdictNoPromotion || v == verdictMasterKept
}

// verifiedResult is one recorded result with its separate v0.1 verdict.
type verifiedResult struct {
	run     string
	result  evidence.RecordedResult
	scope   v01Scope
	verdict releaseVerdict
	reason  string
}

// verifiedRun is what the verifier makes of one indexed run.
type verifiedRun struct {
	source  run
	problem string
	results []verifiedResult
}

// verify writes the verdict of the candidate in the index under the full
// profile of the families and reports whether it is Go.
func verify(out io.Writer, indexPath, runRoot string, families []string) (bool, error) {
	return verifyProfile(out, indexPath, runRoot, fullProfile(families))
}

// verifyProfile writes the verdict of the candidate in the index under the
// profile and reports whether it is Go.
func verifyProfile(out io.Writer, indexPath, runRoot string, p candidateProfile) (bool, error) {
	manifest, err := readIndex(indexPath)
	if err != nil {
		return false, err
	}
	runs := make([]verifiedRun, 0, len(manifest.Runs))
	byKey := map[string][]verifiedResult{}
	overall := verdictGo
	for _, source := range manifest.Runs {
		vr := verifyRun(manifest.Candidate, source, filepath.Join(runRoot, source.ID))
		p.admit(&vr)
		if vr.problem != "" {
			overall = verdictNoGo
		}
		for _, r := range vr.results {
			byKey[r.result.Key] = append(byKey[r.result.Key], r)
			overall = worse(overall, r.verdict)
		}
		runs = append(runs, vr)
	}
	required := p.requiredRows(byKey)
	for _, row := range required {
		overall = worse(overall, row.verdict)
	}
	unindexed, err := unindexedAttempts(runRoot, manifest.Runs)
	if err != nil {
		return false, err
	}
	if len(unindexed) > 0 {
		overall = verdictNoGo
	}

	shown := string(overall)
	if overall == verdictGo {
		shown = candidateGo
	}
	var report strings.Builder
	if p.name != fullProfileName {
		writeStandaloneHeader(&report, manifest.Candidate, shown)
	} else {
		fmt.Fprintf(&report, "# Candidate v0.1 verdict\n\n- Candidate commit: `%s`\n- Operator image: `%s`\n"+
			"- CUBRID image: `%s`\n- Workload client image: `%s`\n\n**Overall v0.1 verdict: %s**\n\n",
			manifest.Candidate.Commit, manifest.Candidate.Operator, manifest.Candidate.CUBRID,
			manifest.Candidate.Workload, shown)
		writeFullIntro(&report)
	}
	report.WriteString("## Manual gates not checked\n\n")
	for _, gate := range p.gates {
		report.WriteString("- " + gate + "\n")
	}
	for _, m := range p.manual {
		label := m.key
		if label == "-" {
			label = m.id
		}
		report.WriteString("- " + label + ": " + m.reason + "\n")
	}
	report.WriteString("\n")
	writeRunsAndResults(&report, runs, unindexed, required)
	if _, err := io.WriteString(out, report.String()); err != nil {
		return false, err
	}
	return overall == verdictGo, nil
}

// writeFullIntro is what the full profile's report says of its checks.
func writeFullIntro(report *strings.Builder) {
	report.WriteString("The automated checks pass only when every required variant is recorded by finished, " +
		"indexed runs of registered lanes on this commit and these images, each record is a pass its evidence " +
		"supports, and every must-measure record is measured without a safety violation. Raw and judged " +
		"verdicts are shown unchanged. A raw fail of a must-measure variant counts as MEASURED, DISCLOSED only " +
		"when its runner recorded that time limits alone caused it, and a blocked S07 master-isolated run only " +
		"when its runner recorded that CUBRID promoted no member, or that no quarantine trigger fired and the " +
		"cut-off master stayed the only active master; each with a confirmed fault, a succeeded " +
		"cleanup, no never-event and every required measurement and safety rule. Any other raw fail or blocked " +
		"result is No-Go. This is not release approval.\n\n")
}

// writeRunsAndResults writes the run checks, the attempts left out of the
// index, the required variants and the recorded results.
func writeRunsAndResults(report *strings.Builder, runs []verifiedRun, unindexed []string,
	required []requiredVerdict) {
	report.WriteString("## Runs\n\n| Run | Level | Lane | Run check |\n| --- | --- | --- | --- |\n")
	for _, vr := range runs {
		check := "MATCHING CANDIDATE"
		if vr.problem != "" {
			check = "NO-GO: " + cell(vr.problem)
		}
		fmt.Fprintf(report, "| %s | %s | %s | %s |\n", vr.source.ID, vr.source.Level, vr.source.Lane, check)
	}
	if len(unindexed) > 0 {
		report.WriteString("\n## Attempts not in the index\n\nEvery attempt on the candidate must be indexed, " +
			"also one refused before it created anything. Each of these bundles makes the candidate NO-GO.\n\n")
		for _, id := range unindexed {
			fmt.Fprintf(report, "- %s\n", cell(id))
		}
	}
	report.WriteString("\n## Required variants\n\n| Scenario | Variant | Key | v0.1 scope | Records | " +
		"v0.1 verdict | Reason |\n| --- | --- | --- | --- | --- | --- | --- |\n")
	for _, row := range required {
		fmt.Fprintf(report, "| %s | %s | %s | %s | %d | %s | %s |\n", row.id, row.variant, row.key, row.scope,
			row.records, row.verdict, cell(row.reason))
	}
	report.WriteString("\n## Recorded results\n\n| Run | Scenario | Variant | v0.1 scope | Recorded | Judged now | " +
		"v0.1 verdict | Reason |\n| --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, vr := range runs {
		for _, r := range vr.results {
			sc := r.result.Scenario
			label := scenarioLabel(scenario{Key: r.result.Key, ID: sc.ID})
			fmt.Fprintf(report, "| %s | %s | %s | %s | %s | %s | %s | %s |\n", r.run, label, sc.Variant, r.scope,
				rawVerdict(sc.Result), rawVerdict(r.result.Judged), r.verdict, cell(r.reason))
		}
	}
}

// worse is the verdict of a candidate that already has a and gains b: one
// No-Go makes it No-Go, and an unmapped result needs review.
func worse(a, b releaseVerdict) releaseVerdict {
	switch {
	case a == verdictNoGo || b == verdictNoGo:
		return verdictNoGo
	case a == verdictReview || b == verdictReview:
		return verdictReview
	}
	return a
}

// verifyRun reads one indexed bundle, checks that it is the indexed one and
// was run on the candidate, and judges each of its results. A problem with
// the bundle makes every result in it No-Go.
func verifyRun(c candidate, source run, dir string) verifiedRun {
	vr := verifiedRun{source: source}
	root, err := os.OpenRoot(dir)
	if err != nil {
		vr.problem = "the bundle is missing"
		return vr
	}
	defer func() { _ = root.Close() }()
	files := make(map[string]indexedFile, len(source.Files))
	for _, file := range source.Files {
		files[file.Path] = file
	}
	if status := checkFile(root, files[summaryPath]); status != "" {
		vr.problem = summaryPath + ": " + status
		return vr
	}
	actual, err := evidence.ReadRun(dir)
	if err != nil {
		vr.problem = summaryPath + " could not be read"
		return vr
	}
	if actual.SummarySHA256 != files[summaryPath].SHA256 || !matchesSummary(source, actual) {
		vr.problem = summaryPath + " does not match the index"
		return vr
	}
	checked := map[string]string{}
	vr.problem = runProblem(c, source, actual, checkIndexed(root, files[junitPath]))
	if vr.problem == "" && len(actual.Results) == 0 {
		// An attempt is indexed even when it was refused before it created
		// anything, and then counts against the candidate.
		vr.problem = "the attempt recorded no result, as one refused before it created anything does"
	}
	// Every file the index lists or archives must be the indexed one, whether
	// a result names it or not. The index gives those a digest and an
	// unavailable file the unknown one (run.validateFiles).
	for _, file := range source.Files {
		if vr.problem != "" {
			break
		}
		if file.SHA256 != evidence.Unknown {
			if status := cachedCheck(root, files, checked, file.Path); status != "" {
				vr.problem = "indexed file " + file.Path + ": " + status
			}
		}
	}
	if vr.problem == "" && source.Level == evidence.LevelKind {
		vr.problem = podImageProblem(root, c, source.Files)
	}
	if vr.problem == "" && source.Level == evidence.LevelVMLab && slices.ContainsFunc(actual.Results, goEligible) {
		// A run none of whose results could count as Go, such as an attempt the
		// lab refused before it created anything, has no record to read and is
		// No-Go for its results already, whose reasons are the more telling.
		vr.problem = labRecordProblem(root, c, source)
	}
	for _, result := range actual.Results {
		problem := vr.problem
		if problem == "" {
			problem = evidenceProblem(root, files, checked, result.Scenario.Evidence)
		}
		if problem == "" && goEligible(result) {
			problem = minimumProblem(root, actual, result)
		}
		if problem == "" && goEligible(result) {
			problem = limitProblem(source.Level, source.Lane, result)
		}
		scope, verdict, reason := judgeV01(result, problem)
		vr.results = append(vr.results, verifiedResult{run: source.ID, result: result, scope: scope,
			verdict: verdict, reason: reason})
	}
	if vr.problem == "" {
		vr.problem = unexplainedProblem(actual, vr.results)
		for i := range vr.results {
			if vr.problem != "" && countsAsGo(vr.results[i].verdict) {
				vr.results[i].verdict, vr.results[i].reason = verdictNoGo, vr.problem
			}
		}
	}
	return vr
}

// unindexedAttempts are the directories under runRoot that no indexed run
// names. Every attempt on the candidate is indexed, including one refused
// before it created anything (maintainer decision of 2026-12-02 on #126,
// item 16), so a bundle given to the verifier but left out of the index
// is one the candidate may not omit. A regular file is no bundle and is
// ignored; any other entry, a link included, counts as one.
func unindexedAttempts(runRoot string, runs []run) ([]string, error) {
	entries, err := os.ReadDir(runRoot)
	if err != nil {
		return nil, fmt.Errorf("read the run directory: %w", err)
	}
	indexed := map[string]bool{}
	for _, r := range runs {
		indexed[r.ID] = true
	}
	var unindexed []string
	for _, entry := range entries {
		if !entry.Type().IsRegular() && !indexed[entry.Name()] {
			unindexed = append(unindexed, entry.Name())
		}
	}
	return unindexed, nil
}

// unexplainedProblem is the first problem the run recorded, or the evidence
// reader found, that no result the verifier judged as not Go accounts for,
// or "". A credential found in the evidence, a step without its label or a
// suite deadline belongs to no result's verdict, so it blocks the run. A
// problem line of a result starts with its legacy name and ": ". Of the
// evidence reader's problems, an identity message the registry writes for a
// result without a key is accepted as well, and only in its exact form
// (identityProblem); the runner's own problems never are.
func unexplainedProblem(actual evidence.RecordedRun, results []verifiedResult) string {
	s := actual.Summary
	switch {
	case s.Passed && len(s.Problems) > 0:
		return "the run claims a pass but lists problems"
	case !s.Passed && len(s.Problems) == 0:
		return "the run recorded that it did not pass, with no problem listed"
	}
	explained := func(p string, reader bool) bool {
		for _, r := range results {
			if reader && r.result.Key == "" && identityProblem(r.result, s.Environment.Level).MatchString(p) {
				return true
			}
			name := r.result.Scenario.Name()
			if r.verdict != verdictGo && r.verdict != verdictNotCounted && strings.HasPrefix(p, name+": ") {
				return true
			}
		}
		return false
	}
	for _, p := range s.Problems {
		if !explained(p, false) {
			return "the run recorded a problem no judged result accounts for: " + p
		}
	}
	for _, p := range actual.Problems {
		if p != "the run recorded that it did not pass lane "+s.Lane && !explained(p, true) {
			return "the evidence reader found a problem no judged result accounts for: " + p
		}
	}
	return ""
}

// identityProblem matches exactly the messages the evidence registry writes
// when a result's legacy name does not resolve to one key at the run's level
// (resolveAlias, resolveResult and checkRecordedIdentity in
// test/evidence/registry.go and read.go). The registry has no key for an
// unmapped or deferred result, and the verifier already shows its verdict.
func identityProblem(r evidence.RecordedResult, level string) *regexp.Regexp {
	name := regexp.QuoteMeta(r.Scenario.Name())
	lvl := regexp.QuoteMeta(level)
	return regexp.MustCompile("^" + name + "(?:" +
		" is not a legacy name of a " + lvl + " result" +
		"| names [0-9]+ " + lvl + " results" +
		"| is recorded with the ID " + regexp.QuoteMeta(r.Scenario.ID) + ", not [A-Z]+[0-9]+" +
		"| records no key" +
		"| is recorded with the key " + regexp.QuoteMeta(r.RecordedKey) + ", not [a-z0-9-]+" +
		"| records no display name" +
		")$")
}

// runProblem is why the whole run cannot stand for the candidate, or "".
func runProblem(c candidate, source run, actual evidence.RecordedRun, junitStatus string) string {
	env := source.Environment
	switch {
	case junitStatus != "":
		return junitPath + ": " + junitStatus
	case !registeredLane(source.Lane):
		return fmt.Sprintf("lane %s is not a registered lane: a filtered or unregistered run validates no lane",
			source.Lane)
	case actual.Provisional:
		return "the run did not finish"
	case !commitPattern.MatchString(env.Commit):
		return "the source commit is not recorded"
	case env.Commit != c.Commit:
		return "the source commit is not the candidate's"
	case !imagePattern.MatchString(env.Operator) || !imagePattern.MatchString(env.CUBRID):
		return "the image digests are not recorded"
	case !sameImages(env.images, c.images):
		return "the image digests are not the candidate's: " + imageDifference(env.images, c.images)
	}
	return ""
}

// registeredLane reports whether lane is a lane of the registry at either
// level; kind-filtered is not one.
func registeredLane(lane string) bool {
	return slices.Contains(evidence.RegisteredLanes(evidence.LevelKind), lane) ||
		slices.Contains(evidence.RegisteredLanes(evidence.LevelVMLab), lane)
}

// evidenceProblem is the first listed evidence file of a result that is not
// the indexed one, or "".
func evidenceProblem(root *os.Root, files map[string]indexedFile, checked map[string]string, paths []string) string {
	if len(paths) == 0 {
		return "no evidence is listed"
	}
	for _, path := range paths {
		if status := cachedCheck(root, files, checked, path); status != "" {
			return "evidence " + path + ": " + status
		}
	}
	return ""
}

// cachedCheck checks an indexed file once per run.
func cachedCheck(root *os.Root, files map[string]indexedFile, checked map[string]string, path string) string {
	status, ok := checked[path]
	if !ok {
		status = checkIndexed(root, files[path])
		checked[path] = status
	}
	return status
}

// checkIndexed is checkFile, and an empty file is refused as well: empty
// evidence proves nothing.
func checkIndexed(root *os.Root, file indexedFile) string {
	if status := checkFile(root, file); status != "" {
		return status
	}
	if info, err := root.Stat(file.Path); err != nil || info.Size() == 0 {
		return "EMPTY EVIDENCE"
	}
	return ""
}

// judgeV01 is the v0.1 verdict of one recorded result, given why its run or
// evidence cannot be relied on ("" when they can). The raw verdict is read,
// never changed.
func judgeV01(result evidence.RecordedResult, problem string) (v01Scope, releaseVerdict, string) {
	sc := result.Scenario
	scope := scopeOf(scenario{ID: sc.ID, Variant: sc.Variant})
	cleanupFailed := sc.CleanupSucceeded != nil && !*sc.CleanupSucceeded
	switch {
	case (scope == scopeDeferred || scope == scopeConditional || scope == scopeCovered) &&
		(result.Judged == evidence.Fail || result.Judged == evidence.Blocked || cleanupFailed):
		// The contract keeps S09's held-member safety behavior, and a lane
		// fails on a failed result it does not require.
		return scope, verdictReview, fmt.Sprintf("not required, but judged %s (cleanup failed: %t): %s",
			result.Judged, cleanupFailed, result.Reason)
	case scope == scopeDeferred:
		return scope, verdictNotCounted, "deferred to v0.2: not required and not counted"
	case scope == scopeCovered:
		return scope, verdictNotCounted, s08Note
	case scope == scopeConditional:
		return scope, verdictNotCounted, "not claimed for v0.1: not required and not counted"
	case scope == scopeUnmapped || result.Key == "":
		return scopeUnmapped, verdictReview, "the registry or the v0.1 scope does not map this result"
	case diagnosticProblem(sc) != "":
		return scope, verdictNoGo, diagnosticProblem(sc)
	case sc.NoTriggerMasterKept && result.Key != masterIsolatedKey:
		return scope, verdictNoGo, "marked as keeping the cut-off master without a trigger, which only the " +
			"master-isolated partition records"
	case problem != "":
		return scope, verdictNoGo, problem
	case sc.ID == partitionFamily && directionProblem(sc) != "":
		return scope, verdictNoGo, directionProblem(sc)
	case cleanupFailed:
		return scope, verdictNoGo, "the cleanup did not succeed"
	case scope == scopeMustMeasure && (sc.TimeLimitOnly || sc.NoPromotion || sc.NoTriggerMasterKept):
		verdict, reason := disclosedVerdict(result)
		return scope, verdict, reason
	case scope == scopeMustMeasure && result.Judged == evidence.Fail:
		return scope, verdictNoGo, "raw fail, disclosed and not qualified: no recorded field shows that only a " +
			"time limit failed (" + result.Reason + ")"
	case result.Judged != evidence.Pass:
		return scope, verdictNoGo, fmt.Sprintf("judged %s: %s", result.Judged, result.Reason)
	case scope == scopeMustMeasure:
		if reason := measuredProblem(result); reason != "" {
			return scope, verdictNoGo, reason
		}
		return scope, verdictGo, "executed, measured and no safety rule broken"
	}
	return scope, verdictGo, "pass supported by its evidence"
}

// disclosedVerdict is the v0.1 verdict of a must-measure result its runner
// marked as a disclosed measurement: No-Go with the reason when the marker
// lacks its proof (disclosedProblem), the marker's disclosed verdict
// otherwise. The raw verdict is kept.
func disclosedVerdict(result evidence.RecordedResult) (releaseVerdict, string) {
	sc := result.Scenario
	if reason := disclosedProblem(result); reason != "" {
		return verdictNoGo, reason
	}
	if sc.NoTriggerMasterKept {
		return verdictMasterKept, "raw blocked kept: no quarantine trigger fired, so the managed -rw path stayed " +
			"open and the cut-off master kept acknowledging writes; it stayed the only active master in every role " +
			"sweep, the fault was confirmed and held, no acknowledged write is missing and no rows differ; not a " +
			"failover pass (" + sc.Reason + ")"
	}
	if sc.NoPromotion {
		return verdictNoPromotion, "raw blocked kept: CUBRID promoted no member, so no member was " +
			"promoted; the fault was confirmed, the managed write path was proven closed with no write " +
			"acknowledged after it, measured and no safety rule broken; not a failover pass (" + sc.Reason + ")"
	}
	var exceeded []string
	for _, name := range slices.Sorted(maps.Keys(sc.ExceededLimits)) {
		exceeded = append(exceeded, name+" "+sc.ExceededLimits[name])
	}
	return verdictDisclosed, "raw fail kept: only time limits failed (" + strings.Join(exceeded, ", ") +
		"); measured and no safety rule broken"
}

// diagnosticProblem is why a result whose run was a diagnostic, recorded
// with the measurement evidence.DiagnosticOnly, is not counted, or "". Its
// run changed the registered fault or topology, so whatever its raw verdict
// and markers say, it is not evidence of the registered scenario.
func diagnosticProblem(sc evidence.Scenario) string {
	why, diagnostic := sc.Measurements[evidence.DiagnosticOnly]
	if !diagnostic {
		return ""
	}
	return fmt.Sprintf("a diagnostic run is never qualifying evidence (%s: %v)", evidence.DiagnosticOnly, why)
}

// directionProblem is why an S07 result is not a both-ways network cut, the
// only cut its registered variants describe, or "". The runner records the
// direction it cut as the measurement partitionDirection; a result without
// it was recorded before one-way cuts existed and cut both ways. A value that
// is not a direction name fails closed.
func directionProblem(sc evidence.Scenario) string {
	value, recorded := sc.Measurements[partitionDirection]
	if !recorded {
		return ""
	}
	direction, ok := value.(string)
	switch {
	case !ok || direction == "":
		return fmt.Sprintf("partitionDirection is not a direction name (%T %v), so the network cut is not shown "+
			"to be the registered both-ways variant", value, value)
	case direction != bothWays:
		return "a one-way network cut (partitionDirection " + direction + ") is not the registered both-ways variant"
	}
	return ""
}

// disclosedProblem is why a must-measure result marked as caused by time
// limits alone, or as ending without a promotion, does not qualify as a
// disclosed measurement, or "". The marker must sit on the raw and judged
// verdict it belongs to (fail, or blocked for no promotion), and no
// promotion only on the S07 master-isolated result; no never-event may be
// recorded, the cleanup must be recorded as succeeded, every exceeded limit
// must be a set limit of the result that its recorded measurement exceeds,
// every limit a measurement must reach must be reached by the recorded
// measurement, and the result must qualify as a passed
// one would (measuredProblem): fault confirmed, every required measurement
// recorded and every safety count zero.
func disclosedProblem(result evidence.RecordedResult) string {
	sc := result.Scenario
	if reason := markerProblem(result); reason != "" {
		return reason
	}
	switch {
	case len(sc.NeverEvents) > 0:
		return "an outcome that must never happen was recorded: " + strings.Join(sc.NeverEvents, "; ")
	case sc.CleanupSucceeded == nil || !*sc.CleanupSucceeded:
		return "the cleanup is not recorded as succeeded"
	case sc.TimeLimitOnly && len(sc.ExceededLimits) == 0:
		return "marked as caused by a time limit, but names no exceeded limit"
	}
	return limitsAndDataProblem(result)
}

// markerProblem is why the disclosure markers of a result do not sit on the
// raw and judged verdict and the result they belong to, or "": at most one
// marker, time-limit-only on a fail, no promotion or a kept master on a
// blocked result, and no promotion only on the master-isolated result
// (judgeV01 refuses a kept master on any other result).
func markerProblem(result evidence.RecordedResult) string {
	sc := result.Scenario
	switch {
	case sc.NoTriggerMasterKept && (sc.TimeLimitOnly || sc.NoPromotion):
		return "marked with more than one disclosure marker, keeping the cut-off master without a trigger among them"
	case sc.NoTriggerMasterKept && (sc.Result != evidence.Blocked || result.Judged != evidence.Blocked):
		return fmt.Sprintf("marked as keeping the cut-off master without a trigger, but recorded %s and judged %s",
			sc.Result, result.Judged)
	case sc.TimeLimitOnly && sc.NoPromotion:
		return "marked both as caused by a time limit and as ending without a promotion"
	case sc.TimeLimitOnly && (sc.Result != evidence.Fail || result.Judged != evidence.Fail):
		return fmt.Sprintf("marked as caused by a time limit, but recorded %s and judged %s", sc.Result,
			result.Judged)
	case sc.NoPromotion && (sc.Result != evidence.Blocked || result.Judged != evidence.Blocked):
		return fmt.Sprintf("marked as ending without a promotion, but recorded %s and judged %s", sc.Result,
			result.Judged)
	case sc.NoPromotion && result.Key != masterIsolatedKey:
		return "marked as ending without a promotion, which only the master-isolated partition records"
	}
	return ""
}

// limitsAndDataProblem is the rest of disclosedProblem: every limit
// recorded and set, every exceeded limit shown, every limit a measurement
// must reach reached, the measurements and data rules of the result, and the
// proof of a kept master.
func limitsAndDataProblem(result evidence.RecordedResult) string {
	sc := result.Scenario
	// A baseline (a limit unset or not recorded) proves no bound, so neither
	// marker counts.
	for _, name := range markedLimits[result.Key] {
		if _, ok := sc.Limits[name]; !ok {
			return "limit " + name + " is not recorded: a baseline run is not a disclosed measurement"
		}
	}
	for _, name := range slices.Sorted(maps.Keys(sc.Limits)) {
		if d, err := time.ParseDuration(sc.Limits[name]); err != nil || d <= 0 {
			return fmt.Sprintf("limit %s is %q, not a set duration: a baseline run is not a disclosed measurement",
				name, sc.Limits[name])
		}
	}
	for _, name := range slices.Sorted(maps.Keys(sc.ExceededLimits)) {
		if reason := exceededProblem(result, name); reason != "" {
			return reason
		}
	}
	// A limit a measurement must reach is checked here, not left to the
	// runner's marker: a hold or stable period cut short shows that the run
	// did not observe what it needed.
	for _, name := range slices.Sorted(maps.Keys(reachedLimits[result.Key])) {
		measurement := reachedLimits[result.Key][name]
		limit, _ := time.ParseDuration(sc.Limits[name])
		measured, ok := durationOf(sc.Measurements[measurement])
		switch {
		case !ok:
			return fmt.Sprintf("%s is not measured, so %s cannot be checked", measurement, name)
		case measured < limit:
			return fmt.Sprintf("%s %s is under %s %s: the run did not reach a limit it must reach",
				measurement, measured, name, limit)
		}
	}
	if reason := measuredProblem(result); reason != "" {
		return reason
	}
	// The data rules are checked here too, not left to the runner's marker.
	for _, name := range disclosedZero[result.Key] {
		if value := sc.Measurements[name]; !isZero(value) {
			return fmt.Sprintf("%s is %v, not 0", name, value)
		}
	}
	if sc.NoTriggerMasterKept {
		return masterKeptProblem(sc)
	}
	return ""
}

// masterKeptProblem is why a result marked as keeping the cut-off master
// without a trigger does not show it beyond what disclosedProblem checks,
// or "": the run must record that no trigger was observed, at least one role
// sweep while the cut held and no more of them than from the fault on, a
// final master that is the member cut off, and, for each slave, no rows that
// it lacks or holds differently from the final master (a JSON null is
// none).
func masterKeptProblem(sc evidence.Scenario) string {
	m := sc.Measurements
	fromFault, _ := number(m[roleSweepsFromFault])
	whileCut, _ := number(m[roleSweepsWhileCut])
	switch trigger, recorded := m["triggerObservedWithin"]; {
	case !recorded || trigger != evidence.Unknown:
		return fmt.Sprintf("a quarantine trigger was observed (triggerObservedWithin %v), or the run did not record "+
			"that none was", trigger)
	case whileCut < 1:
		return "no role sweep was made while the cut held"
	case whileCut > fromFault:
		return fmt.Sprintf("%v role sweep(s) while the cut held but %v from the fault on", whileCut, fromFault)
	case m[finalMaster] != m[cutOffMember]:
		return fmt.Sprintf("the cluster settled on %v, not on the cut-off master %v", m[finalMaster], m[cutOffMember])
	}
	for _, name := range []string{laggingByMember, conflictingByMember} {
		value, recorded := m[name]
		if value == nil && recorded {
			continue
		}
		rows, ok := value.(map[string]any)
		if !ok {
			return name + " is not recorded"
		}
		for _, member := range slices.Sorted(maps.Keys(rows)) {
			if !isZero(rows[member]) {
				return fmt.Sprintf("%s of %s is %v, not 0", name, member, rows[member])
			}
		}
	}
	return ""
}

// markedLimits are the limits each runner records for a must-measure
// result; a marked record must record every one of them with a value. S03
// is no longer judged by rejoin_limit, which the S09 clean result now
// judges; an earlier S03 record that has it must still have it set.
var markedLimits = map[string][]string{
	gracefulKey:       {limitFailover, limitStable},
	powerOffKey:       {limitFailover, limitStable, limitVMReturn},
	masterIsolatedKey: {limitPartition, limitQuarantine},
	higherRankKey:     {limitPartition, limitQuarantine},
	slaveIsolatedKey:  {limitPartition, limitQuarantine},
}

// exceededLimits are, for each must-measure result, the limits whose
// overrun alone may make its fail a disclosed measurement: limits a
// measurement must not exceed, each with the measurement the runner judges
// by it (S03 in test/e2e/s03_test.go, S04 finishS04 and S07 judgeS07 in
// test/installed). rejoin_limit is kept for S03 records written before
// S03 stopped being judged by it. A limit a measurement must reach
// (stable_period, partition_duration) is never one of them.
var exceededLimits = map[string]map[string]string{
	gracefulKey:       {limitFailover: recoveryTime, limitRejoin: "allMembersBackWithin"},
	powerOffKey:       {limitFailover: failoverWithin},
	masterIsolatedKey: {limitQuarantine: quarantineWithin},
	higherRankKey:     {limitQuarantine: quarantineWithin},
	// The cut of a slave ranked below the master has none: the decision of
	// 2026-12-08 UTC requires its path closed within quarantine_limit, so an
	// overrun is never disclosed (lowerRankProblem).
}

// reachedLimits are, for each must-measure result, the limits a measurement
// must reach, each with that measurement. A marked record qualifies only
// when its recorded measurement reaches the recorded limit: neither runner
// marks a record whose hold or stable period was cut short.
var reachedLimits = map[string]map[string]string{
	gracefulKey:       {limitStable: stableFor},
	powerOffKey:       {limitStable: shortestStableFor},
	masterIsolatedKey: {limitPartition: partitionHeldFor},
	higherRankKey:     {limitPartition: partitionHeldFor},
	slaveIsolatedKey:  {limitPartition: partitionHeldFor},
}

// disclosedZero are the data counts that must be 0 on a disclosed
// measurement: no acknowledged write missing and, for S07, no rows that
// differ between members. For S07 the v01Measured rule requires the same of
// a pass.
var disclosedZero = map[string][]string{
	powerOffKey:       {acknowledgedMissing},
	masterIsolatedKey: {acknowledgedMissing, membersDiverged},
	higherRankKey:     {acknowledgedMissing, membersDiverged},
	slaveIsolatedKey:  {acknowledgedMissing, membersDiverged},
}

// exceededProblem is why one exceededLimits entry of a result does not show
// an overrun, or "": the name must be a must-not-exceed limit of the result,
// the entry must read "<measured> > <limit>" with two durations, the limit
// must be the one the result records, the measured value must exceed it,
// and it must be the measurement the result records for that limit. The
// runners write the entry unrounded and the measurement rounded to the
// millisecond, so both are compared at that precision.
func exceededProblem(result evidence.RecordedResult, name string) string {
	sc := result.Scenario
	entry, recorded := sc.ExceededLimits[name], sc.Limits[name]
	measurement, ok := exceededLimits[result.Key][name]
	if !ok {
		return name + " is not a limit whose overrun alone this result may disclose"
	}
	measuredText, limitText, ok := strings.Cut(entry, " > ")
	measured, errMeasured := time.ParseDuration(measuredText)
	limit, errLimit := time.ParseDuration(limitText)
	want, errRecorded := time.ParseDuration(recorded)
	got, isMeasured := durationOf(sc.Measurements[measurement])
	switch {
	case !ok || errMeasured != nil || errLimit != nil:
		return fmt.Sprintf("exceeded %s %q does not read as a measured duration over the limit", name, entry)
	case errRecorded != nil || limit != want:
		return fmt.Sprintf("exceeded %s %q names another limit than the recorded %s", name, entry, recorded)
	case measured <= limit:
		return fmt.Sprintf("exceeded %s %q does not exceed the limit", name, entry)
	case !isMeasured:
		return fmt.Sprintf("%s is not measured, so exceeded %s %q cannot be checked", measurement, name, entry)
	case measured.Round(time.Millisecond) != got.Round(time.Millisecond):
		return fmt.Sprintf("exceeded %s %q does not match the recorded %s %s", name, entry, measurement, got)
	}
	return ""
}

// durationOf is a duration measurement as summary.json records it: a
// duration string ("24.512s") or a number of seconds. Anything else, such as
// "unknown", is not measured.
func durationOf(value any) (time.Duration, bool) {
	if !validMeasurement(durationValue, value) {
		return 0, false
	}
	if s, ok := value.(string); ok {
		d, _ := time.ParseDuration(s)
		return d, true
	}
	n, _ := number(value)
	return time.Duration(n * float64(time.Second)), true
}

// measuredProblem is why a passed must-measure result does not qualify, or "".
func measuredProblem(result evidence.RecordedResult) string {
	sc := result.Scenario
	if sc.FaultConfirmed == nil || !*sc.FaultConfirmed {
		return "the fault is not recorded as confirmed"
	}
	rule, ok := v01Measured[result.Key]
	if sc.NoTriggerMasterKept {
		// judgeV01 has already refused the marker on any other result.
		rule = masterKeptMeasured
	}
	if !ok {
		return "evidence not recorded: no measurement rule is defined for this variant"
	}
	for _, name := range rule.measured {
		if !validMeasurement(measurementKinds[name], sc.Measurements[name]) {
			return name + " is not measured"
		}
	}
	for _, name := range rule.zero {
		if value := sc.Measurements[name]; !isZero(value) {
			return fmt.Sprintf("%s is %v, not 0", name, value)
		}
	}
	if result.Key == slaveIsolatedKey {
		return lowerRankProblem(sc)
	}
	return ""
}

// lowerRankProblem is why the result of the cut of a slave ranked below the
// master does not show the quarantine the decision of 2026-12-08 UTC
// requires, beyond its measured rule, or "": the first quarantine must be
// WriteQuarantinedMemberUnverified, quarantine_limit must be recorded as set
// and not exceeded by quarantineWithin, and the managed -rw path must have
// been seen closed, no earlier than lowerRankProxyAllowance after every -rw
// Broker Pod gone and every -rw endpoint empty, and earlier than
// lowerRankClosureBound after the cut.
func lowerRankProblem(sc evidence.Scenario) string {
	m := sc.Measurements
	if reason := m[quarantineReason]; reason != memberUnverified {
		return fmt.Sprintf("%s is %v, not %s: the cut of a slave ranked below the master must start that "+
			"quarantine", quarantineReason, reason, memberUnverified)
	}
	limit, err := time.ParseDuration(sc.Limits[limitQuarantine])
	if err != nil || limit <= 0 {
		return fmt.Sprintf("%s is not recorded as a set limit (%q), so the closure within it cannot be checked",
			limitQuarantine, sc.Limits[limitQuarantine])
	}
	if within, _ := durationOf(m[quarantineWithin]); within > limit {
		return fmt.Sprintf("%s %s exceeds %s %s", quarantineWithin, within, limitQuarantine, limit)
	}
	closed, _ := durationOf(m[lowerRankPathClosed])
	for _, name := range []string{rwPodsGone, rwEndpointsEmpty} {
		if seen, _ := durationOf(m[name]); closed < seen+lowerRankProxyAllowance {
			return fmt.Sprintf("%s %s is less than %s after %s %s: the path cannot be seen closed before both "+
				"and the kube-proxy allowance", lowerRankPathClosed, closed, lowerRankProxyAllowance, name, seen)
		}
	}
	if closed >= lowerRankClosureBound {
		return fmt.Sprintf("%s %s: the managed -rw path was not seen closed earlier than %s after the cut",
			lowerRankPathClosed, closed, lowerRankClosureBound)
	}
	return ""
}

// validMeasurement reports whether value is a measured value of the kind:
// "unknown", an empty string, a value of another type or an empty map is not.
func validMeasurement(kind measureKind, value any) bool {
	switch kind {
	case durationValue:
		if s, ok := value.(string); ok {
			d, err := time.ParseDuration(s)
			return err == nil && d >= 0
		}
		n, ok := number(value)
		return ok && n >= 0
	case countValue:
		return isCount(value)
	case nameValue:
		s, ok := value.(string)
		return ok && s != "" && s != evidence.Unknown
	case classesValue:
		classes, ok := value.(map[string]any)
		if !ok || len(classes) == 0 {
			return false
		}
		for _, count := range classes {
			if !isCount(count) {
				return false
			}
		}
		return true
	}
	return false
}

// number is a JSON number as a float, as summary.json records it
// (json.Number) or as a caller built it.
func number(value any) (float64, bool) {
	switch v := value.(type) {
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	case float64:
		return v, true
	case int:
		return float64(v), true
	}
	return 0, false
}

// isCount reports whether value is a non-negative whole number.
func isCount(value any) bool {
	n, ok := number(value)
	return ok && n >= 0 && n == math.Trunc(n)
}

// isZero reports whether a measurement is the number zero, as summary.json
// records it (json.Number) or as a caller built it. Only the literal JSON
// number 0 is accepted, not "0.0", a string or false: a safety count in any
// other form fails closed.
func isZero(value any) bool {
	switch v := value.(type) {
	case json.Number:
		return v.String() == "0"
	case float64:
		return v == 0
	case int:
		return v == 0
	}
	return false
}

// requiredVerdict is the v0.1 verdict of one required variant.
type requiredVerdict struct {
	id, variant, key string
	scope            v01Scope
	records          int
	verdict          releaseVerdict
	reason           string
}

// requiredVariants lists every registered result of the families whose scope
// is a v0.1 requirement, at both levels, and a row for each family without a
// registered result. A variant is Go only when it has a record and every
// record of it is Go.
func requiredVariants(families []string, byKey map[string][]verifiedResult) []requiredVerdict {
	var rows []requiredVerdict
	for _, family := range families {
		found := false
		for _, level := range []string{evidence.LevelKind, evidence.LevelVMLab} {
			for _, key := range evidence.RegisteredKeys(level) {
				entry, err := evidence.ResolveKey(key)
				if err != nil || entry.Family != family || len(entry.Aliases) == 0 {
					continue
				}
				found = true
				id, variant, _ := strings.Cut(entry.Aliases[0], "/")
				scope := scopeOf(scenario{ID: id, Variant: variant})
				if scope != scopeMustPass && scope != scopeMustMeasure {
					continue
				}
				rows = append(rows, requiredVariant(id, variant, key, scope, byKey[key]))
			}
		}
		if !found {
			rows = append(rows, requiredVerdict{id: family, key: "-", scope: scopeOf(scenario{ID: family}),
				verdict: verdictNoGo, reason: "evidence not recorded: no registered result of this scenario exists, " +
					"so no recorded run can prove it"})
		}
	}
	return rows
}

func requiredVariant(id, variant, key string, scope v01Scope, records []verifiedResult) requiredVerdict {
	row := requiredVerdict{id: id, variant: variant, key: key, scope: scope, records: len(records), verdict: verdictGo}
	if len(records) == 0 {
		row.verdict, row.reason = verdictNoGo, "no result was recorded"
		return row
	}
	disclosed := 0
	for _, r := range records {
		if !countsAsGo(r.verdict) {
			row.verdict, row.reason = verdictNoGo, r.run+": "+r.reason
			return row
		}
		if r.verdict != verdictGo {
			disclosed++
		}
	}
	row.reason = fmt.Sprintf("every record is Go (%d)", len(records))
	if disclosed > 0 {
		row.reason = fmt.Sprintf("every record is Go (%d), %d of them measured and disclosed", len(records),
			disclosed)
	}
	return row
}

// rawVerdict shows a raw verdict as the matrix does, and one that is not a
// contract verdict as it was recorded.
func rawVerdict(value evidence.Result) string {
	if shown := verdict(value); shown != "" {
		return shown
	}
	return cell(string(value))
}

// cell keeps a value on one Markdown table row.
func cell(value string) string {
	return strings.NewReplacer("|", `\|`, "\n", " ", "\r", " ").Replace(value)
}
