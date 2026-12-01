//go:build e2e
// +build e2e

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

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/utils"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The variants of S03 in docs/testing/scenario-contract.md. One abrupt
// variant runs while the first member of the node list is the master: CUBRID
// was observed to elect that member again in most runs, when it is back
// before another one has taken over, and to promote a slave in others
// (docs/poc/RESULTS.md, POC-19). The other abrupt variant runs with
// whichever member is the master by then.
const (
	s03AbruptFirst = "abrupt-first-member"
	s03Graceful    = "graceful"
	s03Abrupt      = "abrupt"
)

// s03Variants lists the variants. The order in which they run is set where
// the steps are registered (ha_bootstrap_test.go).
var s03Variants = []string{s03AbruptFirst, s03Abrupt, s03Graceful}

// s03Clients names the workload client of each variant.
var s03Clients = map[string]string{s03AbruptFirst: "s03f", s03Graceful: "s03g", s03Abrupt: "s03a"}

// s03FlowLimits bound the steps of the fault flow. They are generous waits
// for the test to end, not the limits the scenario is judged by.
var s03FlowLimits = faults.Limits{
	Confirm: 5 * time.Minute,
	Outcome: 10 * time.Minute,
	Cleanup: time.Minute,
	Poll:    2 * time.Second,
}

// activeMasterAmong returns the first of the given members that CUBRID
// reports as an active master, or "".
func (r *haRun) activeMasterAmong(ctx context.Context, pods []string) string {
	for _, pod := range pods {
		out, err := r.kubectl(ctx, "exec", pod, "--", "bash", "-c", `PATH="${CUBRID}/bin:${PATH}" cubrid heartbeat status`)
		if err == nil && strings.Contains(out, "current "+pod+", state master") &&
			strings.Contains(out, "registered_and_active") {
			return pod
		}
	}
	return ""
}

// activeMasters returns the members that CUBRID reports as an active master,
// asked one after another. A member that does not answer is not counted.
func (r *haRun) activeMasters(ctx context.Context) []string {
	var masters []string
	for _, pod := range r.members {
		if r.activeMasterAmong(ctx, []string{pod}) != "" {
			masters = append(masters, pod)
		}
	}
	return masters
}

// identities returns the Pod UID and container restart count of each of the
// given members, or faults.UnknownIdentity where it could not be read.
func (r *haRun) identities(ctx context.Context, members []string) map[string]string {
	ids := make(map[string]string, len(members))
	for _, member := range members {
		out, err := r.kubectl(ctx, "get", "pod", member,
			"-o", "jsonpath={.metadata.uid}/{.status.containerStatuses[0].restartCount}")
		if err != nil || strings.HasPrefix(out, "/") || strings.HasSuffix(out, "/") {
			out = faults.UnknownIdentity
		}
		ids[member] = out
	}
	return ids
}

// statusSnapshot is the conditions, the primary and the last observation
// time of the CubridCluster as one read returned them.
type statusSnapshot struct {
	primary    string
	conditions map[string]string
	// lastObserved is status.lastObservedTime; zero when it is not set.
	lastObserved time.Time
	// details is the same read with each Condition's reason, message and
	// transition time and with status.instances, as the Condition agreement
	// check compares them (conditions_test.go).
	details faults.ConditionSample
}

func (r *haRun) status(ctx context.Context) (statusSnapshot, error) {
	out, err := r.kubectl(ctx, "get", "cubridcluster", r.cluster, "-o", "json")
	if err != nil {
		return statusSnapshot{}, err
	}
	return parseStatus(out)
}

// parseStatus reads the status from the JSON of one CubridCluster.
func parseStatus(out string) (statusSnapshot, error) {
	var cluster struct {
		Status struct {
			CurrentPrimary   string     `json:"currentPrimary"`
			LastObservedTime *time.Time `json:"lastObservedTime"`
			Conditions       []struct {
				Type               string    `json:"type"`
				Status             string    `json:"status"`
				Reason             string    `json:"reason"`
				Message            string    `json:"message"`
				LastTransitionTime time.Time `json:"lastTransitionTime"`
			} `json:"conditions"`
			Instances []struct {
				Name             string     `json:"name"`
				Role             string     `json:"role"`
				LastObservedTime *time.Time `json:"lastObservedTime"`
			} `json:"instances"`
		} `json:"status"`
	}
	if err := json.Unmarshal([]byte(out), &cluster); err != nil {
		return statusSnapshot{}, err
	}
	s := statusSnapshot{primary: cluster.Status.CurrentPrimary, conditions: map[string]string{}}
	s.details = faults.ConditionSample{Conditions: map[string]faults.ConditionState{},
		CurrentPrimary: cluster.Status.CurrentPrimary}
	if cluster.Status.LastObservedTime != nil {
		s.lastObserved = *cluster.Status.LastObservedTime
		s.details.LastObserved = s.lastObserved
	}
	for _, c := range cluster.Status.Conditions {
		s.conditions[c.Type] = c.Status
		s.details.Conditions[c.Type] = faults.ConditionState{Status: c.Status, Reason: c.Reason, Message: c.Message,
			LastTransitionTime: c.LastTransitionTime}
	}
	for _, in := range cluster.Status.Instances {
		m := faults.MemberStatus{Name: in.Name, Role: in.Role}
		if in.LastObservedTime != nil {
			m.LastObserved = *in.LastObservedTime
		}
		s.details.Instances = append(s.details.Instances, m)
	}
	return s, nil
}

// window is a span of time seen by sampling: from the first sample in which
// something held to the first later sample in which it no longer did.
type window struct {
	from, to time.Time
}

// length is the window's duration, or "not observed" when no sample fell in
// it and "not ended" when it was still open at the last sample.
func (w window) length() string {
	switch {
	case w.from.IsZero():
		return "not observed"
	case w.to.IsZero():
		return "not ended"
	}
	return w.to.Sub(w.from).Round(time.Millisecond).String()
}

// startClient starts a workload client that keeps writing through the
// read-write Service, and every fourth operation reads its last acknowledged
// write back (#294), until it is stopped. It waits until ten of its operations
// were acknowledged.
func (r *haRun) startClient(id string) {
	file := "/tmp/" + id
	_, err := r.client(context.Background(), fmt.Sprintf("CLIENT_ID=%s OPS=100000 INTERVAL_MS=100 ROLLBACK_EVERY=7"+
		" READ_EVERY=4 nohup workload run > %[2]s.jsonl 2> %[2]s.err & echo $! > %[2]s.pid", id, file))
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	r.mu.Lock()
	r.running[id] = true
	r.mu.Unlock()
	EventuallyWithOffset(1, func(g Gomega) {
		out, err := r.client(context.Background(), fmt.Sprintf("grep -c '\"acknowledged\"' %s.jsonl", file))
		g.Expect(err).NotTo(HaveOccurred())
		acknowledged, err := strconv.Atoi(strings.TrimSpace(out))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(acknowledged).To(BeNumerically(">=", 10))
	}, time.Minute, time.Second).Should(Succeed(), "client %s did not get ten operations acknowledged", id)
}

// killClient stops a client started with startClient. It is safe to call
// more than once.
func (r *haRun) killClient(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = r.client(ctx, fmt.Sprintf("kill $(cat /tmp/%s.pid) 2>/dev/null; true", id))
}

// lastAnswerAcknowledged reports whether the latest answer a running client
// received is an acknowledgement.
func (r *haRun) lastAnswerAcknowledged(ctx context.Context, id string) bool {
	last, err := r.client(ctx, fmt.Sprintf("grep -v '\"attempted\"' /tmp/%s.jsonl | tail -n 1", id))
	return err == nil && strings.Contains(last, `"event":"acknowledged"`)
}

// liveRecovery reads the history of a client that is still running and returns
// what workload.Recovery finds in it since faultAt: when the client recovered
// and for how long it has been acknowledged without interruption since. A line
// the client is still writing is left out. It changes nothing.
func (r *haRun) liveRecovery(id string, faultAt time.Time) (time.Time, time.Duration, bool) {
	text, err := r.client(context.Background(), fmt.Sprintf("cat /tmp/%s.jsonl", id))
	if err != nil {
		return time.Time{}, 0, false
	}
	if cut := strings.LastIndex(text, "\n"); cut >= 0 {
		text = text[:cut+1]
	} else {
		return time.Time{}, 0, false
	}
	events, err := workload.ReadEvents(strings.NewReader(text))
	if err != nil {
		return time.Time{}, 0, false
	}
	return workload.Recovery(events, faultAt)
}

// stopClient stops a client, adds its history to the run's and returns its
// events and its operations by outcome.
func (r *haRun) stopClient(id string) ([]workload.Event, workload.History) {
	text, err := r.collectClient(id)
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	events, err := workload.ReadEvents(strings.NewReader(text))
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	history, err := workload.ReadHistory(strings.NewReader(text))
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	r.addHistory(text)
	if errors, err := r.client(context.Background(),
		fmt.Sprintf("tail -n 5 /tmp/%s.err", id)); err == nil && strings.TrimSpace(errors) != "" {
		_, _ = fmt.Fprintf(GinkgoWriter, "client %s stderr:\n%s\n", id, errors)
	}
	return events, history
}

// collectClient stops a client and returns the complete lines of what it
// recorded. The client is no longer running once they were read.
func (r *haRun) collectClient(id string) (string, error) {
	r.killClient(id)
	text, err := r.client(context.Background(), fmt.Sprintf("sleep 1; cat /tmp/%s.jsonl", id))
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	delete(r.running, id)
	r.mu.Unlock()
	// A client that is stopped while it writes a line leaves that line unfinished.
	if cut := strings.LastIndex(text, "\n"); cut >= 0 {
		text = text[:cut+1]
	}
	return text, nil
}

// roleLog records what CUBRID reports on every member, each time it changes,
// for the message of a step that does not end as expected.
type roleLog struct {
	lines []string
	last  string
}

// sample asks every member for its node and server state.
func (l *roleLog) sample(ctx context.Context, r *haRun) {
	states := make([]string, 0, len(r.members))
	for _, pod := range r.members {
		out, err := r.kubectl(ctx, "exec", pod, "--", "bash", "-c", `PATH="${CUBRID}/bin:${PATH}" cubrid heartbeat status`)
		state := "unreachable"
		if err == nil {
			state = "no state"
			for _, line := range strings.Split(out, "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "HA-Node Info") || strings.HasPrefix(line, "Server ") {
					state = strings.TrimPrefix(state+" | "+line, "no state | ")
				}
			}
		}
		states = append(states, pod+": "+state)
	}
	now := strings.Join(states, "; ")
	if now == l.last {
		return
	}
	l.last = now
	line, _ := json.Marshal(map[string]string{"t": time.Now().UTC().Format(time.RFC3339Nano), "roles": now})
	l.lines = append(l.lines, string(line))
}

// replicationStateLimit bounds how long replicationState may take in all;
// each kubectl call it makes is stopped at that deadline, and each API
// request also after 20 s. Each CUBRID command in a member is stopped after
// 15 s (memberReplicationScript), so that a member that is gone or
// restarting cannot use up the budget of the others.
const replicationStateLimit = 2 * time.Minute

// kubectlExec is kubectl's subcommand that runs a command in a container.
const kubectlExec = "exec"

// memberReplicationScript prints, inside a member's container, what bears on
// whether the member applies the master's log (#357): heartbeat status; for
// each other member ($2...) applyinfo for the log copied from it and the
// last lines of its copylogdb and applylogdb error logs, with repeated
// messages counted; the server error log's recovery, checkpoint, HA mode and
// volume lock lines; and the database's active log lock file. $1 is the
// database. Every part is bounded.
const memberReplicationScript = `db=$1; shift
PATH="${CUBRID}/bin:${PATH}"
logs="${CUBRID}/log"
echo "== heartbeat status"; timeout 15 cubrid heartbeat status 2>&1 | head -n 40
for src in "$@"; do
  [ "$src" = "$HOSTNAME" ] && continue
  echo "== applyinfo for the log copied from $src"
  timeout 15 cubrid applyinfo -L "${CUBRID_DATABASES}/${db}_${src}" -r "$src" -a "$db" 2>&1 | head -n 60
  for f in "${logs}/${db}@${src}_copylogdb.err" "${logs}/${db}@localhost_applylogdb_${db}_${src}.err"; do
    echo "== $(basename "$f"): first and last time stamps, then the last messages with repeats counted"
    [ -f "$f" ] || { echo "(no file)"; continue; }
    grep '^Time' "$f" | sed -n '1p;$p' | cut -c1-40
    grep -v -e '^Time' -e '^$' -e '^\*\*\* The previous' "$f" | tail -n 2000 | uniq -c | tail -n 15 | cut -c1-400
  done
done
echo "== server error log: recovery, checkpoint, HA mode and volume lock lines"
cat "${logs}"/server/"${db}"_[0-9]*.err 2>/dev/null \
  | grep -B1 -e 'Log recovery' -e 'Checkpoint' -e 'HA mode is changed' -e 'Unable to mount' \
  | grep -v '^--$' | sed -E 's/^(Time: [^ ]+ [^ ]+) .*/\1/' | tail -n 60 | cut -c1-400
echo "== active log lock file"; head -c 200 "${CUBRID_DATABASES}/${db}/${db}_lgat__lock" 2>&1; echo`

// replicationState records, after every abrupt variant, what each member
// reports about the master's log and when the deleted Pod's containers and
// its replacement's ran, to S03/<variant>/replication-state.txt, which is
// added to the scenario's evidence. #357 asks whether a returning master's
// log can stop continuing what the slaves copied; Kind was seen to start a
// force-deleted StatefulSet Pod's replacement while the old container still
// ran (docs/poc/RESULTS.md, POC-28). It is recorded on success as well, so
// that the margin between the two can be compared across runs. It takes at
// most replicationStateLimit and ends with the spec's context, so it does
// not run past the suite's deadline; what could not be read in time is
// recorded with its error. A failed call records its exit error only: the
// command is known from this code and its output is recorded once. The file
// is redacted.
func (r *haRun) replicationState(spec context.Context, variant string, result *evidence.Scenario) {
	if variant == s03Graceful {
		return
	}
	ctx, cancel := context.WithTimeout(spec, replicationStateLimit)
	defer cancel()
	kubectl := func(args ...string) (string, error) {
		out, err := utils.Run(exec.CommandContext(ctx, "kubectl",
			append([]string{"--request-timeout=20s", "-n", r.namespace}, args...)...))
		// utils.Run wraps the exit error with the command and its output.
		if wrapped, ok := err.(interface{ Unwrap() error }); ok && wrapped.Unwrap() != nil {
			err = wrapped.Unwrap()
		}
		return out, err
	}
	var b strings.Builder
	add := func(format string, args ...any) { _, _ = fmt.Fprintf(&b, format+"\n", args...) }
	add("taken at: %s", time.Now().UTC().Format(time.RFC3339Nano))
	// The Events of every Pod of the member names, old and new: the deleted
	// Pod's Killing and the replacement's Created and Started, by Pod UID.
	events, err := kubectl("get", "events", "--sort-by=.metadata.creationTimestamp", "-o",
		`jsonpath={range .items[?(@.involvedObject.kind=="Pod")]}`+
			`{.metadata.creationTimestamp} {.eventTime} {.involvedObject.name} {.involvedObject.uid} `+
			`{.reason} {.message}{"\n"}{end}`)
	add("\nPod Events (err %v):\n%s", err, strings.Join(lastLines(events, maxLogLines, nil, r.members...), "\n"))
	for _, member := range r.members {
		started, serr := kubectl("get", "pod", member, "-o",
			`jsonpath={.metadata.uid} {.metadata.creationTimestamp} `+
				`init {.status.initContainerStatuses[*].state.terminated.startedAt} `+
				`{.status.initContainerStatuses[*].state.terminated.finishedAt} `+
				`cubrid {.status.containerStatuses[?(@.name=="cubrid")].restartCount} `+
				`{.status.containerStatuses[?(@.name=="cubrid")].state.running.startedAt}`)
		add("\n%s: Pod uid, created, init container start and end, cubrid restarts and start: %s (err %v)",
			member, started, serr)
		out, err := kubectl(append([]string{kubectlExec, member, "-c", "cubrid", "--", "bash", "-c",
			memberReplicationScript, "replication-state", r.database}, r.members...)...)
		add("%s (err %v):\n%s", member, err, out)
	}
	if file := writeScenarioFile("S03/"+variant+"/replication-state.txt", []byte(b.String())); file != "" &&
		!slices.Contains(result.Evidence, file) {
		result.Evidence = append(result.Evidence, file)
	}
}

// s03FailoverLimit is the limit on the recovery of a variant. A master Pod
// deleted with --force is not confirmed terminated, so the write quarantine
// keeps the read-write path closed until the deleted member's new Pod is
// verified: the abrupt variants are judged by quarantined_failover_limit. The
// graceful deletion, whose termination the kubelet confirms, keeps
// failover_limit (ADR-0005, section 8, as amended by #870).
func s03FailoverLimit(variant string) faults.Limit {
	if variant == s03Graceful {
		return failoverLimit
	}
	return quarantinedFailoverLimit
}

// s03Step registers one variant of S03 (primary Pod termination) of the
// scenario contract. The run continues on the cluster the earlier steps left,
// with the workload client writing through the read-write Service while the
// master's Pod is deleted.
func s03Step(r *haRun, variant string) {
	It("S03/"+variant+": one member is master again after the master Pod is deleted, and no acknowledged write is lost",
		// Each step also records S09 clean, from the deleted master's return.
		Label(evidence.KindLabels("S03", evidence.Requirement{ID: "S03", Variant: variant}.Label(),
			"S09", evidence.Requirement{ID: "S09", Variant: "clean"}.Label())...), func(ctx SpecContext) {
			var needs func(context.Context) error
			if variant == s03AbruptFirst {
				needs = r.needsFirstMemberAsMaster
			}
			r.enter(needs)
			r.s03(ctx, variant)
		})
}

func (r *haRun) s03(spec context.Context, variant string) {
	result := evidence.Scenario{ID: "S03", Variant: variant, Result: evidence.Fail,
		Reason: "a check of S03 failed; see the test output"}
	// Reported also when a check below fails.
	defer func() { recordScenario(result) }()
	logs := r.scenarioLogs("S03/" + variant)
	faultEnded := true
	defer func() { logs.conclude(spec, faultEnded, &result) }()
	// Runs before the scenario is recorded, also when a check below failed.
	defer func() { r.replicationState(spec, variant, &result) }()

	client := s03Clients[variant]
	// The deleted master's return is recorded as its own S09 `clean` result,
	// also when a check below fails.
	rejoin := s09Rejoin{s03Variant: variant, outcomeReason: "S03 ended before the fault"}
	defer func() { recordScenario(s09CleanResult(rejoin, rejoinLimit)) }()

	By("recording the starting state")
	master, _, err := r.master(context.Background())
	Expect(err).NotTo(HaveOccurred())
	uid, err := r.kubectl(context.Background(), "get", "pod", master, "-o", "jsonpath={.metadata.uid}")
	Expect(err).NotTo(HaveOccurred())
	// The fault deletes the master's Pod only: the other members keep their
	// Pods and containers.
	untouched := r.identities(context.Background(),
		slices.DeleteFunc(slices.Clone(r.members), func(m string) bool { return m == master }))

	By("keeping the logs the deleted Pod would take with it")
	logs.beforeFault(spec)

	By("starting a client that keeps writing through the read-write Service")
	r.startClient(client)
	defer r.killClient(client)

	By("reading the cluster's Conditions and every member's heartbeat every two seconds")
	sampler := r.sampleConditions(conditionSampling{roles: true})
	defer sampler.stop()
	var outcome faults.Outcome
	var newMaster string
	var events []workload.Event
	// The sampled reads are judged on every way out of the scenario, so a
	// read in the wait with RoutingReady=True and PrimaryResolved not True
	// fails S03 also when the wait or a later check did not pass. The
	// complete run judges them below, with the client's operations.
	conditionsJudged := false
	defer func() {
		if conditionsJudged {
			return
		}
		// Without the outcome the rule on the new master has nothing to
		// judge, and a Check left running may still write newMaster.
		master := ""
		if outcome.Result == evidence.Pass {
			master = newMaster
		}
		result, _ = s03Conditions(variant, result, sampler.stop(), events, outcome.Timeline, master)
	}()

	By("deleting the master Pod and waiting for a new master, the operator's status and the client")
	var electedAt, noticedAt time.Time
	check, recoveryState := newS03RecoveryCheck(s03RecoveryProbe{
		members: r.members,
		replacement: func(ctx context.Context) (s03ReplacementObservation, error) {
			return r.readS03Replacement(ctx, master)
		},
		activeMasters: r.activeMasters, master: r.master, status: r.status,
		formationTime:          r.formationTime,
		lastAnswerAcknowledged: func(ctx context.Context) bool { return r.lastAnswerAcknowledged(ctx, client) },
		now:                    time.Now,
	}, master, uid)
	faultEnded = false
	outcome = r.runFault(faults.Scenario{
		Fault:  logs.observeFault(podDeletion{namespace: r.namespace, pod: master, uid: uid, force: variant != s03Graceful}),
		Limits: s03FlowLimits,
		// One status read right after the fault is confirmed lies between the
		// fault and the outcome however soon the outcome comes (#1027).
		Confirmed: sampler.readNow,
		Before: func(ctx context.Context) error {
			now, _, err := r.master(ctx)
			if err != nil {
				return err
			}
			if now != master {
				return fmt.Errorf("the master is %s, not %s", now, master)
			}
			// This variant is about the first member as master. The other
			// abrupt variant takes whichever member is the master: what the
			// step before it leaves is CUBRID's choice (POC-19).
			if first := r.members[0]; variant == s03AbruptFirst && master != first {
				return fmt.Errorf("this variant needs the first member %s as master, and the master is %s", first, master)
			}
			return nil
		},
		Check: check,
	})
	recoverySnapshot, recoveryFile, recoveryNote := finishS03Recovery(outcome, recoveryState, variant,
		redactor, writeScenarioFile)
	newMaster, electedAt, noticedAt = recoverySnapshot.newMaster, recoverySnapshot.electedAt, recoverySnapshot.noticedAt
	// The master's Pod was deleted at FaultIssuedAt, and the recovery check
	// first accepted a member as the only active master at electedAt.
	r.addFailover(outcome.FaultIssuedAt, electedAt)
	addEvidence(&result, recoveryFile)
	if recoveryNote != "" {
		_, _ = fmt.Fprintln(GinkgoWriter, "warning: "+recoveryNote)
		updateSummary(func(s *evidence.Summary) { s.Notes = append(s.Notes, "S03/"+variant+": "+recoveryNote) })
	}
	faultEnded = outcome.CleanupSucceeded
	timeline := writeTimeline("S03/"+variant+"/timeline.jsonl", outcome.Timeline)
	result.FaultConfirmed = &outcome.FaultConfirmed
	result.CleanupSucceeded = &outcome.CleanupSucceeded
	rejoin.faultConfirmed, rejoin.cleanupSucceeded = result.FaultConfirmed, result.CleanupSucceeded
	rejoin.formerMaster, rejoin.newMaster = master, newMaster
	rejoin.outcomeReached, rejoin.outcomeReason = outcome.Result == evidence.Pass, outcome.Reason
	if rejoin.outcomeReached {
		rejoin.allBack = outcome.OutcomeAt.Sub(outcome.FaultIssuedAt)
	}
	if timeline != "" {
		rejoin.evidence = []string{timeline}
	}
	if outcome.Result != evidence.Pass {
		result.Result, result.Reason = outcome.Result, outcome.Reason
		// Preserve the first failure verdict, but stop the client and attempt
		// the SQL/member comparison before the namespace is cleaned up.
		// Even a successful data check cannot turn this failed fault into pass.
		// Stop further client writes even when the fault did not converge.
		// The client-only stop/history commands share a bounded context, so a
		// missing client Pod cannot prevent the failed scenario from ending.
		collectCtx, collectCancel := context.WithTimeout(context.Background(), 15*time.Second)
		history, historyErr := collectFailedClient(collectCtx, client, r.client)
		collectCancel()
		if historyErr == nil {
			r.mu.Lock()
			delete(r.running, client)
			r.mu.Unlock()
		}
		var report workload.Report
		var dataErr error
		if historyErr == nil && strings.TrimSpace(history) != "" {
			r.addHistory(history)
			if reason := s03DataCheckBlocked(outcome); reason != "" {
				dataErr = fmt.Errorf("%s", reason)
			} else {
				ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
				report, dataErr = r.dataCheck(ctx)
				cancel()
			}
		} else {
			if historyErr == nil {
				historyErr = fmt.Errorf("the client produced no complete history lines")
			}
			dataErr = fmt.Errorf("not run: the fault client's history was unavailable")
		}
		result.Evidence = append(result.Evidence, s03FailedOutcomeFiles(variant, history, historyErr,
			report, dataErr, writeScenarioFile)...)
	}
	Expect(outcome.Result).To(Equal(evidence.Pass), "S03/%s: %s", variant, outcome.Reason)

	By("letting the client run for the stable period, with one active master throughout, then stopping it")
	Consistently(func() error {
		masters := r.activeMasters(context.Background())
		if len(masters) < 2 {
			return nil
		}
		return faults.CheckOneMaster(masters, r.activeMasters(context.Background()))
	}, stablePeriod.Value+2*time.Second, 3*time.Second).Should(Succeed())
	rounds := sampler.stop()
	// How long the operator reported the primary as not resolved and the
	// routing as not ready after the fault, as far as the sampled reads show:
	// from a read between the fault and the outcome to the next read that
	// shows the Condition True again.
	unresolved := notTrueWindow(rounds, "PrimaryResolved", outcome.FaultIssuedAt, outcome.OutcomeAt)
	notRouting := notTrueWindow(rounds, "RoutingReady", outcome.FaultIssuedAt, outcome.OutcomeAt)
	events, history := r.stopClient(client)

	recoveredAt, stable, recovered := workload.Recovery(events, outcome.FaultIssuedAt)
	Expect(recovered).To(BeTrue(), "the client's last answer after the fault is not an acknowledgement")
	Expect(stable).To(BeNumerically(">=", stablePeriod.Value),
		"the client was acknowledged without interruption for %s only", stable)
	recovery := recoveredAt.Sub(outcome.FaultIssuedAt)

	By("checking that the master did not change a second time")
	now, nowSlaves, err := r.master(context.Background())
	Expect(err).NotTo(HaveOccurred())
	Expect(now).To(Equal(newMaster), "the master after the stable period")
	if newMaster != master {
		Expect(nowSlaves).To(ContainElement(master), "the former master is a slave")
	}
	rejoin.formerMasterSlave = slices.Contains(nowSlaves, master)
	primary, err := r.kubectl(context.Background(),
		"get", "cubridcluster", r.cluster, "-o", "jsonpath={.status.currentPrimary}")
	Expect(err).NotTo(HaveOccurred())
	Expect(primary).To(Equal(newMaster))
	By("checking that the manager's metrics report the new master as the status does (#253)")
	metricsFile := r.metricsFollowStatus("S03/"+variant+"/metrics.txt", afterFailover(master, newMaster))
	addEvidence(&result, metricsFile)

	By("checking that the members the fault did not touch kept their Pods and containers")
	// A read that fails is retried; one that keeps failing counts as changed.
	var after map[string]string
	Eventually(func() bool {
		after = r.identities(context.Background(), slices.Collect(maps.Keys(untouched)))
		return !slices.Contains(slices.Collect(maps.Values(after)), faults.UnknownIdentity)
	}, time.Minute, 3*time.Second).Should(BeTrue())
	Expect(faults.CheckUnchanged(untouched, after)).To(Succeed())

	// The Operator saw the primary become unresolved and resolved again; that
	// is in its Events and, under the same names, in its log
	// (docs/observability.md, section "Transitions").
	By("reading the change of the primary from the operator's Events and log")
	Eventually(func(g Gomega) {
		recorded, err := r.kubectl(context.Background(),
			"get", "events", "--field-selector", "involvedObject.name="+r.cluster,
			"-o", `jsonpath={range .items[*]}{.reason}{"\n"}{end}`)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(recorded).To(ContainSubstring("PrimaryUnresolved"))
		g.Expect(recorded).To(ContainSubstring("PrimaryResolved"))
		operatorLog, err := utils.Run(exec.Command("kubectl", "-n", namespace, "logs", "-l", operatorSelector, "--tail=-1"))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(operatorLog).To(ContainSubstring(`"event":"primary_unresolved"`))
		g.Expect(operatorLog).To(ContainSubstring(`"event":"primary_resolved"`))
		g.Expect(operatorLog).To(ContainSubstring(`"component":"operator"`))
	}, time.Minute, 3*time.Second).Should(Succeed())

	By("applying the data rules to every member and to both Services")
	report := r.passingDataCheck("S03/"+variant, 3*time.Minute)
	storeEvidence := r.evidenceOnce("S03/"+variant, report)
	defer storeEvidence()
	for _, slave := range nowSlaves {
		count, err := r.failCount(context.Background(), slave, newMaster)
		Expect(err).NotTo(HaveOccurred())
		Expect(count).To(BeZero(), "fail count of the applier on %s", slave)
	}

	// The data rules held on every member, the former master among them.
	files, rejoinEvidence := s03AndRejoinEvidence(storeEvidence(), timeline, recoveryFile)
	rejoin.dataChecked, rejoin.evidence = true, rejoinEvidence
	since := func(t time.Time) string { return s03ObservedWithin(t, outcome.FaultIssuedAt) }
	// Writes the client was told are committed while the operator reported
	// the primary as not resolved: open question Q2 of the contract.
	acknowledgedWhileUnresolved := 0
	for _, e := range events {
		if e.Event == workload.Acknowledged && e.Op == workload.OpInsert && !unresolved.from.IsZero() &&
			e.T.After(unresolved.from) &&
			(unresolved.to.IsZero() || e.T.Before(unresolved.to)) {
			acknowledgedWhileUnresolved++
		}
	}
	lossWindow, lossResolution := r.observedLoss(report, outcome.FaultIssuedAt, client)
	bounds := s03Bounds(variant, recovery, stable)
	result = judged(evidence.Scenario{
		ID: "S03", Variant: variant,
		FaultConfirmed: &outcome.FaultConfirmed, CleanupSucceeded: &outcome.CleanupSucceeded,
		Measurements: map[string]any{
			"recoveryTime":               recovery.Round(time.Millisecond).String(),
			"masterBefore":               master,
			"masterAfter":                newMaster,
			"sameMemberMasterAgain":      newMaster == master,
			"stableFor":                  stable.Round(time.Millisecond).String(),
			"electionObservedWithin":     since(electedAt),
			"operatorNoticedWithin":      since(noticedAt),
			"allMembersBackWithin":       since(outcome.OutcomeAt),
			"acknowledgedMissing":        report.AcknowledgedMissing,
			"observedDataLossWindow":     lossWindow,
			"observedDataLossResolution": lossResolution,
			"outcomeUnknown":             history.Counts[workload.Unknown],
			// From samples taken every few seconds during the wait.
			"primaryUnresolvedFor":               unresolved.length(),
			"routingNotReadyFor":                 notRouting.length(),
			"quarantineReasons":                  quarantineReasons(rounds, outcome.FaultIssuedAt),
			"acknowledgedWhilePrimaryUnresolved": acknowledgedWhileUnresolved,
		},
		Operations: &evidence.Operations{
			Attempted: history.Counts[workload.Attempted], Acknowledged: history.Counts[workload.Acknowledged],
			Failed: history.Counts[workload.Failed], Unknown: history.Counts[workload.Unknown],
		},
		Evidence: files,
	}, bounds...)
	// The metrics are evidence of S03 only, not of S09's clean result.
	addEvidence(&result, metricsFile)
	var agreement faults.Agreement
	result, agreement = s03Conditions(variant, result, rounds, events, outcome.Timeline, newMaster)
	// Every other check of the variant held above; the Conditions were
	// compared last, so the cause of a fail is classified only now.
	result = s03TimeLimitOnly(variant, result, bounds, agreement)
	conditionsJudged = true
	Expect(agreement.Disagreements).To(BeEmpty(),
		"S03/%s: the Conditions disagreed with CUBRID's heartbeat; see agreement.txt", variant)
	Expect(agreement.NotJudged).To(BeEmpty(),
		"S03/%s: a rule on the Conditions could not be judged; see agreement.txt", variant)
}

// s03AndRejoinEvidence returns the evidence of an S03 variant whose data
// rules held, the stored files followed by the timeline and the recovery
// record when they were written, and the evidence of its S09 clean result,
// the same files in a list of its own. Each result appends to its list
// later, the manager's memory among them, so the two lists must not share
// an array, or one result's file could replace the other's.
func s03AndRejoinEvidence(stored []string, timeline, recoveryFile string) (s03, rejoin []string) {
	s03 = stored
	if timeline != "" {
		s03 = append(s03, timeline)
	}
	if recoveryFile != "" {
		s03 = append(s03, recoveryFile)
	}
	return s03, slices.Clone(s03)
}

// s09Rejoin is what one S03 variant observed of the deleted master's return:
// the input of the S09 `clean` result it records.
type s09Rejoin struct {
	s03Variant                       string
	faultConfirmed, cleanupSucceeded *bool
	formerMaster, newMaster          string
	// outcomeReached is true when S03's outcome was reached: one active
	// master, every member an active master or a standby slave, the status
	// naming the new master and the client acknowledged. outcomeReason is
	// why it was not.
	outcomeReached bool
	outcomeReason  string
	// allBack is the time from the deletion of the master Pod to the outcome.
	allBack time.Duration
	// formerMasterSlave is true once the former master was read as a slave
	// of the new master after the stable period.
	formerMasterSlave bool
	// dataChecked is true once the data rules held on every member,
	// the former master among them, and every applier's fail count was 0.
	dataChecked bool
	evidence    []string
}

// s09CleanResult is the S09 `clean` result of one S03 variant: the deleted
// master's return as a slave holding every row, judged by rejoin_limit
// (docs/testing/scenario-contract.md, S09). A time not measured is blocked,
// never recorded as 0; a time over the limit fails even when a later check
// of S03 did not complete; otherwise the result passes only when the former
// master was read as a slave and the data rules held on every member. When
// CUBRID elected the deleted member master again (POC-19), no former master
// returned as a slave and the result is not applicable.
func s09CleanResult(r s09Rejoin, limit faults.Limit) evidence.Scenario {
	from := "S03/" + r.s03Variant
	bound := within(limit, r.allBack)
	allBack := any(evidence.Unknown)
	if !r.outcomeReached || r.allBack <= 0 {
		bound.Unmeasured = true
	} else {
		allBack = r.allBack.Round(time.Millisecond).String()
	}
	result := judged(evidence.Scenario{ID: "S09", Variant: "clean",
		FaultConfirmed: r.faultConfirmed, CleanupSucceeded: r.cleanupSucceeded,
		Measurements: map[string]any{"s03Variant": r.s03Variant, "masterBefore": r.formerMaster,
			"masterAfter": r.newMaster, "allMembersBackWithin": allBack},
		Evidence: r.evidence}, bound)
	switch {
	case r.outcomeReached && r.newMaster == r.formerMaster:
		result.Result, result.Reason = evidence.NotApplicable, fmt.Sprintf(
			"CUBRID elected the deleted member %s master again in %s, so no former master returned as a slave",
			r.formerMaster, from)
	case result.Result == evidence.Blocked && !r.outcomeReached:
		result.Reason += fmt.Sprintf(": the outcome of %s was not reached (%s)", from, r.outcomeReason)
	case result.Result == evidence.Blocked:
		result.Reason += ": in " + from
	case result.Result != evidence.Pass:
	case !r.formerMasterSlave:
		result.Result, result.Reason = evidence.Blocked, fmt.Sprintf(
			"the former master %s was not read as a slave after the stable period of %s", r.formerMaster, from)
	case !r.dataChecked:
		result.Result, result.Reason = evidence.Blocked,
			"the data rules did not hold on every member, or were not reached, in "+from
	}
	return result
}

// s03Bounds are the limits S03 is judged by. The time until every member is
// back is the former master's rejoin, which the S09 `clean` result judges by
// rejoin_limit (s09CleanResult), not S03: automatic rejoin of retained data
// is deferred to v0.2. S03 still needs every member back with one master
// before its outcome is reached, within s03FlowLimits.Outcome.
func s03Bounds(variant string, recovery, stable time.Duration) []faults.Bound {
	return []faults.Bound{within(s03FailoverLimit(variant), recovery), stableFor(stable)}
}

// s03TimeLimitOnly records on a fail of the graceful variant that its only
// cause is the time limits it exceeded (evidence.Scenario.TimeLimitOnly),
// and returns result otherwise unchanged. s03 calls it only after every
// other check of the variant held and the limits judged it. It marks the
// fail only when the fault was confirmed and its cleanup succeeded, no
// never-event was recorded, the Conditions agreed with heartbeat and every
// rule on them was judged, the reason is still the limits' own, and
// faults.ExceededOnly names the exceeded limits. The abrupt variants are
// strict gates and are never marked.
func s03TimeLimitOnly(variant string, result evidence.Scenario, bounds []faults.Bound,
	agreement faults.Agreement) evidence.Scenario {
	held := func(b *bool) bool { return b != nil && *b }
	exceeded := faults.ExceededOnly(bounds...)
	if variant != s03Graceful || result.Result != evidence.Fail || exceeded == nil ||
		!held(result.FaultConfirmed) || !held(result.CleanupSucceeded) || len(result.NeverEvents) > 0 ||
		len(agreement.Disagreements) > 0 || len(agreement.NotJudged) > 0 ||
		result.Reason != faults.Judge(bounds...).Reason {
		return result
	}
	result.TimeLimitOnly, result.ExceededLimits = true, exceeded
	return result
}

// quarantineReasons lists, sorted and without repeats, the reasons starting
// with WriteQuarantined that any Condition showed in the sampled reads taken
// from the fault on. It is empty when the reads showed none, and unknown when
// no status read was taken from the fault on: nothing was sampled then.
// It only discloses why the Operator closed the write path; no verdict
// depends on it.
func quarantineReasons(rounds []conditionRound, from time.Time) any {
	reasons := []string{}
	sampled := false
	for _, round := range rounds {
		s := round.Status
		if s == nil || s.ReadStart.Before(from) {
			continue
		}
		sampled = true
		for _, c := range s.Conditions {
			if strings.HasPrefix(c.Reason, "WriteQuarantined") && !slices.Contains(reasons, c.Reason) {
				reasons = append(reasons, c.Reason)
			}
		}
	}
	if !sampled {
		return evidence.Unknown
	}
	slices.Sort(reasons)
	return reasons
}

// s03Conditions applies S03's rules on the Conditions to the sampled reads of
// a variant and gives result what they found (withAgreement). It stores the
// heartbeat sweeps (roles.jsonl), the reads (conditions.jsonl) and the
// verdict (agreement.txt), adds them to the evidence, and records the
// conditionAgreement measurement. newMaster is "" when the outcome was not
// reached.
func s03Conditions(variant string, result evidence.Scenario, rounds []conditionRound, events []workload.Event,
	timeline []faults.Step, newMaster string) (evidence.Scenario, faults.Agreement) {
	dir := "S03/" + variant
	if f := writeRoleSweeps(dir+"/roles.jsonl", rounds); f != "" {
		result.Evidence = append(result.Evidence, f)
	}
	agreement, files, measured := checkConditions(dir, rounds, events, timeline,
		slices.Concat(faults.NeverRules(), faults.S03Rules(newMaster)))
	result.Evidence = append(result.Evidence, files...)
	if result.Measurements == nil {
		result.Measurements = map[string]any{}
	}
	result.Measurements["conditionAgreement"] = measured
	return withAgreement(result, agreement), agreement
}

// s03FailedOutcomeFiles keeps *diagnostic* evidence for a failed or blocked
// fault. A successful read here does not change the original scenario result,
// and a read error must not be misrepresented as a zero-loss data check.
func s03FailedOutcomeFiles(variant, history string, historyErr error, report workload.Report, dataErr error,
	write func(string, []byte) string) []string {
	dir := "S03/" + variant
	var files []string
	put := func(name string, content []byte) {
		if file := write(dir+"/"+name, content); file != "" {
			files = append(files, file)
		}
	}
	if historyErr != nil {
		put("client-history-error.txt", []byte(historyErr.Error()+"\n"))
	} else {
		put("client-history.jsonl", []byte(history))
	}
	if dataErr != nil {
		put("data-check-error.txt", []byte(dataErr.Error()+"\n"))
	} else if report.Members != nil {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			put("data-check-error.txt", []byte(err.Error()+"\n"))
		} else {
			put("data-check.json", append(data, '\n'))
		}
	} else {
		put("data-check-error.txt", []byte("not run: no member data report was produced\n"))
	}
	return files
}

// s03DataCheckBlocked keeps the failure-evidence reader away from a fault
// whose callback is still running or whose cleanup failed. The client history
// can be kept, but new SQL/Pod reads cannot safely be started in parallel.
func s03DataCheckBlocked(outcome faults.Outcome) string {
	if len(outcome.StillRunning) != 0 {
		return "not run: fault step still running (" + strings.Join(outcome.StillRunning, ", ") + ")"
	}
	if !outcome.FaultIssuedAt.IsZero() && !outcome.CleanupSucceeded {
		return "not run: fault cleanup did not succeed"
	}
	return ""
}

// collectFailedClient issues only *client Pod* commands: first stop further
// workload writes, then retain complete client events. Unlike the normal
// collector it uses the caller's bounded context. In particular, no
// unbounded kubectl operation is started when the fault has not converged.
func collectFailedClient(ctx context.Context, id string,
	client func(context.Context, string) (string, error)) (string, error) {
	if _, err := client(ctx, fmt.Sprintf("kill $(cat /tmp/%s.pid) 2>/dev/null; true", id)); err != nil {
		return "", fmt.Errorf("stop workload client: %w", err)
	}
	text, err := client(ctx, fmt.Sprintf("sleep 1; cat /tmp/%s.jsonl", id))
	if err != nil {
		return "", fmt.Errorf("read workload client history: %w", err)
	}
	if cut := strings.LastIndex(text, "\n"); cut >= 0 {
		return text[:cut+1], nil
	}
	return "", nil
}
