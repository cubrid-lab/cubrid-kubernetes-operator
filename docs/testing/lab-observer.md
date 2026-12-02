# Lab observer

`bin/observe` records, from outside the cluster, what an installed Operator
reports about one `CubridCluster` while something happens to it. It reads the
status, the manager's Pods, Events and the Prometheus series the manager
exports, every `-interval` for `-duration`, and judges each reading by
[observability](../observability.md). It only reads: it changes nothing in
the cluster, and it does not cause a fault itself. It is the observer of
#546; the scenarios that use it, such as S06 `restart` on the lab, are
separate steps.

```sh
go build -o bin/observe ./test/observer/cmd/observe
make test-lab LAB_CONTEXT=<context> LAB_TARGET=<lab> LAB_COMMAND='bin/observe \
  -kubeconfig "$KUBECONFIG" -context "$LAB_CONTEXT" \
  -cluster-uid "$LAB_CLUSTER_UID" \
  -namespace <namespace> -cluster <cluster> \
  -operator-namespace <operator namespace> -operator-deployment <manager Deployment> \
  -prometheus-namespace <namespace> -prometheus-service <Prometheus Service> \
  -commit <full commit of the installed Operator> -level vm-lab \
  -duration 5m -evidence-dir <empty directory outside the lab>'
```

Run it under `make test-lab` ([lab runs](lab-runs.md)) whenever a fault is
caused while it observes, so that the campaign Lease covers both. The
kubeconfig context is snapshotted as in the
[installed smoke](installed-smoke.md).

`-cluster-uid` is the `kube-system` namespace UID that the lab's private
inventory records, as for the installed smoke. Never read it from the cluster
you are about to observe: that check would always match. A cluster whose UID
differs is refused before anything else is read.

The account needs:
- read access to the `CubridCluster`, Pods and Events in the cluster's
  namespace, and to the manager's Deployment, Pods and Events in the
  Operator's namespace;
- `get` on the Prometheus Service, and `create` on `pods/portforward` in its
  namespace.

## Metrics come from Prometheus

The observer does not scrape the manager itself. The manager's `/metrics`
needs an authorized token, and the observer would have to be given a
cluster-wide role to get one. A Prometheus that already scrapes the manager
records three things the observer needs:
- `up`, which is 0 when a scrape failed;
- the absence of a series that was not exported or not scraped;
- the time of each sample.

The observer reaches that Prometheus through `kubectl port-forward` to
`-prometheus-service`. The lab's API server cannot reach the Pod network, so
its service proxy does not work there. A port-forward can end, for example
when the Prometheus Pod is replaced:
- The next query starts it again and goes on.
- A query that was in flight when it ended fails, and its tick records the
  metrics as unavailable.
- Each start and end, with what kubectl printed, goes into the `notes` of the
  next tick's metrics.

Each tick reads, for the window `-window` (default 90 s) before it, the raw
samples of:
- every `cubrid_cluster_*` and `cubrid_instance_*` series of the cluster. The
  cluster's namespace is matched after the query. It is the series'
  `exported_namespace` label when the ServiceMonitor does not set
  `honorLabels`, since Prometheus then puts the target's namespace in
  `namespace`; otherwise it is `namespace`;
- `up` of the job `-metrics-job` (default `<operator-deployment>-metrics-service`).

A range query returns stored samples without Prometheus' staleness handling,
so the observer judges the age of the last sample itself.

## What each tick records

`samples.jsonl` holds one JSON line per tick, written as soon as the tick is
taken, so it survives a run that is stopped. Each line has:

| Field | Content |
|---|---|
| `at` | When the tick began, on this host's clock |
| `status` | When the read was answered (`readAt`), `lastObservedTime`, `currentPrimary`, the Conditions with their `lastTransitionTime`, and the members; or the error of the read |
| `operator` | The manager's Pods: uid, node, readiness, whether it is being deleted, its container's start and restart count |
| `events` | Events new or changed since the last tick: those about the cluster, its Pods, every manager Pod seen during the run and the manager's ReplicaSets and Deployment, and every Event in the Operator's namespace when that is not the cluster's |
| `metrics` | The raw samples of each series, with the time Prometheus scraped them, and the port-forward's `notes`; or the error of the query |
| `verdict` | `healthy`, or `not-healthy` with every reason |

A tick is `healthy` only when all of these hold:
- The status was read, and its `lastObservedTime` is at most 60 seconds older
  than when the read was answered (the reader rule of
  [observability](../observability.md#freshness)), and not more than 5
  seconds ahead of it. Its
  `Ready`, `HAReady`, `PrimaryResolved`, `RoutingReady` and
  `ReplicationHealthy` are `True`.
- Prometheus answered, and the manager's last scrape in the window succeeded
  (`up` is 1) at most 75 seconds ago: two of the lab's 30-second scrape
  intervals plus a margin.
- That scrape carried each gauge that mirrors those five Conditions, and each
  is 1. Prometheus gives every sample of a scrape the scrape's time, so a
  gauge belongs to the scrape when it comes from the same target (its `pod`
  and `instance` labels) at the same time.

An earlier scrape does not count, and neither does another manager Pod. On
the lab, a replacement manager was scraped with `up` 1 about 15 seconds
after the old Pod was deleted, but exported no `cubrid_*` gauge until its
first status write. The old Pod's last gauges were still within 75 seconds
then. Taking them would have read a deleted manager's values as current.

Each reading that fails one of these is a reason: a failed read, a stale
status, a gauge missing from the last scrape, an old scrape, a 0, a failed
scrape. None of them is read as a healthy value or as 0.

Two setups are never `healthy` here:
- A standalone cluster: it has no `lastObservedTime`.
- A manager with more than one replica, when the replica scraped last is not
  the leader: it exports no `cubrid_*` gauge.

## Contradictions

The manager sets its gauges from the status it has just written, so a gauge
scraped while a Condition held one value must mirror that value:
- 1 for `True`;
- 0 for `False`, and for `Unknown` except on `ReplicationHealthy`;
- no sample at all while `ReplicationHealthy` is `Unknown` or the Condition is
  missing.

A scrape Prometheus stamped at T is judged only when all of these hold:
- A status read was answered by T minus the tolerance (`5s`, for the clocks of
  this host, Prometheus and the manager).
- Another read began at T plus the tolerance plus the scrape timeout
  (`-scrape-timeout`, default `10s`, Prometheus' default; the lab's
  Prometheus and its ServiceMonitor for the manager set none, checked on
  2026-10-23) or later. The manager gathers a scrape's gauges after
  Prometheus stamps it, up to the scrape timeout later, so a status written in
  that time may already be in the gauge.
- Both reads carry the Condition with the same status and the same
  `lastTransitionTime`.
- That time is older than T by the tolerance.

Otherwise the gauge may mirror a write the observer did not see.

Every target's scrapes are judged, also those of a manager Pod that is being
replaced. A former leader that still served its gauges after the new leader
changed a Condition would be reported. The lab runs did not show one;
controller-runtime ends a manager that loses its leader lease. Also, the
observation time `cubrid_cluster_last_observation_timestamp_seconds` carries
must not be newer than the `lastObservedTime` the status holds after the
scrape, since that time only moves forward.

## Result

`observer.json` holds:
- the rules;
- the number of ticks per verdict;
- every contradiction;
- the run: the selected commit, the manager image, the selectors and the
  times.

Its `verdict` is one of:

| Verdict | When |
|---|---|
| `failed` | A metric contradicted the status |
| `incomplete` | No tick was `healthy`, so nothing showed that the cluster is observable, or the run stopped before its duration (a signal, or an error writing the evidence) |
| `passed` | Otherwise |

The command exits 0 only for `passed`. A `passed` run says the readings never
contradicted each other and the cluster was observed healthy at least once.
It says nothing about how long the cluster was not healthy, or why: those are
the scenario's to judge from the ticks.

Not covered:
- The deletion of a cluster or member, whose series must then disappear.
- A fault on the node that runs Prometheus, during which the metrics are
  unavailable.
- Network partitions (S07), and replication lag followed by repeated failures
  (S08).

## Monitoring rule for v0.1

The maintainer approved this rule on 2026-12-02 UTC (#126, item 14 of the
decision record, for #546 and #92). It governs how a fault run's monitoring
signals are judged for v0.1. It changes no Condition, metric, observer rule
or verdict.

**Each Condition is judged by its documented meaning.** The meaning is the
one in [observability](../observability.md#conditions), not a rule that
every Condition must leave `True` while something is wrong. Two Conditions
can therefore stay `True` during an outage and still be correct:
- `Ready` stays with the members for up to 60 seconds while the primary is
  not resolved (`PrimaryUnresolved`, #716). A write quarantine ends it at
  once.
- `ReplicationHealthy` judges only the slaves whose applier was read. It
  does not depend on the primary.

A Condition whose value departs from its documented meaning is a finding of
the run, with the time and the reading that show it.

**The aggregate must never be healthy in an unsafe state.** No tick may be
`healthy` while either of these holds:
- the primary is unresolved, or more than one master is observed;
- replication is stalled.

The tick rule above gives this: a `healthy` tick needs all five Conditions
`True` with fresh gauges. `PrimaryResolved` is `True` only with exactly one
master, and `ReplicationHealthy` is `False` while an applier is stalled.
`TestJudgeIsNotHealthyWhileReadyAndReplicationStayTrue` and
`TestJudgeHealthyOnlyWithFreshStatusAndMeasuredMetrics` in
`test/observer/observer_test.go` pin it. A `healthy` tick inside an interval
in which the fault timeline or the role readings show no primary, two
masters or a stalled applier fails the review below, whatever
`observer.json` says.

**Manual review on three candidate runs.** For v0.1 the observer runs beside
three runs of the release candidate, from a host outside the faulted VM:
- the master's VM power-off ([S04 power-off](installed-ha.md#s04-power-off));
- the Operator restart ([S06 restart](installed-ha.md#s06-restart));
- one network partition run ([S07](installed-ha.md#s07-network-partition)).

For each of the three runs, a written review compares the observer's
`samples.jsonl` with the run's SQL history (`LAB01/history.jsonl`) and its
fault timeline (`timeline.jsonl` and the role readings of the lane). The
review states:
1. The run, the candidate commit, the observer's `observer.json` verdict and
   its number of contradictions. It also states the clock the two records
   use: the same host, or the offset between the hosts.
2. Each interval in which the timeline shows the primary unresolved, two
   masters or a stalled applier, and that no tick in it was `healthy`.
3. Each transition of the five Conditions, with its time, read against its
   documented meaning, and every departure from that meaning.
4. When writes through `-rw` were acknowledged again, and when the first
   `healthy` tick after the fault came. A recovery is visible only if
   healthy ticks return after the writes resume.

The review is posted on #546 and links the raw evidence. A run without the
observer, without its timeline or SQL history, or whose ticks cannot be
placed on the timeline, leaves that run's review blocked, not passed.

**The historical result stays failed.** The external-observer run of
2026-11-22 UTC on #546 checked one blanket assertion: no healthy `Ready`,
`HAReady`, `PrimaryResolved`, `RoutingReady` or `ReplicationHealthy` while
the primary is down or unresolved. That assertion failed as worded, because
`Ready` stayed `True` for 16 s and `ReplicationHealthy` throughout. It stays
recorded as failed. This rule does not judge that run again.

**This rule accepts more than a reading of each Condition on its own.**
Under such a reading, each of the five Conditions would have to leave `True`
during the fault. Under this rule, `Ready` or `ReplicationHealthy` may stay
`True` there as their documented meaning allows. Only the aggregate tick and
the documented meanings are judged.
