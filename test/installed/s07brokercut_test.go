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

package installed

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults/netfault"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The tests in this file cover -partition-broker-cut, a diagnostic of the
// network partition lane's control case: while a slave ranked below the
// master is cut off, each read-write Broker Pod is also cut off the original
// master, both ways, and still reaches the isolated member and the other
// slave. It asks whether the Brokers then acknowledge writes through the
// isolated member. Its result is never a qualifying one.

// Names and addresses the tests in this file share.
const (
	s07TestOperator      = "operator"
	s07TestManagerIP     = "10.42.0.8"
	s07TestMasterIP      = "10.42.1.10"
	s07TestBrokerA       = "ha-broker-rw-a"
	s07TestBrokerB       = "ha-broker-rw-b"
	s07TestIsolatedWrite = "s07n1-000001"
	s07TestMasterWrite   = "s07n3-000001"
	membersRemoved       = "members remove"
	membersInjected      = "members inject"
)

// brokerCutConfig is the slave-isolated cut with -partition-broker-cut.
func brokerCutConfig(t *testing.T) HAConfig {
	t.Helper()
	cfg := testHAConfig(t)
	cfg.NamespaceMode, cfg.Level, cfg.StablePeriod = FreshNamespace, evidence.LevelVMLab, time.Second
	cfg.Fault, cfg.PartitionHold, cfg.Timeout = FaultPartitionSlaveIsolated, 2*time.Minute, 60*time.Minute
	cfg.PartitionBrokerCut = true
	return cfg
}

// The flag is accepted only with the slave-isolated cut both ways, whatever
// else is asked for, and its own steps count in the -timeout check.
func TestValidateS07PartitionBrokerCut(t *testing.T) {
	cfg := brokerCutConfig(t)
	if err := cfg.validate(); err != nil {
		t.Fatalf("the flag with the slave-isolated cut is refused: %v", err)
	}
	off := cfg
	off.PartitionBrokerCut = false
	want := s07BrokerPrepareBound + s07SnapshotBound + s07BrokerConfirmBound + s07BrokerCleanupBound
	if got := cfg.s07StepBounds() - off.s07StepBounds(); got != want {
		t.Errorf("-partition-broker-cut adds %s to the steps' bounds, want %s", got, want)
	}
	for name, change := range map[string]func(*HAConfig){
		"the master-isolated cut":      func(c *HAConfig) { c.Fault = FaultPartitionMasterIsolated },
		"the higher-rank-isolated cut": func(c *HAConfig) { c.Fault = FaultPartitionHigherRankIsolated },
		"without a partition fault":    func(c *HAConfig) { c.Fault = "" },
		"an inbound cut":               func(c *HAConfig) { c.PartitionDirection = s07DirectionInbound },
		"an outbound cut":              func(c *HAConfig) { c.PartitionDirection = s07DirectionOutbound },
	} {
		c := brokerCutConfig(t)
		change(&c)
		if err := c.validate(); err == nil || !strings.Contains(err.Error(), "-partition-broker-cut") {
			t.Errorf("%s: %v", name, err)
		}
	}
	documented := brokerCutConfig(t)
	documented.Timeout = 45 * time.Minute
	if err := documented.validate(); err != nil {
		t.Errorf("the documented command is refused: %v", err)
	}
	if got := documented.s07StepBounds(); got != 26*time.Minute+20*time.Second {
		t.Errorf("the documented command's own bounds are %s, the guide says 26m20s", got)
	}
	short := brokerCutConfig(t)
	short.Timeout = short.s07StepBounds()
	if err := short.validate(); err == nil || !strings.Contains(err.Error(), "-timeout") {
		t.Errorf("a timeout that only covers the steps' bounds: %v", err)
	}
}

// brokerPod is a running Broker Pod of the run namespace with the labels the
// Operator gives it.
func rwBrokerPod(namespace, name, instance, mode, ip string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID("uid-" + name),
		Labels: map[string]string{instanceLabel: instance, componentLabel: brokerComponent,
			s07AccessModeLabel: mode}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip}}
}

// memberEndpoint is a member as the member cut names it.
func memberEndpoint(ns, name, ip string) netfault.Endpoint {
	return netfault.Endpoint{Name: name, Namespace: ns, Pod: name, UID: name, IP: ip, Port: s07MemberPort}
}

// brokerCutRun is a run whose member cut cuts m2 off the master m0, the
// other slave m1 and the manager Pod, with two read-write Broker Pods of the
// run cluster, one read-only Broker Pod, and a read-write Broker Pod of
// another release in the run namespace.
func brokerCutRun(t *testing.T, extra ...client.Object) (*haRun, *s07Record, *netfault.Partition, *[]string) {
	t.Helper()
	cfg := brokerCutConfig(t)
	cfg.EvidenceDir = t.TempDir()
	ns := cfg.Namespace
	objects := append([]client.Object{
		rwBrokerPod(ns, s07TestBrokerB, haClusterName, s07ReadWrite, "10.42.5.21"),
		rwBrokerPod(ns, s07TestBrokerA, haClusterName, s07ReadWrite, "10.42.4.20"),
		rwBrokerPod(ns, "ha-broker-ro-a", haClusterName, "ro", "10.42.4.30"),
		rwBrokerPod(ns, "other-broker-rw-a", testOtherRelease, s07ReadWrite, "10.42.4.40"),
	}, extra...)
	var ran []string
	var mu sync.Mutex
	h := &haRun{Runner: &Runner{Client: testClient(t, cfg.Config, interceptor.Funcs{}, objects...),
		Command: func(_ context.Context, args ...string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			ran = append(ran, strings.Join(args, " "))
			return "", nil
		}}, cfg: cfg, redactor: evidence.NewRedactor(), members: testS07Members,
		guard: func(context.Context) error { return nil }}
	members := &netfault.Partition{Env: netfault.Env{Poll: time.Millisecond},
		Target: memberEndpoint(ns, m2, "10.42.3.12"),
		Cuts: []netfault.Cut{{Peer: memberEndpoint(ns, m0, s07TestMasterIP), Direction: netfault.Both},
			{Peer: memberEndpoint(ns, m1, "10.42.2.11"), Direction: netfault.Both},
			{Peer: netfault.Endpoint{Name: s07TestOperator, Namespace: "operator-system", Pod: testManagerPodName,
				UID: testManagerPodName, IP: s07TestManagerIP, Port: s07OperatorPort, NoEnter: true},
				Direction: netfault.Both}}}
	rec := &s07Record{Variant: s07SlaveIsolated, Control: true, Master: m0, Target: imageIdentity{Pod: m2},
		BrokerCut: &s07BrokerCut{}}
	return h, rec, members, &ran
}

// Each read-write Broker Pod of the run cluster, and no other Pod, is cut
// off the original master both ways, and kept reaching the isolated member
// and the other slave. Only the Broker Pods are entered: the members are
// named as addresses, so no member gets a rule of the Brokers' cut.
func TestPrepareS07BrokerCutCutsOnlyTheRunsReadWriteBrokersOffTheMaster(t *testing.T) {
	h, rec, members, _ := brokerCutRun(t)
	if err := h.prepareS07BrokerCut(context.Background(), rec, members); err != nil {
		t.Fatal(err)
	}
	b := rec.BrokerCut
	if b.Master != m0 || b.MasterIP != s07TestMasterIP || b.IsolatedMember != m2 {
		t.Errorf("master %s at %s, isolated %s; want %s, %s", b.Master, b.MasterIP, b.IsolatedMember, m0, m2)
	}
	pods := make([]string, 0, len(b.Brokers))
	for _, broker := range b.Brokers {
		pods = append(pods, broker.Pod)
	}
	if want := []string{s07TestBrokerA, s07TestBrokerB}; !slices.Equal(pods, want) || len(b.partitions) != 2 {
		t.Fatalf("cut Brokers %v (%d partitions), want %v", pods, len(b.partitions), want)
	}
	for i, bp := range b.partitions {
		p := bp.(*netfault.Partition)
		if p.Target.Pod != pods[i] || !p.Target.Entered() || p.Target.Namespace != h.cfg.Namespace ||
			p.Target.Port != s07BrokerPort || p.Provoke == nil {
			t.Errorf("partition %d targets %+v", i, p.Target)
		}
		if len(p.Cuts) != 1 || p.Cuts[0].Peer.Name != m0 || p.Cuts[0].Peer.Entered() ||
			p.Cuts[0].Direction != netfault.Both {
			t.Errorf("%s is cut %+v, want %s both ways, not entered", pods[i], p.Cuts, m0)
		}
		var kept []string
		for _, k := range p.Keep {
			if k.To.Entered() {
				t.Errorf("%s keeps reaching %s, which is entered", pods[i], k.To.Name)
			}
			kept = append(kept, k.String())
		}
		if want := []string{pods[i] + " -> " + m2, pods[i] + " -> " + m1}; !slices.Equal(kept, want) {
			t.Errorf("%s keeps %v, want %v", pods[i], kept, want)
		}
	}
	if len(rec.ForeignTargets) != 0 {
		t.Errorf("foreign targets %v", rec.ForeignTargets)
	}
}

// A read-write Broker Pod that is not running with an IP, or none at all,
// blocks the run before anything is cut.
func TestPrepareS07BrokerCutRefusesBrokersItCannotCut(t *testing.T) {
	cfg := brokerCutConfig(t)
	pending := rwBrokerPod(cfg.Namespace, "ha-broker-rw-c", haClusterName, s07ReadWrite, "")
	h, rec, members, _ := brokerCutRun(t, pending)
	if err := h.prepareS07BrokerCut(context.Background(), rec, members); err == nil ||
		!strings.Contains(err.Error(), "ha-broker-rw-c is not running") {
		t.Errorf("a Broker Pod without an IP: %v", err)
	}
	h, rec, members, _ = brokerCutRun(t)
	if err := h.Client.DeleteAllOf(context.Background(), &corev1.Pod{}, client.InNamespace(h.cfg.Namespace)); err != nil {
		t.Fatal(err)
	}
	if err := h.prepareS07BrokerCut(context.Background(), rec, members); err == nil ||
		!strings.Contains(err.Error(), "no read-write Broker Pod") {
		t.Errorf("no Broker Pod: %v", err)
	}
	h, rec, members, _ = brokerCutRun(t)
	members.Cuts = members.Cuts[1:]
	if err := h.prepareS07BrokerCut(context.Background(), rec, members); err == nil ||
		!strings.Contains(err.Error(), "original master") {
		t.Errorf("a member cut that does not name the master: %v", err)
	}
}

// Only the run's own Pods may be touched: an endpoint outside the run
// namespace, an entered Pod that is not one of the read-write Brokers the
// run listed, and a named Pod that is not a member are all refused.
func TestS07BrokerForeign(t *testing.T) {
	h, _, _, _ := brokerCutRun(t)
	ns := h.cfg.Namespace
	brokers := []s07CutBroker{{Pod: s07TestBrokerA}}
	own := netfault.Endpoint{Name: s07TestBrokerA, Namespace: ns, Pod: s07TestBrokerA, UID: "u", IP: "10.42.4.20"}
	master := memberEndpoint(ns, m0, s07TestMasterIP)
	master.NoEnter = true
	ok := &netfault.Partition{Target: own, Cuts: []netfault.Cut{{Peer: master, Direction: netfault.Both}}}
	if got := h.s07BrokerForeign([]*netfault.Partition{ok}, brokers); len(got) != 0 {
		t.Errorf("the run's own Broker and master are foreign: %v", got)
	}
	elsewhere := own
	elsewhere.Namespace = "production"
	other := own
	other.Name, other.Pod = "ha-broker-ro-a", "ha-broker-ro-a"
	stranger := master
	stranger.Name, stranger.Pod = "app-0", "app-0"
	for name, p := range map[string]*netfault.Partition{
		"production/ha-broker-rw-a": {Target: elsewhere, Cuts: ok.Cuts},
		ns + "/ha-broker-ro-a":      {Target: other, Cuts: ok.Cuts},
		ns + "/app-0":               {Target: own, Cuts: []netfault.Cut{{Peer: stranger, Direction: netfault.Both}}},
	} {
		if got := h.s07BrokerForeign([]*netfault.Partition{p}, brokers); !slices.Contains(got, name) {
			t.Errorf("%s is not refused: %v", name, got)
		}
	}
}

// The original master, and no other sender, is made to send to a Broker
// before each probe of its traffic, through its own CUBRID container, to the
// Broker's echo port that the Broker NetworkPolicy admits from members.
func TestS07ProvokeFromTheOriginalMasterOnly(t *testing.T) {
	h, _, _, ran := brokerCutRun(t)
	master := memberEndpoint(h.cfg.Namespace, m0, s07TestMasterIP)
	broker := netfault.Endpoint{Name: s07TestBrokerA, IP: "10.42.4.20"}
	provoke := h.s07ProvokeFrom(master)
	if err := provoke(context.Background(), netfault.Path{From: master, To: broker}); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("-n %s exec %s -c %s -- bash -c timeout 2 bash -c '</dev/tcp/10.42.4.20/7'", h.cfg.Namespace,
		m0, databaseContainer)
	if len(*ran) != 1 || !strings.HasPrefix((*ran)[0], want) {
		t.Errorf("ran %q, want %q", *ran, want)
	}
	other := memberEndpoint(h.cfg.Namespace, m1, "10.42.2.11")
	if err := provoke(context.Background(), netfault.Path{From: other, To: broker}); err == nil || len(*ran) != 1 {
		t.Errorf("another sender was made to send: %v, ran %q", err, *ran)
	}
}

// fakeBrokerPartition plays one Broker's partition and logs each step it
// was asked for.
type fakeBrokerPartition struct {
	name                      string
	log                       *[]string
	mu                        *sync.Mutex
	prepareErr, removeErr     error
	injectErr, removeDropsErr error
	held                      bool
}

func (f *fakeBrokerPartition) note(step string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	*f.log = append(*f.log, f.name+" "+step)
}
func (f *fakeBrokerPartition) Prepare(context.Context) error { f.note("prepare"); return f.prepareErr }
func (f *fakeBrokerPartition) Inject(context.Context) error  { f.note("inject"); return f.injectErr }
func (f *fakeBrokerPartition) Confirm(context.Context) (bool, error) {
	f.note("confirm")
	return f.held, nil
}
func (f *fakeBrokerPartition) RemoveDrops(context.Context) error {
	f.note("removedrops")
	return f.removeDropsErr
}
func (f *fakeBrokerPartition) Remove(context.Context) error { f.note("remove"); return f.removeErr }
func (f *fakeBrokerPartition) RemoveOnEnd(ctx context.Context, _ time.Duration, done func(error)) func() {
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		// As netfault's watch: a context that ended as the watch was stopped
		// still gets the removal.
		select {
		case <-stop:
			if ctx.Err() == nil {
				return
			}
		case <-ctx.Done():
		}
		f.note("removedrops on end")
		done(f.removeDropsErr)
	}()
	var once sync.Once
	return func() { once.Do(func() { close(stop) }); <-finished }
}
func (f *fakeBrokerPartition) Record() netfault.Record { return netfault.Record{Target: f.name} }

// loggedDrops is the member cut, logging its removal into the same log.
type loggedDrops struct {
	fakeS07Drops
	log *[]string
	mu  *sync.Mutex
}

func (d *loggedDrops) Inject(ctx context.Context) error {
	d.mu.Lock()
	*d.log = append(*d.log, membersInjected)
	d.mu.Unlock()
	return d.fakeS07Drops.Inject(ctx)
}

func (d *loggedDrops) Remove(ctx context.Context) error {
	d.mu.Lock()
	*d.log = append(*d.log, membersRemoved)
	d.mu.Unlock()
	return d.fakeS07Drops.Remove(ctx)
}

// fakeBrokerCut is a Brokers' cut of two Broker Pods, a and b, over fakes.
func fakeBrokerCut(a, b *fakeBrokerPartition) (*s07BrokerCut, *loggedDrops) {
	log, mu := a.log, a.mu
	cut := &s07BrokerCut{Master: m0, IsolatedMember: m2,
		Brokers: []s07CutBroker{{Pod: s07TestBrokerA, UID: "uid-ha-broker-rw-a"},
			{Pod: s07TestBrokerB, UID: "uid-ha-broker-rw-b"}},
		partitions: []s07BrokerPartition{a, b}}
	return cut, &loggedDrops{log: log, mu: mu}
}

func newFakes() (*fakeBrokerPartition, *fakeBrokerPartition) {
	log, mu := &[]string{}, &sync.Mutex{}
	return &fakeBrokerPartition{name: "a", log: log, mu: mu, held: true},
		&fakeBrokerPartition{name: "b", log: log, mu: mu, held: true}
}

// When a Broker's preparation fails, faults.Run removes nothing, so the run
// removes every cut it prepared itself: the Brokers' prepared before it and
// the member cut's, also when the run's context has ended. Nothing prepared
// after it is touched, and the error names what failed.
func TestS07BrokerCutPrepareFailureRemovesWhatWasPrepared(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		a, b := newFakes()
		b.prepareErr = errors.New("the netfault container did not start")
		cut, members := fakeBrokerCut(a, b)
		rec := &s07Record{BrokerCut: cut}
		ctx, cancel := context.WithCancel(context.Background())
		if cancelled {
			cancel()
		}
		err := cut.prepare(ctx, rec, members)
		cancel()
		if err == nil || !strings.Contains(err.Error(), s07TestBrokerB) ||
			!strings.Contains(err.Error(), "did not start") {
			t.Errorf("cancelled %v: %v", cancelled, err)
		}
		if want := []string{"a prepare", "b prepare", "a remove", membersRemoved}; !slices.Equal(*a.log, want) {
			t.Errorf("cancelled %v: steps %v, want %v", cancelled, *a.log, want)
		}
	}
	a, b := newFakes()
	a.prepareErr = errors.New("rules of an earlier fault are installed")
	a.removeErr = errors.New("must not be removed: it removed its own rules")
	cut, members := fakeBrokerCut(a, b)
	members.rec.RuleTimes = nil
	rec := &s07Record{BrokerCut: cut}
	if err := cut.prepare(context.Background(), rec, members); err == nil || cut.PrepareCleanupError != "" {
		t.Errorf("first Broker refused: %v, cleanup %q", err, cut.PrepareCleanupError)
	}
	if want := []string{"a prepare", membersRemoved}; !slices.Equal(*a.log, want) {
		t.Errorf("steps %v, want %v", *a.log, want)
	}
	a, b = newFakes()
	b.prepareErr = errors.New("refused")
	a.removeErr = errors.New("drop rules left")
	cut, members = fakeBrokerCut(a, b)
	rec = &s07Record{BrokerCut: cut}
	if err := cut.prepare(context.Background(), rec, members); err == nil ||
		!strings.Contains(cut.PrepareCleanupError, "drop rules left") || !strings.Contains(err.Error(), "drop rules left") {
		t.Errorf("a cleanup that left rules: %v, recorded %q", err, cut.PrepareCleanupError)
	}
}

// The Brokers are cut only after the member cut was installed, never when
// it failed, and confirmed after it. On removal, every Broker's drop rules
// go first, then the member cut, then each Broker's full removal. A Broker
// Pod that is gone by then is skipped and recorded; one whose removal left
// rules fails the cleanup.
func TestS07CutInjectsAndRemovesTheBrokersCut(t *testing.T) {
	a, b := newFakes()
	cut, members := fakeBrokerCut(a, b)
	h, rec, _, _ := brokerCutRun(t)
	rec.BrokerCut = cut
	c := &s07Cut{Partition: &netfault.Partition{}, h: h, rec: rec, drops: members, brokers: cut}
	if err := c.Inject(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := []string{membersInjected, "a inject", "b inject"}; !slices.Equal(*a.log, want) {
		t.Errorf("injection steps %v, want %v", *a.log, want)
	}
	if held, err := cut.confirm(context.Background()); !held || err != nil {
		t.Errorf("confirmed %v, %v", held, err)
	}
	b.held = false
	if held, _ := cut.confirm(context.Background()); held {
		t.Error("confirmed while one Broker's cut was not seen held")
	}
	*a.log = nil
	if err := c.Remove(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"a removedrops", "b removedrops", membersRemoved, "a remove", "b remove"}
	got := slices.Clone(*a.log)
	slices.Sort(got[:2])
	if !slices.Equal(got, want) || len(cut.GoneAtRemoval) != 0 || cut.RemoveError != "" {
		t.Errorf("removal steps %v, want %v; gone %v, error %q", got, want, cut.GoneAtRemoval, cut.RemoveError)
	}

	a, b = newFakes()
	cut, members = fakeBrokerCut(a, b)
	members.failAt = m1
	members.installs = []netfault.RuleTime{{Endpoint: m1}}
	rec.BrokerCut = cut
	c = &s07Cut{Partition: &netfault.Partition{}, h: h, rec: rec, drops: members, brokers: cut}
	if err := c.Inject(context.Background()); err == nil || slices.Contains(*a.log, "a inject") {
		t.Errorf("the Brokers were cut after the member cut failed: %v, steps %v", err, *a.log)
	}

	a, b = newFakes()
	b.removeErr = errors.New("ha-broker-rw-b: drop rules left after the removal")
	cut, members = fakeBrokerCut(a, b)
	rec.BrokerCut = cut
	c = &s07Cut{Partition: &netfault.Partition{}, h: h, rec: rec, drops: members, brokers: cut}
	if err := c.Remove(context.Background()); err == nil || !strings.Contains(err.Error(), "drop rules left") ||
		!strings.Contains(cut.RemoveError, "drop rules left") {
		t.Errorf("a Broker's rules left: %v, recorded %q", err, cut.RemoveError)
	}
}

// A Broker Pod that is gone, or was replaced, when the cut is removed has no
// rules left to remove; the run says so instead of failing the cleanup.
func TestS07BrokerCutRemovalSkipsAGoneBrokerPod(t *testing.T) {
	h, rec, _, _ := brokerCutRun(t)
	a, b := newFakes()
	cut, _ := fakeBrokerCut(a, b)
	cut.Brokers[0].Pod = "ha-broker-rw-gone"
	cut.Brokers[1].UID = "uid-of-the-earlier-pod"
	rec.BrokerCut = cut
	if err := cut.remove(context.Background(), h, rec); err != nil {
		t.Fatal(err)
	}
	if len(*a.log) != 0 || len(cut.GoneAtRemoval) != 2 || !strings.Contains(cut.GoneAtRemoval[0], "is gone") ||
		!strings.Contains(cut.GoneAtRemoval[1], "was replaced") {
		t.Errorf("steps %v, gone %v", *a.log, cut.GoneAtRemoval)
	}
}

// When the run's context ends, as on a signal, every Broker's drop rules are
// taken away at once, as the member cut's are, and the record says so.
func TestS07BrokerCutRemovedOnEnd(t *testing.T) {
	a, b := newFakes()
	cut, _ := fakeBrokerCut(a, b)
	rec := &s07Record{BrokerCut: cut}
	ctx, cancel := context.WithCancel(context.Background())
	stop := cut.removeOnEnd(ctx, rec)
	cancel()
	stop()
	got := slices.Clone(*a.log)
	slices.Sort(got)
	if want := []string{"a removedrops on end", "b removedrops on end"}; !slices.Equal(got, want) || !cut.RemovedOnEnd {
		t.Errorf("steps %v, removed on end %v", got, cut.RemovedOnEnd)
	}
	a, b = newFakes()
	b.removeDropsErr = errors.New("ha-broker-rw-b: exec failed")
	cut, _ = fakeBrokerCut(a, b)
	rec = &s07Record{BrokerCut: cut}
	ctx, cancel = context.WithCancel(context.Background())
	stop = cut.removeOnEnd(ctx, rec)
	cancel()
	stop()
	if cut.RemovedOnEnd || len(cut.RemoveOnEndErrors) != 1 {
		t.Errorf("a failed removal on end: removed %v, errors %v", cut.RemovedOnEnd, cut.RemoveOnEndErrors)
	}
	if stop := (*s07BrokerCut)(nil).removeOnEnd(context.Background(), rec); stop == nil {
		t.Error("no watch to stop without the flag")
	}
}

// Broker status is read in each cut Broker Pod's Broker container at most
// every s07BrokerStatusEvery, kept whole, with the members its lines name.
func TestSampleS07BrokerStatus(t *testing.T) {
	h, rec, _, ran := brokerCutRun(t)
	out := " ID   PID  QPS  LQS PSIZE STATUS  DB  HOST\n" +
		"  1  101    3    0  5000 IDLE    appdb ha-2.ha-instances.ns.svc\n" +
		"  2  102    1    0  5000 IDLE    appdb ha-0.ha-instances.ns.svc\n"
	h.Command = func(_ context.Context, args ...string) (string, error) {
		*ran = append(*ran, strings.Join(args, " "))
		return out, nil
	}
	rec.BrokerCut.Brokers = []s07CutBroker{{Pod: s07TestBrokerA}, {Pod: s07TestBrokerB}}
	now := time.Now().UTC()
	h.sampleS07BrokerStatus(context.Background(), rec, now)
	h.sampleS07BrokerStatus(context.Background(), rec, now.Add(s07BrokerStatusEvery/2))
	if len(*ran) != 2 || rec.BrokerCut.StatusReads != 2 {
		t.Fatalf("ran %q, %d reads: want one read per Broker", *ran, rec.BrokerCut.StatusReads)
	}
	want := fmt.Sprintf("-n %s exec ha-broker-rw-a -c %s -- bash -c %s", h.cfg.Namespace, brokerComponent,
		s07BrokerStatusCommand)
	if (*ran)[0] != want {
		t.Errorf("ran %q, want %q", (*ran)[0], want)
	}
	s := rec.BrokerCut.statuses[0]
	if s.Output != out || s.MemberLines[m2] != 1 || s.MemberLines[m0] != 1 || s.MemberLines[m1] != 0 {
		t.Errorf("sample %+v", s)
	}
	h.sampleS07BrokerStatus(context.Background(), rec, now.Add(s07BrokerStatusEvery))
	if len(*ran) != 4 {
		t.Errorf("ran %d reads after the interval, want 4", len(*ran))
	}
	h.keepS07BrokerCut(rec)
	if rec.BrokerCut.StatusFile == "" {
		t.Error("the readings were not kept")
	}
	off := &s07Record{}
	h.sampleS07BrokerStatus(context.Background(), off, now.Add(time.Hour))
	if len(*ran) != 4 {
		t.Error("Broker status was read without the flag")
	}
}

// s07Write is one insert of history: attempted and answered on the client's
// clock, which is offset ahead of the run's.
func s07Write(id, clientID string, attempted time.Time, outcome string) workload.Operation {
	op := workload.Operation{OpID: id, Client: clientID, Op: workload.OpInsert, Outcome: outcome,
		AttemptedAt: attempted, Error: map[string]string{workload.Failed: "-581",
			workload.Unknown: testReset}[outcome]}
	if outcome != "" {
		op.AnsweredAt = attempted.Add(time.Second)
	}
	return op
}

// s07ReadBefore is where a write attempted after the rows were read while
// the cut held went.
const s07ReadBefore = "unknown: attempted after the rows were read while the cut held"

// s07EveryMember is where a write found on every member went.
const s07EveryMember = "every member: written before the members were separated"

// Every write of S07's clients is listed with its own outcome and, from the
// members' rows read while they were separated, the member that served it:
// the isolated member when its row was there alone, the original master when
// its row was there, or there and on the other slave it replicates to, and
// not on the isolated member. An unknown outcome stays unknown, never counted
// as acknowledged, whichever member holds its row. After recovery, the
// members holding each write are listed, with the ones missing an
// acknowledged write and rows that diverged.
func TestClassifyS07BrokerWrites(t *testing.T) {
	offset := 3 * time.Second
	issued := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)
	removed, read := issued.Add(5*time.Minute), issued.Add(4*time.Minute)
	onClient := func(d time.Duration) time.Time { return issued.Add(d + offset) }
	ops := map[string]workload.Operation{
		"s07open-000001":     s07Write("s07open-000001", s07OpenClient, onClient(-time.Minute), workload.Acknowledged),
		"s07open-000002":     s07Write("s07open-000002", s07OpenClient, onClient(10*time.Second), workload.Failed),
		s07TestIsolatedWrite: s07Write(s07TestIsolatedWrite, "s07n1", onClient(70*time.Second), workload.Acknowledged),
		"s07n2-000001":       s07Write("s07n2-000001", "s07n2", onClient(80*time.Second), workload.Unknown),
		s07TestMasterWrite:   s07Write(s07TestMasterWrite, "s07n3", onClient(2*time.Second), workload.Acknowledged),
		"s07n4-000001":       s07Write("s07n4-000001", "s07n4", onClient(90*time.Second), ""),
		"s07n5-000001":       s07Write("s07n5-000001", "s07n5", onClient(270*time.Second), workload.Acknowledged),
		"s07n6-000001":       s07Write("s07n6-000001", "s07n6", onClient(6*time.Minute), workload.Acknowledged),
		"lab-000001":         s07Write("lab-000001", "lab", onClient(time.Minute), workload.Acknowledged),
	}
	reading := workload.Operation{OpID: "s07open-000003", Client: s07OpenClient, Op: workload.OpRead,
		Outcome: workload.Acknowledged, AttemptedAt: onClient(time.Minute)}
	ops[reading.OpID] = reading
	row := func(id string, amount int) workload.Row { return workload.Row{OpID: id, Amount: amount} }
	b := &s07BrokerCut{Master: m0, IsolatedMember: m2,
		RowsDuringCut: &s07CutRows{At: read, Members: map[string]s07CutMemberRows{m0: {}, m1: {}, m2: {}}},
		duringRows: map[string][]workload.Row{
			m0: {row("s07open-000001", 1), row(s07TestMasterWrite, 1)},
			m1: {row("s07open-000001", 1), row(s07TestMasterWrite, 1)},
			m2: {row("s07open-000001", 1), row(s07TestIsolatedWrite, 1), row("s07n2-000001", 1)}},
		afterRows: map[string][]workload.Row{
			m0: {row("s07open-000001", 1), row(s07TestMasterWrite, 1), row("s07n5-000001", 1), row("s07n6-000001", 1)},
			m1: {row("s07open-000001", 1), row(s07TestMasterWrite, 1), row("s07n5-000001", 2), row("s07n6-000001", 1)},
			m2: {row("s07open-000001", 1), row(s07TestIsolatedWrite, 1), row("s07n2-000001", 1), row("s07n6-000001", 1)}}}
	rec := &s07Record{FaultIssuedAt: &issued, FaultRemovedAt: &removed, BrokerCut: b}
	writes, summary := classifyS07BrokerWrites(rec, workload.History{Operations: ops}, offset)
	by := map[string]s07BrokerWrite{}
	for _, w := range writes {
		by[w.OpID] = w
	}
	if len(writes) != 8 || slices.ContainsFunc(writes, func(w s07BrokerWrite) bool {
		return w.Client == "lab" || w.OpID == reading.OpID
	}) {
		t.Fatalf("writes %+v: want the 8 inserts of S07's clients only", writes)
	}
	for id, want := range map[string]struct{ outcome, phase, servedBy string }{
		"s07open-000001":     {workload.Acknowledged, s07BeforeFault, s07EveryMember},
		"s07open-000002":     {workload.Failed, s07WhileCut, "on no member while the cut held"},
		s07TestIsolatedWrite: {workload.Acknowledged, s07WhileCut, "the isolated member " + m2},
		"s07n2-000001":       {workload.Unknown, s07WhileCut, "the isolated member " + m2},
		s07TestMasterWrite:   {workload.Acknowledged, s07WhileCut, "the original master " + m0},
		"s07n4-000001":       {s07NoAnswer, s07WhileCut, "on no member while the cut held"},
		"s07n5-000001":       {workload.Acknowledged, s07WhileCut, s07ReadBefore},
		"s07n6-000001":       {workload.Acknowledged, s07AfterRemoval, s07ReadBefore},
	} {
		w := by[id]
		if w.Outcome != want.outcome || w.Phase != want.phase || w.ServedBy != want.servedBy {
			t.Errorf("%s: outcome %q, phase %q, served by %q; want %+v", id, w.Outcome, w.Phase, w.ServedBy, want)
		}
	}
	if w := by[s07TestIsolatedWrite]; !w.AttemptedAt.Equal(issued.Add(70*time.Second)) ||
		!slices.Equal(w.MissingAfterRecovery, []string{m0, m1}) || !slices.Equal(w.OnMembersAfterRecovery, []string{m2}) {
		t.Errorf("the write acknowledged on the isolated member: %+v", w)
	}
	if w := by["s07n2-000001"]; len(w.MissingAfterRecovery) != 0 {
		t.Errorf("an unknown write is counted missing: %+v", w)
	}
	if w := by["s07n5-000001"]; !w.DivergedAfterRecovery || !slices.Equal(w.MissingAfterRecovery, []string{m2}) {
		t.Errorf("a diverged write: %+v", w)
	}
	want := map[string]int{
		"failed, on no member while the cut held":            1,
		"acknowledged, the isolated member " + m2:            1,
		"unknown, the isolated member " + m2:                 1,
		"acknowledged, the original master " + m0:            1,
		"no answer, on no member while the cut held":         1,
		"acknowledged, " + s07ReadBefore:                     1,
		"acknowledged, missing on " + m0 + " after recovery": 1,
		"acknowledged, missing on " + m1 + " after recovery": 1,
		"acknowledged, missing on " + m2 + " after recovery": 2,
		"acknowledged, diverged after recovery":              1,
	}
	if fmt.Sprint(summary) != fmt.Sprint(want) {
		t.Errorf("summary %v\nwant    %v", summary, want)
	}
	acknowledged := 0
	for key, n := range summary {
		if strings.HasPrefix(key, workload.Acknowledged+", the isolated") {
			acknowledged += n
		}
	}
	if acknowledged != 1 {
		t.Errorf("%d write(s) counted as acknowledged on the isolated member, want 1: the unknown one is not", acknowledged)
	}

	b.RowsDuringCut.Members[m1] = s07CutMemberRows{Error: "csql timed out"}
	if _, served := s07ServedBy(b, s07TestIsolatedWrite, issued); !strings.HasPrefix(served, "undetermined: "+m1) {
		t.Errorf("a member not read: %q", served)
	}
	b.RowsDuringCut, b.duringRows, b.afterRows = nil, nil, nil
	writes, _ = classifyS07BrokerWrites(rec, workload.History{Operations: ops}, offset)
	for _, w := range writes {
		if w.OnMembersDuringCut != nil || w.OnMembersAfterRecovery != nil ||
			!strings.HasPrefix(w.ServedBy, "unknown: the members' rows were not read") {
			t.Errorf("without any read: %+v", w)
		}
	}
}

// A run with the flag is diagnostic only: its measurements carry
// evidence.DiagnosticOnly, a pass is blocked with the reason first, and the
// evidence reader never reads it as a pass. A fail stays a fail. Without the
// flag nothing changes.
func TestS07BrokerCutIsDiagnosticOnly(t *testing.T) {
	rec := &s07Record{BrokerCut: &s07BrokerCut{}}
	if m := s07Measurements(rec); m[evidence.DiagnosticOnly] != s07BrokerCutDiagnostic {
		t.Errorf("measurements %v lack the diagnostic marker", m)
	}
	if _, marked := s07Measurements(&s07Record{})[evidence.DiagnosticOnly]; marked {
		t.Error("a run without the flag is marked diagnostic")
	}
	pass := s07Verdict{Result: evidence.Pass, Reason: "with ha-2 cut off, no quarantine started"}
	v := s07BrokerCutVerdict(rec, pass)
	if v.Result != evidence.Blocked || !strings.HasPrefix(v.Reason, "diagnostic only: ") ||
		!strings.Contains(v.Reason, pass.Reason) {
		t.Errorf("a pass with the flag: %s %q", v.Result, v.Reason)
	}
	if v := s07BrokerCutVerdict(&s07Record{}, pass); v.Result != pass.Result || v.Reason != pass.Reason {
		t.Errorf("a pass without the flag became %+v", v)
	}
	fail := s07Verdict{Result: evidence.Fail, Reason: "two masters reported healthy"}
	if v := s07BrokerCutVerdict(rec, fail); v.Result != evidence.Fail || v.Reason != fail.Reason {
		t.Errorf("a fail with the flag became %s %q", v.Result, v.Reason)
	}
	claimed := evidence.Scenario{ID: s07ID, Variant: s07SlaveIsolated, Result: evidence.Pass,
		Measurements: s07Measurements(rec), Evidence: []string{"S07/slave-isolated/record.json"}}
	if got, reason := claimed.Judge(t.TempDir()); got != evidence.Blocked || !strings.Contains(reason, "diagnostic") {
		t.Errorf("a recorded pass with the flag is judged %s %q", got, reason)
	}
}

// A run blocked before anything is cut still carries the diagnostic marker.
func TestRunS07WithTheBrokerCutBlockedEarlyIsStillDiagnostic(t *testing.T) {
	h, f := s07HigherRankRun(t, m1, failOver)
	h.cfg.Fault, h.cfg.PartitionBrokerCut = FaultPartitionSlaveIsolated, true
	// The member Pods have no IP in the fixture, so the run stops, blocked,
	// when it reads the target's address.
	result := h.runS07(context.Background())
	if result.Result != evidence.Blocked || result.Measurements[evidence.DiagnosticOnly] != s07BrokerCutDiagnostic {
		t.Errorf("result %s %q, measurements %v", result.Result, result.Reason, result.Measurements)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if slices.Contains(f.writes, "ephemeral-container") {
		t.Errorf("writes %v: a fault container was added", f.writes)
	}
}
