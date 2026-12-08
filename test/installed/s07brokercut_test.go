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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults/netfault"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The tests in this file cover -partition-broker-cut, a diagnostic of the
// network partition lane's lower-ranked cut: while a slave ranked below the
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
	s07TestBrokerAIP     = "10.42.4.20"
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
		rwBrokerPod(ns, s07TestBrokerA, haClusterName, s07ReadWrite, s07TestBrokerAIP),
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
	rec := &s07Record{Variant: s07SlaveIsolated, Master: m0, Target: imageIdentity{Pod: m2},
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
	own := netfault.Endpoint{Name: s07TestBrokerA, Namespace: ns, Pod: s07TestBrokerA, UID: "u", IP: s07TestBrokerAIP}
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
	broker := netfault.Endpoint{Name: s07TestBrokerA, IP: s07TestBrokerAIP}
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
	rules                     []netfault.RuleTime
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
func (f *fakeBrokerPartition) Record() netfault.Record {
	return netfault.Record{Target: f.name, RuleTimes: f.rules}
}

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
	before := time.Now().UTC()
	if err := c.Remove(context.Background()); err != nil {
		t.Fatal(err)
	}
	if at := cut.DropRulesRemovalStartedAt; at == nil || at.Before(before) {
		t.Errorf("the start of the Brokers' removal is %v, want it taken as the removal started", at)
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
	h, _, _, _ := brokerCutRun(t)
	stop := cut.removeOnEnd(ctx, h, rec)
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
	stop = cut.removeOnEnd(ctx, h, rec)
	cancel()
	stop()
	if cut.RemovedOnEnd || len(cut.RemoveOnEndErrors) != 1 {
		t.Errorf("a failed removal on end: removed %v, errors %v", cut.RemovedOnEnd, cut.RemoveOnEndErrors)
	}
	if stop := (*s07BrokerCut)(nil).removeOnEnd(context.Background(), h, rec); stop == nil {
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

// The Broker status read before the cut is optional: when what is left of the
// preparation's limit cannot hold a read of every Broker, it is skipped and
// noted, so that the read cannot use up the limit after the cuts were
// prepared, when the fault's removal would not run. With room, it is read.
func TestSampleS07BrokerStatusBeforeCutFitsThePreparationLimit(t *testing.T) {
	h, rec, _, ran := brokerCutRun(t)
	h.Command = func(ctx context.Context, args ...string) (string, error) {
		*ran = append(*ran, strings.Join(args, " "))
		return "", nil
	}
	rec.BrokerCut.Brokers = []s07CutBroker{{Pod: s07TestBrokerA}, {Pod: s07TestBrokerB}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*s07BrokerStatusBound-time.Second)
	defer cancel()
	h.sampleS07BrokerStatusBeforeCut(ctx, rec)
	if len(*ran) != 0 || rec.BrokerCut.StatusReads != 0 || !slices.ContainsFunc(rec.Observed,
		func(s faults.Step) bool { return s.Kind == "broker_status_before_cut_skipped" }) {
		t.Fatalf("ran %q, %d reads, observed %+v: want the read skipped and noted", *ran,
			rec.BrokerCut.StatusReads, rec.Observed)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 2*s07BrokerStatusBound+time.Minute)
	defer cancel()
	h.sampleS07BrokerStatusBeforeCut(ctx, rec)
	if len(*ran) != 2 || rec.BrokerCut.StatusReads != 2 {
		t.Errorf("ran %q, %d reads: want one read per Broker with room for them", *ran, rec.BrokerCut.StatusReads)
	}
	h.sampleS07BrokerStatusBeforeCut(context.Background(), &s07Record{})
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

// Where the tests in this file expect a write to have gone.
const (
	s07ExpectAnsweredAfterRead = "not attributed: answered after the rows were read while the cut held"
	s07ExpectNoAnswer          = "not attributed: no answer was recorded, so it may have been written after " +
		"the rows were read"
	s07ExpectOnNone  = "found on no member read while the cut held"
	s07ExpectOnEvery = "found on every member read while the cut held"
)

// s07ClassifyFixture is a cut issued at issued, with every Broker's rule in
// place 5 s later, the rows read 4 minutes in, the removal of the Brokers'
// rules started at 4 min 32 s, the first seen removed at 4 min 40 s and the
// cut removed at 5 minutes, and the history of S07's clients and LAB01's on a client clock
// offset 3 s ahead of the run's.
func s07ClassifyFixture() (*s07Record, workload.History, time.Duration, time.Time, workload.Operation) {
	offset := 3 * time.Second
	issued := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)
	removed, read, inPlace := issued.Add(5*time.Minute), issued.Add(4*time.Minute), issued.Add(5*time.Second)
	firstRemoved := issued.Add(4*time.Minute + 40*time.Second)
	removalStarted := issued.Add(4*time.Minute + 32*time.Second)
	onClient := func(d time.Duration) time.Time { return issued.Add(d + offset) }
	ops := map[string]workload.Operation{}
	add := func(id, clientID string, at time.Duration, outcome string) {
		ops[id] = s07Write(id, clientID, onClient(at), outcome)
	}
	add("s07open-000001", s07OpenClient, -time.Minute, workload.Acknowledged)
	add("s07open-000002", s07OpenClient, 10*time.Second, workload.Failed)
	add(s07TestIsolatedWrite, "s07n1", 70*time.Second, workload.Acknowledged)
	add("s07n2-000001", "s07n2", 80*time.Second, workload.Unknown)
	add(s07TestMasterWrite, "s07n3", 2*time.Second, workload.Acknowledged)
	add("s07n4-000001", "s07n4", 90*time.Second, "")
	add("s07n5-000001", "s07n5", 270*time.Second, workload.Acknowledged)
	add("s07n6-000001", "s07n6", 6*time.Minute, workload.Acknowledged)
	add("s07n7-000001", "s07n7", 30*time.Second, workload.Acknowledged)
	add("s07n8-000001", "s07n8", 239*time.Second, workload.Acknowledged)
	add("s07n9-000001", "s07n9", 20*time.Second, workload.Acknowledged)
	add("s07n10-000001", "s07n10", 4*time.Minute+50*time.Second, workload.Acknowledged)
	add("s07n11-000001", "s07n11", 4*time.Minute+35*time.Second, workload.Acknowledged)
	add("lab-000001", "lab", time.Minute, workload.Acknowledged)
	reading := workload.Operation{OpID: "s07open-000003", Client: s07OpenClient, Op: workload.OpRead,
		Outcome: workload.Acknowledged, AttemptedAt: onClient(time.Minute)}
	ops[reading.OpID] = reading
	row := func(id string, amount int) workload.Row { return workload.Row{OpID: id, Amount: amount} }
	rows := func(ids ...string) []workload.Row {
		r := make([]workload.Row, 0, len(ids))
		for _, id := range ids {
			r = append(r, row(id, 1))
		}
		return r
	}
	b := &s07BrokerCut{Master: m0, IsolatedMember: m2, DropRulesInPlaceAt: &inPlace,
		DropRulesFirstRemovedAt: &firstRemoved, DropRulesRemovalStartedAt: &removalStarted,
		RowsDuringCut: &s07CutRows{At: read, Members: map[string]s07CutMemberRows{m0: {}, m1: {}, m2: {}}},
		duringRows: map[string][]workload.Row{
			m0: rows("s07open-000001", s07TestMasterWrite, "s07n7-000001", "s07n8-000001", "s07n9-000001"),
			m1: rows("s07open-000001", s07TestMasterWrite, "s07n7-000001", "s07n9-000001"),
			m2: rows("s07open-000001", s07TestIsolatedWrite, "s07n2-000001", "s07n9-000001")},
		afterRows: map[string][]workload.Row{
			m0: rows("s07open-000001", s07TestMasterWrite, "s07n5-000001", "s07n6-000001"),
			m1: append(rows("s07open-000001", s07TestMasterWrite, "s07n6-000001"), row("s07n5-000001", 2)),
			m2: rows("s07open-000001", s07TestIsolatedWrite, "s07n2-000001", "s07n6-000001")}}
	rec := &s07Record{FaultIssuedAt: &issued, FaultRemovedAt: &removed, BrokerCut: b}
	return rec, workload.History{Operations: ops}, offset, issued, reading
}

// Every write of S07's clients is listed with its own outcome. Only a write
// attempted once every Broker's drop rule was in place, and answered before
// the members' rows were read while they were separated, is attributed to a
// member: the isolated member when its row was there alone, the original
// master when its row was there, or there and on the other slave it
// replicates to, and not on the isolated member. A write answered after that
// read, or not answered, is never called "on no member"; a write between the
// fault's issue and the Brokers' rules is in a phase of its own, with no
// claim about a cut-off Broker. Labels say only what was observed. An
// unknown outcome stays unknown, never counted as acknowledged, whichever
// member holds its row. After recovery, the members holding each write are
// listed, with the ones missing an acknowledged write and rows that
// diverged.
func TestClassifyS07BrokerWrites(t *testing.T) {
	rec, history, offset, issued, reading := s07ClassifyFixture()
	read := rec.BrokerCut.RowsDuringCut.At
	writes, summary := classifyS07BrokerWrites(rec, history, offset)
	by := map[string]s07BrokerWrite{}
	for _, w := range writes {
		by[w.OpID] = w
	}
	if len(writes) != 13 || slices.ContainsFunc(writes, func(w s07BrokerWrite) bool {
		return w.Client == "lab" || w.OpID == reading.OpID
	}) {
		t.Fatalf("writes %+v: want the 13 inserts of S07's clients only", writes)
	}
	for id, want := range map[string]struct{ outcome, phase, servedBy string }{
		"s07open-000001":     {workload.Acknowledged, s07BeforeFault, "not attributed: " + s07BeforeFault},
		"s07open-000002":     {workload.Failed, s07WhileCut, s07ExpectOnNone},
		s07TestIsolatedWrite: {workload.Acknowledged, s07WhileCut, "the isolated member " + m2},
		"s07n2-000001":       {workload.Unknown, s07WhileCut, "the isolated member " + m2},
		s07TestMasterWrite:   {workload.Acknowledged, s07BeforeBrokerCut, "not attributed: " + s07BeforeBrokerCut},
		"s07n4-000001":       {s07NoAnswer, s07WhileCut, s07ExpectNoAnswer},
		"s07n5-000001":       {workload.Acknowledged, s07WhileCut, s07ExpectAnsweredAfterRead},
		"s07n6-000001":       {workload.Acknowledged, s07AfterRemoval, "not attributed: " + s07AfterRemoval},
		"s07n7-000001":       {workload.Acknowledged, s07WhileCut, "the original master " + m0},
		"s07n8-000001":       {workload.Acknowledged, s07WhileCut, s07ExpectAnsweredAfterRead},
		"s07n9-000001":       {workload.Acknowledged, s07WhileCut, s07ExpectOnEvery},
		"s07n10-000001": {workload.Acknowledged, s07AfterBrokerRemoval,
			"not attributed: " + s07AfterBrokerRemoval},
		// Attempted after the removal started and before its read-back
		// showed a rule gone: the rule may already have stopped dropping.
		"s07n11-000001": {workload.Acknowledged, s07DuringBrokerRemoval,
			"not attributed: " + s07DuringBrokerRemoval},
	} {
		w := by[id]
		if w.Outcome != want.outcome || w.Phase != want.phase || w.ServedBy != want.servedBy {
			t.Errorf("%s: outcome %q, phase %q, served by %q; want %+v", id, w.Outcome, w.Phase, w.ServedBy, want)
		}
	}
	for _, w := range writes {
		if strings.Contains(w.ServedBy, "before the members were separated") ||
			w.ServedBy == s07ExpectOnNone && (w.AnsweredAt == nil || !w.AnsweredAt.Before(read)) {
			t.Errorf("%s claims what was not observed: %q", w.OpID, w.ServedBy)
		}
	}
	if w := by[s07TestMasterWrite]; !slices.Equal(w.OnMembersDuringCut, []string{m0, m1}) {
		t.Errorf("a write before the Brokers' rules still lists where its row was: %+v", w)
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
		"failed, " + s07ExpectOnNone:                         1,
		"acknowledged, the isolated member " + m2:            1,
		"unknown, the isolated member " + m2:                 1,
		"acknowledged, the original master " + m0:            1,
		"acknowledged, " + s07ExpectOnEvery:                  1,
		"no answer, " + s07ExpectNoAnswer:                    1,
		"acknowledged, " + s07ExpectAnsweredAfterRead:        2,
		"acknowledged, " + s07BeforeBrokerCut:                1,
		"acknowledged, " + s07AfterBrokerRemoval:             1,
		"acknowledged, " + s07DuringBrokerRemoval:            1,
		"acknowledged, missing on " + m0 + " after recovery": 4,
		"acknowledged, missing on " + m1 + " after recovery": 4,
		"acknowledged, missing on " + m2 + " after recovery": 4,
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
}

// A member that could not be read leaves the write undetermined; without a
// time at which every Broker's rule was in place no write counts as made
// while the cut held; without any read nothing is attributed.
func TestClassifyS07BrokerWritesWithoutEveryReading(t *testing.T) {
	rec, history, offset, _, _ := s07ClassifyFixture()
	b := rec.BrokerCut
	writes, _ := classifyS07BrokerWrites(rec, history, offset)
	by := map[string]s07BrokerWrite{}
	for _, w := range writes {
		by[w.OpID] = w
	}
	b.RowsDuringCut.Members[m1] = s07CutMemberRows{Error: "csql timed out"}
	if _, served := s07ServedBy(b, by[s07TestIsolatedWrite]); !strings.HasPrefix(served, "undetermined: "+m1) {
		t.Errorf("a member not read: %q", served)
	}
	// Without the start of the run's removal, or with a removal made when the
	// run's context ended, which records none, no write after the rules were
	// in place counts as made while the cut held.
	started := b.DropRulesRemovalStartedAt
	b.DropRulesRemovalStartedAt = nil
	if w := by["s07n7-000001"]; s07WritePhase(rec, w.AttemptedAt) != s07BrokerRemovalStartUnseen {
		t.Errorf("without a start of the removal, phase %q", s07WritePhase(rec, w.AttemptedAt))
	}
	b.DropRulesRemovalStartedAt, b.RemovedOnEnd = started, true
	if w := by["s07n7-000001"]; s07WritePhase(rec, w.AttemptedAt) != s07BrokerRemovalStartUnseen {
		t.Errorf("with a removal on the run's end, phase %q", s07WritePhase(rec, w.AttemptedAt))
	}
	b.RemovedOnEnd = false
	b.DropRulesFirstRemovedAt = nil
	if w := by["s07n7-000001"]; s07WritePhase(rec, w.AttemptedAt) != s07BrokerRemovalUnseen {
		t.Errorf("without a removal time of the Brokers' rules, phase %q", s07WritePhase(rec, w.AttemptedAt))
	}
	b.DropRulesInPlaceAt = nil
	if w := by["s07n7-000001"]; s07WritePhase(rec, w.AttemptedAt) != s07BrokerCutUnseen {
		t.Errorf("without every Broker's rule seen in place, phase %q", s07WritePhase(rec, w.AttemptedAt))
	}
	b.RowsDuringCut, b.duringRows, b.afterRows = nil, nil, nil
	writes, _ = classifyS07BrokerWrites(rec, history, offset)
	for _, w := range writes {
		if w.OnMembersDuringCut != nil || w.OnMembersAfterRecovery != nil || strings.HasPrefix(w.ServedBy, "the ") {
			t.Errorf("without any read or rule time: %+v", w)
		}
	}
}

// The Brokers' cut is in place from the latest install time of any Broker's
// drop rule, and only when every Broker's partition recorded one.
// The Brokers' cut ends at the earliest removal time of any Broker's drop
// rule, and is unknown while a rule recorded no removal: a write after that
// time could reach the original master again, whatever the end of the whole
// removal says (on the VM lab, 31 acknowledged writes attempted after the
// Brokers' rules were removed were counted as made while the cut held).
func TestS07BrokerRulesFirstRemoved(t *testing.T) {
	a, b := newFakes()
	cut, _ := fakeBrokerCut(a, b)
	t0 := time.Date(2026, 12, 8, 8, 35, 57, 0, time.UTC)
	later, earlier := t0.Add(2*time.Millisecond), t0
	a.rules = []netfault.RuleTime{{Endpoint: s07TestBrokerA, InstalledAt: t0.Add(-3 * time.Minute), RemovedAt: &later}}
	b.rules = []netfault.RuleTime{{Endpoint: s07TestBrokerB, InstalledAt: t0.Add(-3 * time.Minute)}}
	if at := s07BrokerRulesFirstRemoved(cut); at != nil {
		t.Errorf("first removed at %v while a rule recorded no removal", at)
	}
	b.rules[0].RemovedAt = &earlier
	if at := s07BrokerRulesFirstRemoved(cut); at == nil || !at.Equal(earlier) {
		t.Errorf("first removed at %v, want the earliest removal %v", at, earlier)
	}
}

func TestS07BrokerRulesInPlace(t *testing.T) {
	a, b := newFakes()
	cut, _ := fakeBrokerCut(a, b)
	t0 := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)
	a.rules = []netfault.RuleTime{{Endpoint: s07TestBrokerA, InstalledAt: t0.Add(time.Second)},
		{Endpoint: s07TestBrokerA, InstalledAt: t0.Add(time.Second)}}
	if at := s07BrokerRulesInPlace(cut); at != nil {
		t.Errorf("in place at %v while one Broker recorded no rule", at)
	}
	b.rules = []netfault.RuleTime{{Endpoint: s07TestBrokerB, InstalledAt: t0.Add(3 * time.Second)}}
	if at := s07BrokerRulesInPlace(cut); at == nil || !at.Equal(t0.Add(3*time.Second)) {
		t.Errorf("in place at %v, want the latest install time", at)
	}
}

// cut.json names every cut Broker Pod with its UID and IP, and the master's
// IP, before anything is injected, so that a SIGKILL during the injection
// leaves what to clean up on disk.
func TestS07CutFileNamesTheBrokersBeforeInjection(t *testing.T) {
	h, rec, _, _ := brokerCutRun(t)
	a, b := newFakes()
	cut, _ := fakeBrokerCut(a, b)
	cut.MasterIP = s07TestMasterIP
	cut.Brokers[0].IP, cut.Brokers[1].IP = s07TestBrokerAIP, "10.42.5.21"
	rec.BrokerCut = cut
	c := &s07Cut{Partition: &netfault.Partition{Target: memberEndpoint(h.cfg.Namespace, m2, "10.42.3.12")},
		h: h, rec: rec, brokers: cut}
	if err := c.Inject(context.Background()); err == nil {
		t.Fatal("an unprepared partition was injected")
	}
	data, err := os.ReadFile(filepath.Join(h.cfg.EvidenceDir, s07File(s07SlaveIsolated, "cut.json")))
	if err != nil {
		t.Fatal(err)
	}
	written := &s07CutFile{}
	if err := json.Unmarshal(data, written); err != nil || written.BrokerCut == nil ||
		written.BrokerCut.Master != m0 || written.BrokerCut.MasterIP != s07TestMasterIP ||
		!slices.Equal(written.BrokerCut.Brokers, cut.Brokers) {
		t.Errorf("cut.json %s: %v", data, err)
	}
	if slices.Contains(*a.log, "a inject") {
		t.Errorf("the Brokers were cut: %v", *a.log)
	}
}

// A Broker Pod being deleted counts as gone at the removal, and a removal
// when the run ended that failed for a Broker Pod already gone, replaced or
// being deleted is recorded as such, not as a cleanup error; one that failed
// for a Pod still there is an error.
func TestS07BrokerCutGonePodsAreNoCleanupErrors(t *testing.T) {
	cfg := brokerCutConfig(t)
	terminating := rwBrokerPod(cfg.Namespace, "ha-broker-rw-c", haClusterName, s07ReadWrite, "10.42.6.22")
	terminating.DeletionTimestamp, terminating.Finalizers = &metav1.Time{Time: time.Now()}, []string{"test"}
	h, rec, _, _ := brokerCutRun(t, terminating)
	a, b := newFakes()
	cut, _ := fakeBrokerCut(a, b)
	cut.Brokers[0] = s07CutBroker{Pod: "ha-broker-rw-c", UID: "uid-ha-broker-rw-c"}
	rec.BrokerCut = cut
	if err := cut.remove(context.Background(), h, rec); err != nil {
		t.Fatal(err)
	}
	if len(cut.GoneAtRemoval) != 1 || !strings.Contains(cut.GoneAtRemoval[0], "being deleted") ||
		slices.Contains(*a.log, "a remove") {
		t.Errorf("a Broker Pod being deleted: gone %v, steps %v", cut.GoneAtRemoval, *a.log)
	}

	a, b = newFakes()
	a.removeDropsErr = errors.New("ha-broker-rw-c: pod is being deleted")
	b.removeDropsErr = errors.New("ha-broker-rw-b: exec failed")
	cut, _ = fakeBrokerCut(a, b)
	cut.Brokers[0] = s07CutBroker{Pod: "ha-broker-rw-c", UID: "uid-ha-broker-rw-c"}
	rec.BrokerCut = cut
	ctx, cancel := context.WithCancel(context.Background())
	stop := cut.removeOnEnd(ctx, h, rec)
	cancel()
	stop()
	if len(cut.RemoveOnEndErrors) != 1 || !strings.Contains(cut.RemoveOnEndErrors[0], s07TestBrokerB) ||
		len(cut.GoneAtRunEnd) != 1 || !strings.Contains(cut.GoneAtRunEnd[0], "ha-broker-rw-c") || cut.RemovedOnEnd {
		t.Errorf("errors %v, gone %v, removed %v", cut.RemoveOnEndErrors, cut.GoneAtRunEnd, cut.RemovedOnEnd)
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
