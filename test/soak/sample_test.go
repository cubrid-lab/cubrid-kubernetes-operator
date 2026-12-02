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

package soak

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// The sampler must change nothing in the lab, so every kubectl call it makes
// is a get; any verb that writes, executes in a container, forwards
// a port or waits on a watch is refused before kubectl runs.
func TestCheckReadOnlyRefusesEverythingButGet(t *testing.T) {
	allowed := [][]string{
		{verbGet, "nodes", "-o", "json"},
		{verbGet, resourcePods, "-n", testNamespace, "-o", "json"},
		{verbGet, flagRaw, "/api/v1/nodes/worker-1/proxy/stats/summary"},
	}
	for _, args := range allowed {
		if err := CheckReadOnly(args); err != nil {
			t.Errorf("CheckReadOnly(%q) = %v, want nil", args, err)
		}
	}
	refused := [][]string{
		nil,
		{"delete", resourcePod, testPod},
		{"apply", "-f", "x.yaml"},
		{"patch", "node", testNode},
		{"label", "node", testNode, "a=b"},
		{"annotate", "cubridcluster", "ha", "a=b"},
		{"cordon", testNode},
		{"drain", testNode},
		{"exec", testPod, "--", "df"},
		{"port-forward", "svc/prometheus", "9090"},
		{"edit", resourcePod, testPod},
		{"top", "nodes"},
		{"describe", resourcePod, testPod},
		{verbGet, resourcePods, "-w"},
		{verbGet, resourcePods, "--watch"},
		{verbGet, resourcePods, "--watch=true"},
		{verbGet, "-f", "x.yaml"},
		{verbGet, flagRaw, "/api/v1/namespaces/soak/pods"},
		{verbGet, "--raw=/api/v1/nodes/worker-1/proxy/stats/summary"},
		{verbGet, flagRaw},
	}
	for _, args := range refused {
		if err := CheckReadOnly(args); err == nil {
			t.Errorf("CheckReadOnly(%q) = nil, want it refused", args)
		}
	}
}

const nodesJSON = `{"items":[{"metadata":{"name":"worker-1"},
 "spec":{"unschedulable":true,
  "taints":[{"key":"node.kubernetes.io/out-of-service","value":"nodeshutdown","effect":"NoExecute"}]},
 "status":{"conditions":[{"type":"Ready","status":"True"},{"type":"DiskPressure","status":"False"}]}}]}`

const podsJSON = `{"items":[{"metadata":{"namespace":"soak","name":"ha-0","uid":"u0"},
 "spec":{"nodeName":"worker-1","securityContext":{"sysctls":[{"name":"net.ipv4.tcp_keepalive_time","value":"30"}]}},
 "status":{"phase":"Running","containerStatuses":[{"name":"cubrid","ready":true,"restartCount":2,
  "state":{"running":{"startedAt":"2026-12-08T00:00:00Z"}},
  "lastState":{"terminated":{"reason":"Error","exitCode":137,"finishedAt":"2026-12-07T23:59:58Z"}}}]}}]}`

const claimsJSON = `{"items":[{"metadata":{"namespace":"soak","name":"data-ha-0"},
 "spec":{"storageClassName":"local-path","volumeName":"pvc-1","resources":{"requests":{"storage":"2Gi"}}},
 "status":{"phase":"Bound","capacity":{"storage":"2Gi"}}}]}`

// The kubelet reported no volume figures for data-ha-0 and nothing for the
// node's available bytes: those must stay absent, not 0.
const summaryJSON = `{"node":{"fs":{"capacityBytes":100,"usedBytes":40}},
 "pods":[{"podRef":{"name":"ha-0","namespace":"soak"},"volume":[{"name":"data","pvcRef":{"name":"data-ha-0"}}]},
  {"podRef":{"name":"other","namespace":"kube-system"},"volume":[{"name":"x","usedBytes":1}]}]}`

type fakeKubectl struct {
	calls   [][]string
	answers map[string]string
	fail    map[string]bool
}

func (f *fakeKubectl) run(_ context.Context, args ...string) ([]byte, error) {
	f.calls = append(f.calls, args)
	key := strings.Join(args, " ")
	for prefix := range f.fail {
		if strings.HasPrefix(key, prefix) {
			return nil, errors.New("exit status 1")
		}
	}
	for prefix, answer := range f.answers {
		if strings.HasPrefix(key, prefix) {
			return []byte(answer), nil
		}
	}
	return nil, errors.New("unexpected call " + key)
}

func newFake() *fakeKubectl {
	return &fakeKubectl{answers: map[string]string{
		"get nodes":                  nodesJSON,
		"get pods -n soak":           podsJSON,
		"get persistentvolumeclaims": claimsJSON,
		"get --raw /api/v1/nodes/worker-1/proxy/stats/summary": summaryJSON,
	}, fail: map[string]bool{}}
}

func reader(f *fakeKubectl) Reader {
	at := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	return Reader{Kubectl: f.run, Namespaces: []string{testNamespace}, ReadTimeout: time.Second,
		Now: func() time.Time { return at }}
}

func TestTakeRecordsStorageRestartsPressureAndSysctls(t *testing.T) {
	f := newFake()
	s := reader(f).Take(context.Background())
	if !s.Complete() {
		t.Fatalf("Take() errors = %q, want none", s.Errors)
	}
	if len(s.Nodes) != 1 || s.Nodes[0].Conditions["DiskPressure"] != "False" || !s.Nodes[0].Unschedulable ||
		!slices.Equal(s.Nodes[0].Taints, []string{"node.kubernetes.io/out-of-service=nodeshutdown:NoExecute"}) {
		t.Fatalf("Take() nodes = %+v", s.Nodes)
	}
	if len(s.Pods) != 1 || s.Pods[0].Containers[0].RestartCount != 2 ||
		s.Pods[0].Containers[0].LastTermination != "Error, exit code 137, at 2026-12-07T23:59:58Z" ||
		!slices.Equal(s.Pods[0].Sysctls, []Sysctl{{Name: "net.ipv4.tcp_keepalive_time", Value: "30"}}) {
		t.Fatalf("Take() pods = %+v", s.Pods)
	}
	if len(s.Claims) != 1 || s.Claims[0].Request != "2Gi" || s.Claims[0].StorageClass != "local-path" {
		t.Fatalf("Take() claims = %+v", s.Claims)
	}
	if len(s.Storage) != 1 {
		t.Fatalf("Take() storage = %+v, want one node", s.Storage)
	}
	st := s.Storage[0]
	if st.FS.CapacityBytes == nil || *st.FS.CapacityBytes != 100 || st.FS.AvailableBytes != nil {
		t.Fatalf("Take() node fs = %+v, want capacity 100 and no available figure", st.FS)
	}
	if len(st.Volumes) != 1 || st.Volumes[0].Claim != "data-ha-0" || st.Volumes[0].UsedBytes != nil {
		t.Fatalf("Take() volumes = %+v, want only data-ha-0 with no used figure", st.Volumes)
	}
	for _, call := range f.calls {
		if err := CheckReadOnly(call); err != nil {
			t.Errorf("Take() made a call that is not read-only: %v", err)
		}
	}
}

// A read that fails is named, the sample is not complete, and the other reads
// are still made; without the node list no storage can be read, which is
// named too.
func TestTakeNamesEachFailedRead(t *testing.T) {
	f := newFake()
	f.fail["get --raw"] = true
	s := reader(f).Take(context.Background())
	if s.Complete() || len(s.Errors) != 1 || !strings.Contains(s.Errors[0], "stats/summary") {
		t.Fatalf("Take() errors = %q, want the summary read named", s.Errors)
	}
	if len(s.Pods) != 1 || len(s.Nodes) != 1 {
		t.Fatalf("Take() = %+v, want the other reads kept", s)
	}

	f = newFake()
	f.fail["get nodes"] = true
	s = reader(f).Take(context.Background())
	if s.Complete() || len(s.Errors) != 2 || !strings.Contains(s.Errors[1], "storage not read") {
		t.Fatalf("Take() errors = %q, want the node list and the storage named", s.Errors)
	}
}

// A Kubectl wrapped by ReadOnly never runs a refused command.
func TestReadOnlyDoesNotRunARefusedCommand(t *testing.T) {
	f := newFake()
	if _, err := ReadOnly(f.run)(context.Background(), "delete", resourcePod, testPod); err == nil {
		t.Fatal("ReadOnly(delete) error = nil, want refused")
	}
	if len(f.calls) != 0 {
		t.Fatalf("kubectl ran %q, want nothing run", f.calls)
	}
}

func TestCheckClusterUID(t *testing.T) {
	f := &fakeKubectl{answers: map[string]string{"get namespace kube-system": "uid-1\n"}}
	if err := CheckClusterUID(context.Background(), f.run, "uid-1"); err != nil {
		t.Fatalf("CheckClusterUID(same uid) = %v", err)
	}
	if err := CheckClusterUID(context.Background(), f.run, "uid-2"); !errors.Is(err, ErrNotTheCluster) {
		t.Fatalf("CheckClusterUID(other uid) = %v, want %v", err, ErrNotTheCluster)
	}
}
