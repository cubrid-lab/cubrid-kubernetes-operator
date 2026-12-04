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

// Package soak samples, from outside the cluster and only by reading, what
// the 24-hour soak of docs/testing/soak-acceptance.md needs beside the
// installed harness: node storage and volume use, container restarts, node
// pressure and the member Pods' keepalive sysctls. It judges no data rule. It
// says only whether the samples cover the soak without a gap over MaxGap.
package soak

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Kubectl runs kubectl with the arguments and returns its standard output.
type Kubectl func(ctx context.Context, args ...string) ([]byte, error)

// writeFlags are flags that would make a get wait or change what it reads
// from; none is needed, so none is passed on.
var writeFlags = []string{"-w", "--watch", "--watch-only", "--raw=", "-f", "--filename", "-k", "--kustomize"}

// CheckReadOnly returns an error unless the arguments are a kubectl get
// without a flag that watches or reads from files. get --raw is allowed
// only as a separate argument followed by a path under /api/v1/nodes/, which
// is a GET request.
func CheckReadOnly(args []string) error {
	if len(args) == 0 || args[0] != "get" {
		return fmt.Errorf("refused kubectl %q: the sampler runs only get", strings.Join(args, " "))
	}
	for i, a := range args {
		for _, f := range writeFlags {
			if a == f || (strings.HasSuffix(f, "=") && strings.HasPrefix(a, f)) || strings.HasPrefix(a, f+"=") {
				return fmt.Errorf("refused kubectl %q: flag %s is not used by the sampler", strings.Join(args, " "), a)
			}
		}
		if a == "--raw" && (i+1 >= len(args) || !strings.HasPrefix(args[i+1], "/api/v1/nodes/")) {
			return fmt.Errorf("refused kubectl %q: --raw reads only node paths", strings.Join(args, " "))
		}
	}
	return nil
}

// ReadOnly wraps k so that every call is checked by CheckReadOnly first.
func ReadOnly(k Kubectl) Kubectl {
	return func(ctx context.Context, args ...string) ([]byte, error) {
		if err := CheckReadOnly(args); err != nil {
			return nil, err
		}
		return k(ctx, args...)
	}
}

// Sample is one reading of the cluster. A value that could not be read is
// absent and named in Errors, never recorded as zero.
type Sample struct {
	// At is when the sample began, on this host's clock.
	At time.Time `json:"at"`
	// FinishedAt is when its last read returned.
	FinishedAt time.Time     `json:"finishedAt"`
	Nodes      []Node        `json:"nodes,omitempty"`
	Pods       []Pod         `json:"pods,omitempty"`
	Claims     []Claim       `json:"claims,omitempty"`
	Storage    []NodeStorage `json:"storage,omitempty"`
	// Errors names each read that failed. A sample with none, and with the
	// observations Complete requires, is complete.
	Errors []string `json:"errors,omitempty"`
}

// Complete reports whether every read of the sample succeeded, its times are
// consistent and it holds what those reads returned. Times: it has a start and
// a finish, and the finish is not before the start. Content: it names at least
// one node, has a storage observation (the kubelet's summary) for each named
// node, and has at least one Pod of the sampled namespaces. A record with a
// reversed interval, or with no observation at all, cannot be a reading that
// returned from Reader.Take, so it never counts as coverage and an empty
// restart or pressure list is never taken from it as "none found". The
// kubelet's per-volume and file system figures may be absent; only the
// observation itself is required.
func (s Sample) Complete() bool {
	if len(s.Errors) != 0 || s.At.IsZero() || s.FinishedAt.IsZero() || s.FinishedAt.Before(s.At) {
		return false
	}
	if len(s.Nodes) == 0 || len(s.Pods) == 0 {
		return false
	}
	for _, n := range s.Nodes {
		if n.Name == "" || !slices.ContainsFunc(s.Storage, func(st NodeStorage) bool { return st.Node == n.Name }) {
			return false
		}
	}
	return true
}

// Node is a node's conditions, taints and whether it is cordoned.
type Node struct {
	Name string `json:"name"`
	// Conditions maps each condition type to its status ("True", "False",
	// "Unknown"). A condition the node did not report is absent.
	Conditions    map[string]string `json:"conditions"`
	Unschedulable bool              `json:"unschedulable,omitempty"`
	Taints        []string          `json:"taints,omitempty"`
}

// Pod is one Pod of a sampled namespace.
type Pod struct {
	Namespace  string      `json:"namespace"`
	Name       string      `json:"name"`
	UID        string      `json:"uid"`
	Node       string      `json:"node,omitempty"`
	Phase      string      `json:"phase,omitempty"`
	Deleting   bool        `json:"deleting,omitempty"`
	Containers []Container `json:"containers,omitempty"`
	// Sysctls are the Pod's spec.securityContext.sysctls, the values the
	// kubelet sets in its network namespace before any container starts.
	// They are what the Pod asks for, not a reading from inside it.
	Sysctls []Sysctl `json:"sysctls,omitempty"`
}

// Container is a container's restart count and its last termination.
type Container struct {
	Name         string `json:"name"`
	Ready        bool   `json:"ready"`
	RestartCount int32  `json:"restartCount"`
	StartedAt    string `json:"startedAt,omitempty"`
	// LastTermination is the reason, exit code and end time of the previous
	// run of the container, when it has one.
	LastTermination string `json:"lastTermination,omitempty"`
}

// Sysctl is one name and value of a Pod's sysctls.
type Sysctl struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Claim is one PersistentVolumeClaim of a sampled namespace.
type Claim struct {
	Namespace    string `json:"namespace"`
	Name         string `json:"name"`
	Phase        string `json:"phase,omitempty"`
	Request      string `json:"request,omitempty"`
	Capacity     string `json:"capacity,omitempty"`
	StorageClass string `json:"storageClass,omitempty"`
	Volume       string `json:"volume,omitempty"`
}

// NodeStorage is what the kubelet's summary reports for a node's file
// system and for the volumes of the sampled namespaces' Pods on it.
type NodeStorage struct {
	Node    string        `json:"node"`
	FS      Usage         `json:"fs"`
	Volumes []VolumeUsage `json:"volumes,omitempty"`
}

// Usage is a file system's size and use. A figure the kubelet did not report
// is nil, never 0.
type Usage struct {
	CapacityBytes  *uint64 `json:"capacityBytes,omitempty"`
	AvailableBytes *uint64 `json:"availableBytes,omitempty"`
	UsedBytes      *uint64 `json:"usedBytes,omitempty"`
}

// VolumeUsage is a Pod volume's use as the kubelet reports it.
type VolumeUsage struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	Volume    string `json:"volume"`
	Claim     string `json:"claim,omitempty"`
	Usage
}

// Reader takes samples through a read-only kubectl.
type Reader struct {
	Kubectl Kubectl
	// Namespaces are the namespaces whose Pods and claims are sampled: the
	// soak cluster's and the Operator's.
	Namespaces []string
	// ReadTimeout bounds each kubectl call.
	ReadTimeout time.Duration
	Now         func() time.Time
}

// Take reads one sample. Each failed read is named in Errors; the other reads
// are still made.
func (r Reader) Take(ctx context.Context) Sample {
	k := ReadOnly(r.Kubectl)
	s := Sample{At: r.Now().UTC()}
	read := func(target any, args ...string) bool {
		rctx, cancel := context.WithTimeout(ctx, r.ReadTimeout)
		defer cancel()
		out, err := k(rctx, args...)
		if err == nil {
			err = json.Unmarshal(out, target)
		}
		if err != nil {
			s.Errors = append(s.Errors, fmt.Sprintf("kubectl %s: %v", strings.Join(args, " "), err))
			return false
		}
		return true
	}
	var nodes nodeList
	nodesRead := read(&nodes, "get", "nodes", "-o", "json")
	if nodesRead {
		s.Nodes = nodes.convert()
	}
	for _, ns := range r.Namespaces {
		var pods podList
		if read(&pods, "get", "pods", "-n", ns, "-o", "json") {
			s.Pods = append(s.Pods, pods.convert()...)
		}
		var claims claimList
		if read(&claims, "get", "persistentvolumeclaims", "-n", ns, "-o", "json") {
			s.Claims = append(s.Claims, claims.convert()...)
		}
	}
	if !nodesRead {
		s.Errors = append(s.Errors, "storage not read: the node list was not read")
	}
	for _, n := range s.Nodes {
		var summary statsSummary
		if read(&summary, "get", "--raw", "/api/v1/nodes/"+n.Name+"/proxy/stats/summary") {
			s.Storage = append(s.Storage, summary.convert(n.Name, r.Namespaces))
		}
	}
	s.FinishedAt = r.Now().UTC()
	return s
}

type nodeList struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Spec struct {
			Unschedulable bool `json:"unschedulable"`
			Taints        []struct {
				Key    string `json:"key"`
				Value  string `json:"value"`
				Effect string `json:"effect"`
			} `json:"taints"`
		} `json:"spec"`
		Status struct {
			Conditions []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
		} `json:"status"`
	} `json:"items"`
}

func (l nodeList) convert() []Node {
	out := make([]Node, 0, len(l.Items))
	for _, item := range l.Items {
		n := Node{Name: item.Metadata.Name, Conditions: map[string]string{}, Unschedulable: item.Spec.Unschedulable}
		for _, c := range item.Status.Conditions {
			n.Conditions[c.Type] = c.Status
		}
		for _, t := range item.Spec.Taints {
			taint := t.Key
			if t.Value != "" {
				taint += "=" + t.Value
			}
			n.Taints = append(n.Taints, taint+":"+t.Effect)
		}
		out = append(out, n)
	}
	return out
}

type containerStatus struct {
	Name         string `json:"name"`
	Ready        bool   `json:"ready"`
	RestartCount int32  `json:"restartCount"`
	State        struct {
		Running *struct {
			StartedAt string `json:"startedAt"`
		} `json:"running"`
	} `json:"state"`
	LastState struct {
		Terminated *struct {
			Reason     string `json:"reason"`
			ExitCode   int32  `json:"exitCode"`
			FinishedAt string `json:"finishedAt"`
		} `json:"terminated"`
	} `json:"lastState"`
}

type podList struct {
	Items []struct {
		Metadata struct {
			Namespace         string  `json:"namespace"`
			Name              string  `json:"name"`
			UID               string  `json:"uid"`
			DeletionTimestamp *string `json:"deletionTimestamp"`
		} `json:"metadata"`
		Spec struct {
			NodeName        string `json:"nodeName"`
			SecurityContext struct {
				Sysctls []Sysctl `json:"sysctls"`
			} `json:"securityContext"`
		} `json:"spec"`
		Status struct {
			Phase             string            `json:"phase"`
			ContainerStatuses []containerStatus `json:"containerStatuses"`
		} `json:"status"`
	} `json:"items"`
}

func (l podList) convert() []Pod {
	out := make([]Pod, 0, len(l.Items))
	for _, item := range l.Items {
		p := Pod{Namespace: item.Metadata.Namespace, Name: item.Metadata.Name, UID: item.Metadata.UID,
			Node: item.Spec.NodeName, Phase: item.Status.Phase, Deleting: item.Metadata.DeletionTimestamp != nil,
			Sysctls: item.Spec.SecurityContext.Sysctls}
		for _, cs := range item.Status.ContainerStatuses {
			c := Container{Name: cs.Name, Ready: cs.Ready, RestartCount: cs.RestartCount}
			if cs.State.Running != nil {
				c.StartedAt = cs.State.Running.StartedAt
			}
			if t := cs.LastState.Terminated; t != nil {
				c.LastTermination = fmt.Sprintf("%s, exit code %d, at %s", t.Reason, t.ExitCode, t.FinishedAt)
			}
			p.Containers = append(p.Containers, c)
		}
		out = append(out, p)
	}
	return out
}

type claimList struct {
	Items []struct {
		Metadata struct {
			Namespace string `json:"namespace"`
			Name      string `json:"name"`
		} `json:"metadata"`
		Spec struct {
			StorageClassName *string `json:"storageClassName"`
			VolumeName       string  `json:"volumeName"`
			Resources        struct {
				Requests map[string]string `json:"requests"`
			} `json:"resources"`
		} `json:"spec"`
		Status struct {
			Phase    string            `json:"phase"`
			Capacity map[string]string `json:"capacity"`
		} `json:"status"`
	} `json:"items"`
}

func (l claimList) convert() []Claim {
	out := make([]Claim, 0, len(l.Items))
	for _, item := range l.Items {
		c := Claim{Namespace: item.Metadata.Namespace, Name: item.Metadata.Name, Phase: item.Status.Phase,
			Request: item.Spec.Resources.Requests["storage"], Capacity: item.Status.Capacity["storage"],
			Volume: item.Spec.VolumeName}
		if item.Spec.StorageClassName != nil {
			c.StorageClass = *item.Spec.StorageClassName
		}
		out = append(out, c)
	}
	return out
}

type statsSummary struct {
	Node struct {
		FS *Usage `json:"fs"`
	} `json:"node"`
	Pods []struct {
		PodRef struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"podRef"`
		Volume []struct {
			Name   string `json:"name"`
			PVCRef *struct {
				Name string `json:"name"`
			} `json:"pvcRef"`
			Usage
		} `json:"volume"`
	} `json:"pods"`
}

func (s statsSummary) convert(node string, namespaces []string) NodeStorage {
	out := NodeStorage{Node: node}
	if s.Node.FS != nil {
		out.FS = *s.Node.FS
	}
	for _, p := range s.Pods {
		if !slices.Contains(namespaces, p.PodRef.Namespace) {
			continue
		}
		for _, v := range p.Volume {
			u := VolumeUsage{Namespace: p.PodRef.Namespace, Pod: p.PodRef.Name, Volume: v.Name, Usage: v.Usage}
			if v.PVCRef != nil {
				u.Claim = v.PVCRef.Name
			}
			out.Volumes = append(out.Volumes, u)
		}
	}
	return out
}

// ErrNotTheCluster is returned when the target's kube-system UID differs from
// the one expected.
var ErrNotTheCluster = errors.New("the selected context is not the expected cluster: its kube-system UID differs")

// CheckClusterUID reads the kube-system namespace's UID through a read-only
// kubectl and compares it with want.
func CheckClusterUID(ctx context.Context, k Kubectl, want string) error {
	out, err := ReadOnly(k)(ctx, "get", "namespace", "kube-system", "-o", "jsonpath={.metadata.uid}")
	if err != nil {
		return fmt.Errorf("could not read the target's kube-system namespace: %w", err)
	}
	if strings.TrimSpace(string(out)) != want {
		return ErrNotTheCluster
	}
	return nil
}
