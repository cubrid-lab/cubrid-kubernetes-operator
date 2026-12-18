// Copyright 2026.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"errors"
	"fmt"
	"io"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
)

// The install profiles `make build-installer INSTALL_PROFILE=...` renders.
const (
	profileFull       = "full"
	profileStandalone = "standalone"

	clusterCRDName = "cubridclusters.database.cubrid.io"

	// standaloneRule and standaloneMessage are the CEL rule and message that
	// config/release-standalone adds to the CubridCluster spec. A test reads
	// them back from that overlay, so the two cannot drift apart.
	standaloneRule = "!self.highAvailability.enabled && self.topology.promotableMembers == 1 && " +
		"self.topology.readReplicas == 0"
	standaloneMessage = "the standalone release profile requires HA disabled and exactly one member"
)

// errUnknownProfile is a usage error: the profile is neither full nor standalone.
var errUnknownProfile = errors.New("the install profile must be " + profileFull + " or " + profileStandalone)

// validProfile reports whether p names an install profile.
func validProfile(p string) bool {
	return p == profileFull || p == profileStandalone
}

// verifyProfile checks that the installer was rendered for the given profile,
// from the CubridCluster CRD it installs. Every served version of that CRD
// must carry the standalone rule exactly once, with its message, in the
// standalone profile, and no version may carry it in the full profile. The
// rule is matched on its exact text, so a weakened copy (another rule with a
// similar message, or the rule on a version that is not served) does not
// count. Like verifyInstaller, a kind: List is not unpacked, so a CRD inside
// one is not found and the check fails closed.
func verifyProfile(r io.Reader, profile string) error {
	if !validProfile(profile) {
		return errUnknownProfile
	}
	dec := yaml.NewYAMLOrJSONDecoder(r, 4096)
	found := 0
	var result error
	for {
		var obj unstructured.Unstructured
		if err := dec.Decode(&obj); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("decode installer manifest: %w", err)
		}
		if obj.GetAPIVersion() != "apiextensions.k8s.io/v1" || obj.GetKind() != "CustomResourceDefinition" ||
			obj.GetName() != clusterCRDName {
			continue
		}
		found++
		result = checkClusterCRD(obj, profile)
	}
	if found != 1 {
		return fmt.Errorf("installer has %d %s CustomResourceDefinitions; want one", found, clusterCRDName)
	}
	return result
}

// checkClusterCRD checks the standalone rule on each version of the
// CubridCluster CRD.
func checkClusterCRD(obj unstructured.Unstructured, profile string) error {
	versions, present, err := unstructured.NestedSlice(obj.Object, "spec", "versions")
	switch {
	case err != nil:
		return fmt.Errorf("the %s versions are unreadable: %w", clusterCRDName, err)
	case !present || len(versions) == 0:
		return fmt.Errorf("the %s CustomResourceDefinition has no versions", clusterCRDName)
	}
	served := 0
	for _, raw := range versions {
		v, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("the %s CustomResourceDefinition has a version that is not an object", clusterCRDName)
		}
		name, _, _ := unstructured.NestedString(v, "name")
		isServed, _, err := unstructured.NestedBool(v, "served")
		if err != nil {
			return fmt.Errorf("version %q of %s has an unreadable served field: %w", name, clusterCRDName, err)
		}
		rules, _, err := unstructured.NestedSlice(v,
			"schema", "openAPIV3Schema", "properties", "spec", "x-kubernetes-validations")
		if err != nil {
			return fmt.Errorf("the spec validations of version %q of %s are unreadable: %w", name, clusterCRDName, err)
		}
		exact, sameRule := 0, 0
		for _, rr := range rules {
			rule, ok := rr.(map[string]any)
			if !ok {
				return fmt.Errorf("version %q of %s has a spec validation that is not an object", name, clusterCRDName)
			}
			text, _, _ := unstructured.NestedString(rule, "rule")
			message, _, _ := unstructured.NestedString(rule, "message")
			if text != standaloneRule {
				continue
			}
			sameRule++
			if message == standaloneMessage {
				exact++
			}
		}
		switch profile {
		case profileStandalone:
			if !isServed {
				continue
			}
			served++
			if exact != 1 || sameRule != 1 {
				return fmt.Errorf("served version %q of %s carries the standalone rule with its message %d times "+
					"(the rule %d times); the standalone profile needs it exactly once", name, clusterCRDName, exact, sameRule)
			}
		case profileFull:
			if sameRule != 0 {
				return fmt.Errorf("version %q of %s carries the standalone rule, which the full profile must not",
					name, clusterCRDName)
			}
		}
	}
	if profile == profileStandalone && served == 0 {
		return fmt.Errorf("the %s CustomResourceDefinition serves no version", clusterCRDName)
	}
	return nil
}
