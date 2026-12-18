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

// Command check-installer-image checks which images an installer manifest
// makes the operator run: the manager container's image and the value of its
// --instance-manager-image flag (#124). With -profile it also checks which
// install profile (full or standalone) the manifest was rendered for, from the
// CubridCluster CRD; -profile without the two image flags checks only that.
// The release dry run and the publishing workflow run it on dist/install.yaml.
//
// Exit codes: 0 when every requested check passes, 3 when the manager sets no
// --instance-manager-image (so it falls back to its built-in default), 2 for
// invalid usage, and 1 for anything else that does not match or cannot be
// read.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

const (
	exitMismatch   = 1
	exitUsage      = 2
	exitFlagAbsent = 3

	imageFlag = "instance-manager-image"

	// Value kinds of the flags in managerFlags.
	kindString   = "string"
	kindInt      = "int"
	kindDuration = "duration"
	kindBool     = "bool"
)

// errFlagAbsent means the manager container does not set the Instance Manager
// image flag, so the manager uses its built-in default.
var errFlagAbsent = errors.New("the manager sets no --" + imageFlag + "; it falls back to its built-in default")

// flagName returns the name of a command-line flag in the forms Go's flag
// package accepts (-name, --name, -name=value, --name=value), whether it has
// an inline value, and the value. ok is false for anything that is not a flag.
func flagName(arg string) (name, value string, inline, ok bool) {
	if len(arg) < 2 || arg[0] != '-' {
		return "", "", false, false
	}
	s := arg[1:]
	if s[0] == '-' {
		s = s[1:]
	}
	if s == "" || s[0] == '-' || s[0] == '=' {
		return "", "", false, false
	}
	name, value, inline = strings.Cut(s, "=")
	return name, value, inline, true
}

// imageFlagValues returns every value the manager's arguments give the
// Instance Manager image flag, in the forms Go's flag package parses:
// -flag=v, --flag=v, -flag v and --flag v. Go's flag package stops at "--",
// so the flag after it would be silently ignored: that is an error, as is a
// flag with no value.
func imageFlagValues(args []string) ([]string, error) {
	var values []string
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			for _, rest := range args[i+1:] {
				if name, _, _, ok := flagName(rest); ok && name == imageFlag {
					return nil, errors.New("--" + imageFlag + " appears after \"--\", where the manager does not parse it")
				}
			}
			break
		}
		name, value, inline, ok := flagName(args[i])
		if !ok || name != imageFlag {
			continue
		}
		if !inline {
			if i+1 >= len(args) {
				return nil, errors.New("--" + imageFlag + " has no value")
			}
			i++
			value = args[i]
		}
		values = append(values, value)
	}
	return values, nil
}

// managerFlags are the flags cmd/main.go defines itself, with their value
// kinds: "bool" flags take no separate value, every other kind consumes the
// next argument. A test checks the names and kinds against cmd/main.go. The
// zap logging flags and --kubeconfig come from controller-runtime and are
// registered from it in parsedImageFlag.
var managerFlags = map[string]string{
	"metrics-bind-address":              kindString,
	"health-probe-bind-address":         kindString,
	imageFlag:                           kindString,
	"broker-max-appl-servers":           kindInt,
	"cluster-max-concurrent-reconciles": kindInt,
	"instance-manager-backup-timeout":   kindDuration,
	"instance-manager-restore-timeout":  kindDuration,
	"watch-namespace":                   kindString,
	"operator-namespace":                kindString,
	"leader-elect":                      kindBool,
	"metrics-secure":                    kindBool,
	"webhook-cert-path":                 kindString,
	"webhook-cert-name":                 kindString,
	"webhook-cert-key":                  kindString,
	"webhook-port":                      kindInt,
	"metrics-cert-path":                 kindString,
	"metrics-cert-name":                 kindString,
	"metrics-cert-key":                  kindString,
	"enable-http2":                      kindBool,
}

// parsedImageFlag parses the manager's arguments the way its flag set does and
// returns the Instance Manager image the manager would run with. A string
// flag takes the next argument as its value even when that looks like a flag,
// so a flag that Go's parser would consume is not set. An unknown flag, a bad
// value or a positional argument (which ends flag parsing) is an error.
//
// The check is deliberately stricter than the manager: it rejects any
// positional argument, even after a correctly parsed image flag. The flag
// table comes from this tool's own commit, so a manifest built from another
// commit with different flags is rejected, which is the safe direction.
func parsedImageFlag(args []string) (string, int, error) {
	fs := flag.NewFlagSet("manager", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	image, count := "", 0
	for name, kind := range managerFlags {
		switch {
		case name == imageFlag:
			fs.Func(name, "", func(v string) error { image = v; count++; return nil })
		case kind == kindBool:
			fs.Bool(name, false, "")
		case kind == kindInt:
			fs.Int(name, 0, "")
		case kind == kindDuration:
			fs.Duration(name, 0, "")
		default:
			fs.String(name, "", "")
		}
	}
	(&zap.Options{}).BindFlags(fs)
	config.RegisterFlags(fs)
	if err := fs.Parse(args); err != nil {
		return "", 0, fmt.Errorf("--%s is not parsed as its own flag: the manager's arguments do not parse: %w",
			imageFlag, err)
	}
	if fs.NArg() > 0 {
		return "", 0, fmt.Errorf("--%s is not parsed as its own flag: argument %q ends flag parsing", imageFlag, fs.Arg(0))
	}
	return image, count, nil
}

// checkManager checks one manager container.
func checkManager(c map[string]any, managerImage, instanceManagerImage string) error {
	image, present, err := unstructured.NestedString(c, "image")
	switch {
	case err != nil:
		return fmt.Errorf("the manager container's image is unreadable: %w", err)
	case !present:
		return errors.New("the manager container has no image")
	case image != managerImage:
		return fmt.Errorf("the manager container runs %q, not the built manager image %q", image, managerImage)
	}
	command, _, err := unstructured.NestedStringSlice(c, "command")
	if err != nil {
		return fmt.Errorf("the manager container's command is not a list of strings: %w", err)
	}
	for _, part := range command {
		if name, _, _, ok := flagName(part); ok && name == imageFlag {
			return errors.New("--" + imageFlag + " is set in the manager's command; set it in args only")
		}
	}
	args, present, err := unstructured.NestedStringSlice(c, "args")
	switch {
	case err != nil:
		return fmt.Errorf("the manager container's args are not a list of strings: %w", err)
	case !present:
		return fmt.Errorf("the manager container has no args: %w", errFlagAbsent)
	}
	values, err := imageFlagValues(args)
	if err != nil {
		return err
	}
	switch {
	case len(values) == 0:
		return errFlagAbsent
	case len(values) > 1:
		return fmt.Errorf("the manager sets --%s %d times; want exactly one", imageFlag, len(values))
	case values[0] != instanceManagerImage:
		return fmt.Errorf("the manager uses Instance Manager image %q, not the built image %q",
			values[0], instanceManagerImage)
	}
	image, count, err := parsedImageFlag(args)
	switch {
	case err != nil:
		return err
	case count == 0:
		return fmt.Errorf("--%s is not parsed as its own flag: the manager would fall back to its built-in default",
			imageFlag)
	case count != 1 || image != instanceManagerImage:
		return fmt.Errorf("--%s is not parsed as its own flag: the manager would run with %q",
			imageFlag, image)
	}
	return nil
}

// verifyInstaller checks the manager container of the one controller-manager
// Deployment, not any occurrence of an image string in the manifest. Each
// document must be a single object: a kind: List is not unpacked, so a
// Deployment inside one is not found and the check fails closed.
func verifyInstaller(r io.Reader, managerImage, instanceManagerImage string) error {
	if managerImage == "" || instanceManagerImage == "" {
		return errors.New("both expected image references are required")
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
		if len(obj.Object) == 0 {
			continue
		}
		// Kustomize prefixes the name; the controller-manager suffix and
		// control-plane label identify the one intended Deployment.
		if obj.GetAPIVersion() != "apps/v1" || obj.GetKind() != "Deployment" ||
			!strings.HasSuffix(obj.GetName(), "controller-manager") ||
			obj.GetLabels()["control-plane"] != "controller-manager" {
			continue
		}
		found++
		if found != 1 {
			return errors.New("installer contains more than one controller-manager Deployment")
		}
		containers, present, err := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "containers")
		switch {
		case err != nil:
			return fmt.Errorf("the controller-manager containers are unreadable: %w", err)
		case !present:
			return errors.New("the controller-manager Deployment has no containers")
		}
		managers := 0
		for _, raw := range containers {
			c, ok := raw.(map[string]any)
			if !ok {
				return errors.New("the controller-manager Deployment has a container that is not an object")
			}
			name, _, err := unstructured.NestedString(c, "name")
			if err != nil {
				return fmt.Errorf("a container name is unreadable: %w", err)
			}
			if name != "manager" {
				continue
			}
			managers++
			result = checkManager(c, managerImage, instanceManagerImage)
		}
		if managers != 1 {
			return fmt.Errorf("the controller-manager Deployment has %d manager containers; want one", managers)
		}
	}
	if found != 1 {
		return fmt.Errorf("installer has %d controller-manager Deployments; want one", found)
	}
	return result
}

func main() {
	manifest := flag.String("manifest", "", "path to the generated multi-document installer YAML")
	manager := flag.String("manager", "", "expected manager image reference")
	instanceManager := flag.String("instance-manager", "", "expected Instance Manager image reference")
	requireDigest := flag.Bool("require-digest", false,
		"require both expected references, and so the installer's, to be pinned by sha256 digest")
	profile := flag.String("profile", "",
		"install profile the manifest must be rendered for: "+profileFull+" or "+profileStandalone)
	flag.Parse()
	if *manifest == "" {
		fmt.Fprintln(os.Stderr, "installer manifest path is required")
		os.Exit(exitUsage)
	}
	profileSet := false
	flag.Visit(func(f *flag.Flag) { profileSet = profileSet || f.Name == "profile" })
	if profileSet && !validProfile(*profile) {
		fmt.Fprintln(os.Stderr, errUnknownProfile)
		os.Exit(exitUsage)
	}
	profileOnly := profileSet && *manager == "" && *instanceManager == ""
	if *requireDigest {
		for _, ref := range []string{*manager, *instanceManager} {
			if err := pinnedByDigest(ref); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(exitMismatch)
			}
		}
	}
	data, err := os.ReadFile(*manifest)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitMismatch)
	}
	var checkErr error
	if !profileOnly {
		checkErr = verifyInstaller(bytes.NewReader(data), *manager, *instanceManager)
	}
	if checkErr == nil && profileSet {
		checkErr = verifyProfile(bytes.NewReader(data), *profile)
	}
	if checkErr != nil {
		fmt.Fprintln(os.Stderr, checkErr)
	}
	os.Exit(exitCode(checkErr))
}

// digestRef matches a reference that ends in a full sha256 digest, with or
// without a tag before it.
var digestRef = regexp.MustCompile(`^[^@\s]+@sha256:[0-9a-f]{64}$`)

// pinnedByDigest fails for a reference that a registry could resolve to other
// bytes later: one without a sha256 digest. Because verifyInstaller requires
// the installer to name exactly the expected references, an installer that
// passes with -require-digest runs only digest-pinned images.
func pinnedByDigest(ref string) error {
	if !digestRef.MatchString(ref) {
		return fmt.Errorf("image reference %q is not pinned by a sha256 digest", ref)
	}
	return nil
}

// exitCode maps the result of verifyInstaller to the command's exit code.
func exitCode(err error) int {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, errFlagAbsent):
		return exitFlagAbsent
	default:
		return exitMismatch
	}
}
