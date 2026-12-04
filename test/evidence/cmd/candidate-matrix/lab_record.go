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
	"os"
	"slices"
	"strings"
	"unicode"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	// haRecordPath is the record of the installed HA command (test/installed,
	// haRecord), which every VM-lab lane but the two smoke lanes writes.
	haRecordPath = "LAB01/record.json"
	// smokeRecordPath is the record of the installed smoke command, which the
	// two smoke lanes write instead: it runs no workload client and has no
	// member Pods, only the database Pod.
	smokeRecordPath = "LAB00/record.json"
)

// smokeLanes are the VM-lab lanes whose run records LAB00, not LAB01.
var smokeLanes = []string{"lab-installed-smoke", "lab-preallocated-component-smoke"}

// labPod is what a VM-lab record keeps of one observed Pod (imageIdentity in
// test/installed).
type labPod struct {
	Pod     string `json:"pod"`
	UID     string `json:"uid"`
	ImageID string `json:"imageID"`
}

type labManager struct {
	Pods []labPod `json:"pods"`
}

// labRecord is the part of LAB01/record.json and LAB00/record.json the
// verifier reads. An absent field decodes to its zero value, which no check
// accepts.
type labRecord struct {
	HarnessBuild struct {
		Revision string `json:"revision"`
		Modified string `json:"modified"`
	} `json:"harnessBuild"`
	ExpectedWorkloadImage string     `json:"expectedWorkloadImage"`
	Operator              labManager `json:"operator"`
	OperatorAfter         labManager `json:"operatorAfter"`
	Members               []labPod   `json:"members"`
	MembersAfter          []labPod   `json:"membersAfter"`
	Database              labPod     `json:"database"`
}

// labRecordProblem checks what a VM-lab run's own record says of the build
// that ran it and the images it ran, against the candidate, or returns "".
// summary.json states the images too, but only the record holds what the
// harness read from the Pods and what it was built from, so a run on another
// harness, workload client or image is refused here even when its summary and
// the index were written to match.
//
//   - The harness build (harnessBuild) must be the candidate's commit, from a
//     tree without changes; an unknown revision or modified flag is refused.
//   - The workload client image the harness was given (expectedWorkloadImage,
//     only for the installed HA command) must carry the candidate's workload
//     client digest.
//   - Every manager Pod observed before and after the run, and every member
//     Pod (the database Pod of a smoke lane) must report the candidate's
//     manager or Instance Manager digest as its image ID. A record that holds
//     no observation of one of them is refused.
//
// As elsewhere only the digest of an image or image ID is compared, so a bare
// digest and a repository-qualified one are the same.
func labRecordProblem(root *os.Root, c candidate, source run) string {
	file := haRecordPath
	if slices.Contains(smokeLanes, source.Lane) {
		file = smokeRecordPath
	}
	if !slices.ContainsFunc(source.Files, func(f indexedFile) bool {
		return f.Path == file && f.SHA256 != evidence.Unknown
	}) {
		return file + " is not indexed with a digest, so the harness build and the images the VM-lab run " +
			"observed cannot be checked"
	}
	var rec labRecord
	err := readSnapshot(root, file, &rec)
	if err == nil {
		err = readStrict(root, file)
	}
	if err != nil {
		return fmt.Sprintf("%s could not be read (%v), so the harness build and the images the VM-lab run "+
			"observed cannot be checked", file, err)
	}
	if problem := rec.buildProblem(file, c); problem != "" {
		return problem
	}
	if file == haRecordPath {
		if problem := rec.workloadProblem(file, c); problem != "" {
			return problem
		}
	}
	if problem := rec.imageProblem(file, c, file == haRecordPath); problem != "" {
		return problem
	}
	if file == haRecordPath {
		for _, side := range []struct {
			field string
			pods  []labPod
		}{{"members", rec.Members}, {"membersAfter", rec.MembersAfter}} {
			if problem := threeMembers(file, side.field, side.pods); problem != "" {
				return problem
			}
		}
	}
	if file == haRecordPath && !samePods(rec.Members, rec.MembersAfter) {
		return fmt.Sprintf("%s records members %s before and %s after the run: they are not the same Pods",
			file, podNames(rec.Members), podNames(rec.MembersAfter))
	}
	return ""
}

// haMemberCount is the size of the cluster the installed HA command creates
// (test/installed haMemberCount).
const haMemberCount = 3

// threeMembers refuses an observation of the base cluster that is not exactly
// three members with distinct, non-empty Pod names and UIDs: fewer, a repeated
// member, a UID shared by two names or an omitted UID is not an observation
// of every member.
func threeMembers(file, field string, pods []labPod) string {
	names, uids := map[string]bool{}, map[string]bool{}
	for _, p := range pods {
		names[p.Pod], uids[p.UID] = true, true
	}
	if len(pods) != haMemberCount || len(names) != haMemberCount || len(uids) != haMemberCount ||
		names[""] || uids[""] {
		return fmt.Sprintf("%s records %d Pods in %s, which are not %d distinct members with a name and a UID each",
			file, len(pods), field, haMemberCount)
	}
	return ""
}

// samePods reports whether both observations name the same Pods, by name and
// UID, in any order.
func samePods(a, b []labPod) bool {
	key := func(p labPod) string { return p.Pod + "/" + p.UID }
	keys := func(pods []labPod) []string {
		out := make([]string, 0, len(pods))
		for _, p := range pods {
			out = append(out, key(p))
		}
		slices.Sort(out)
		return out
	}
	return slices.Equal(keys(a), keys(b))
}

func podNames(pods []labPod) string {
	names := make([]string, 0, len(pods))
	for _, p := range pods {
		names = append(names, p.Pod)
	}
	slices.Sort(names)
	return "[" + strings.Join(names, " ") + "]"
}

// foldKey maps a key to the smallest rune of each Unicode simple case-folding
// orbit, the equivalence encoding/json uses to match a key to a struct field.
// strings.ToLower is not enough: the long s (U+017F) folds with s but
// lowercases to itself.
func foldKey(key string) string {
	var b strings.Builder
	for _, r := range key {
		least := r
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			least = min(least, f)
		}
		b.WriteRune(least)
	}
	return b.String()
}

// readStrict refuses a record that holds one key twice in an object, or two
// keys that differ only in case: encoding/json takes the last of the first
// and matches the second by case folding, so such a record could show one
// value to the reader of the file and another to this verifier.
func readStrict(root *os.Root, name string) error {
	f, err := root.Open(name)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	decoder := json.NewDecoder(io.LimitReader(f, maxSnapshotBytes+1))
	var walk func() error
	walk = func() error {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		switch token {
		case json.Delim('{'):
			seen := map[string]bool{}
			for decoder.More() {
				key, err := decoder.Token()
				if err != nil {
					return err
				}
				folded := foldKey(key.(string))
				if seen[folded] {
					return fmt.Errorf("%s holds the key %q twice, or in two cases", name, key)
				}
				seen[folded] = true
				if err := walk(); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		case json.Delim('['):
			for decoder.More() {
				if err := walk(); err != nil {
					return err
				}
			}
			_, err = decoder.Token()
			return err
		}
		return nil
	}
	return walk()
}

func (r labRecord) buildProblem(file string, c candidate) string {
	build := r.HarnessBuild
	switch {
	case !commitPattern.MatchString(build.Revision):
		return fmt.Sprintf("%s records harnessBuild revision %q, which is not a commit: the harness was built "+
			"from a source the record cannot name, not the candidate commit %s", file, build.Revision, c.Commit)
	case build.Revision != c.Commit:
		return fmt.Sprintf("%s records harnessBuild revision %s, but the candidate commit is %s", file,
			build.Revision, c.Commit)
	case build.Modified != "false":
		return fmt.Sprintf("%s records harnessBuild modified %q, not \"false\": the harness was built from a "+
			"tree with changes or in an unknown state", file, build.Modified)
	}
	return ""
}

func (r labRecord) workloadProblem(file string, c candidate) string {
	got := imageDigest(r.ExpectedWorkloadImage)
	switch {
	case got == "":
		return fmt.Sprintf("%s records no workload client image digest (expectedWorkloadImage %q)", file,
			r.ExpectedWorkloadImage)
	case got != c.Workload:
		return fmt.Sprintf("%s records the workload client image %s, expected %s", file, got, c.Workload)
	}
	return ""
}

// imageProblem checks every Pod observation of the record. members is false
// for the smoke record, whose one database Pod is checked as the member.
func (r labRecord) imageProblem(file string, c candidate, members bool) string {
	type observation struct {
		field, image, want string
		pods               []labPod
	}
	observed := []observation{
		{"operator", managerImage, c.Operator, r.Operator.Pods},
		{"operatorAfter", managerImage, c.Operator, r.OperatorAfter.Pods},
	}
	if members {
		observed = append(observed,
			observation{"members", instanceManagerImage, c.CUBRID, r.Members},
			observation{"membersAfter", instanceManagerImage, c.CUBRID, r.MembersAfter})
	} else {
		observed = append(observed, observation{"database", instanceManagerImage, c.CUBRID, []labPod{r.Database}})
	}
	for _, o := range observed {
		if len(o.pods) == 0 || slices.ContainsFunc(o.pods, func(p labPod) bool { return p.Pod == "" }) {
			return fmt.Sprintf("%s holds no %s Pod observation in %s, so the %s image the run used is not "+
				"recorded", file, o.image, o.field, o.image)
		}
		for _, pod := range o.pods {
			where := fmt.Sprintf("%s records in %s Pod %s", file, o.field, pod.Pod)
			switch got := imageDigest(pod.ImageID); {
			case pod.ImageID == "":
				return where + " with no image ID, so the " + o.image + " image it ran is not recorded"
			case got == "":
				return fmt.Sprintf("%s with the image ID %q in no digest form, so the %s image it ran is not "+
					"recorded", where, pod.ImageID, o.image)
			case got != o.want:
				return fmt.Sprintf("%s on the %s image %s, expected %s", where, o.image, got, o.want)
			}
		}
	}
	return ""
}
