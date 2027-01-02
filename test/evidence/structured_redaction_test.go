package evidence

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// structuredCredentialCase is a diagnostic that holds a synthetic credential,
// as a failure reason or an Event message may quote it.
type structuredCredentialCase struct {
	diagnostic string
	// secret is what must not reach a file. It is registered with the
	// Redactor in one run of each case, and left to the patterns in another.
	secret string
	// fromStart is set for the tail of a private key: everything before its
	// end marker may be a part of the key, so the redaction takes the string
	// from its start, and only that string.
	fromStart bool
}

// structuredCredentialCases are the diagnostics that a redaction of the
// serialized file used to break (#254): a pattern that runs to the next space
// or colon, or to the end or from the start of the text, also took the quote
// that closed the JSON string or the rest of the XML document. The last four
// are controls that end inside their string.
var structuredCredentialCases = map[string]structuredCredentialCase{
	"a curl command whose last argument is -u user:password": {
		diagnostic: "curl -sf -u admin:synthetic-curl-pass-1", secret: "synthetic-curl-pass-1"},
	"a JDBC URL that ends at its password": {
		diagnostic: "jdbc:cubrid:db-host:33000:demodb:dba:synthetic-jdbc-pass-2", secret: "synthetic-jdbc-pass-2"},
	"a private key whose end marker was cut off": {
		diagnostic: "key: -----BEGIN PRIVATE KEY-----\nSYNTHETICKEYHEADBODY3", secret: "SYNTHETICKEYHEADBODY3"},
	"a private key whose begin marker was cut off": {
		diagnostic: "SYNTHETICKEYTAILBODY4\n-----END PRIVATE KEY-----", secret: "SYNTHETICKEYTAILBODY4", fromStart: true},
	"a curl command with an argument after -u user:password": {
		diagnostic: "curl -u admin:synthetic-curl-pass-5 -sf http://x", secret: "synthetic-curl-pass-5"},
	"a JDBC URL with its closing colon": {
		diagnostic: "jdbc:cubrid:db-host:33000:demodb:dba:synthetic-jdbc-pass-6:", secret: "synthetic-jdbc-pass-6"},
	"a bearer header": {
		diagnostic: "Authorization: Bearer synthetic-bearer-7", secret: "synthetic-bearer-7"},
	"a whole private key": {
		diagnostic: "-----BEGIN PRIVATE KEY-----\nSYNTHETICKEYWHOLEBODY8\n-----END PRIVATE KEY-----",
		secret:     "SYNTHETICKEYWHOLEBODY8"},
}

// testKeyBegin and testKeyEnd begin and end a private key that a test splits,
// and testJSONFile is the name of a JSON evidence file a test writes.
// syntheticMark starts the made-up credentials of a test, which checks that
// no part of one remains.
const (
	syntheticMark = "synthetic-"
	testKeyBegin  = "-----BEGIN PRIVATE KEY-----"
	testKeyEnd    = "-----END PRIVATE KEY-----"
	testJSONFile  = "x.json"
	testXMLFile   = "x.xml"
	testJSONLFile = "x.jsonl"
)

func forEachStructuredCredential(t *testing.T, run func(t *testing.T, c structuredCredentialCase, r *Redactor)) {
	for name, c := range structuredCredentialCases {
		for _, registered := range []bool{false, true} {
			label := name + ", found by its form"
			r := NewRedactor()
			if registered {
				label = name + ", registered"
				r = NewRedactor(c.secret)
			}
			t.Run(label, func(t *testing.T) { run(t, c, r) })
		}
	}
}

// kept reports whether a redacted text still starts with prefix, or for the
// tail of a private key, is redacted from its start.
func (c structuredCredentialCase) kept(text, prefix string) bool {
	if c.fromStart {
		return strings.HasPrefix(text, redacted)
	}
	return strings.HasPrefix(text, prefix)
}

func requireNoSecret(t *testing.T, dir, secret string, r *Redactor) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(data), secret) {
			t.Errorf("%s holds the synthetic credential:\n%s", path, data)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if leaks, err := r.Leaks(dir); err != nil || len(leaks) > 0 {
		t.Errorf("Leaks = %v, %v", leaks, err)
	}
}

// A failure reason that quotes a credential is redacted inside its own string:
// summary.json and junit.xml still decode, the failed verdict, its reason and
// the scenario beside it stay, and the credential is gone. This holds for a
// concluded run and for a checkpoint (#254).
func TestSummaryKeepsItsVerdictWhenAReasonQuotesACredential(t *testing.T) {
	const prefix = "the probe failed: "
	forEachStructuredCredential(t, func(t *testing.T, c structuredCredentialCase, r *Redactor) {
		for _, checkpoint := range []bool{false, true} {
			dir := t.TempDir()
			summary := Summary{RunID: testRunName, Lane: kind, Problems: []string{prefix + c.diagnostic},
				Notes: []string{"a note: " + c.diagnostic},
				Scenarios: []Scenario{
					{ID: s03, Variant: abrupt, Result: Fail, Reason: prefix + c.diagnostic},
					{ID: s07, Result: Blocked, Reason: notProven},
				}}
			var err error
			if checkpoint {
				err = summary.Checkpoint(dir, r, kind, time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC))
			} else {
				err = summary.Write(dir, r)
			}
			if err != nil {
				t.Fatal(err)
			}

			data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
			if err != nil {
				t.Fatal(err)
			}
			var got Summary
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("summary.json does not decode: %v\n%s", err, data)
			}
			if got.Passed || len(got.Scenarios) != 2 || len(got.Problems) != 1 || len(got.Notes) != 1 {
				t.Fatalf("summary.json lost its verdict or an entry:\n%s", data)
			}
			if sc := got.Scenarios[0]; sc.Result != Fail || !c.kept(sc.Reason, prefix) {
				t.Errorf("the failed scenario = %+v, want a fail with its reason", sc)
			}
			if sc := got.Scenarios[1]; sc.Result != Blocked || sc.Reason != notProven {
				t.Errorf("the scenario beside it = %+v, want it unchanged", sc)
			}

			report, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
			if err != nil {
				t.Fatal(err)
			}
			var suite junitSuite
			if err := xml.Unmarshal(report, &suite); err != nil {
				t.Fatalf("junit.xml does not decode: %v\n%s", err, report)
			}
			if suite.Failures < 1 || suite.Errors < 1 || len(suite.Cases) != 3 {
				t.Fatalf("junit.xml lost its verdict or a case:\n%s", report)
			}
			if f := suite.Cases[0].Failure; f == nil || !c.kept(f.Message, prefix) {
				t.Errorf("the failed case = %+v, want a failure with its reason", suite.Cases[0])
			}
			if e := suite.Cases[1].Error; e == nil || !strings.Contains(e.Message, notProven) {
				t.Errorf("the case beside it = %+v, want it unchanged", suite.Cases[1])
			}
			requireNoSecret(t, dir, c.secret, r)
		}
	})
}

// An Event whose message quotes a credential is redacted inside its message:
// the source's file keeps it and the Event beside it, whole and decodable,
// the index counts both and the bytes stored are the bytes of the file, and
// observations.jsonl still decodes line by line (#254).
func TestSnapshotKeepsEverySiblingWhenAnEventQuotesACredential(t *testing.T) {
	const sibling = "row count of table t1 is 3 on the slave, 4 on the master"
	forEachStructuredCredential(t, func(t *testing.T, c structuredCredentialCase, r *Redactor) {
		dir := t.TempDir()
		f := newFakeState()
		message, err := json.Marshal("could not reach the broker: " + c.diagnostic)
		if err != nil {
			t.Fatal(err)
		}
		f.lists[StateEvents] = testStateList(
			`{"metadata":{"name":"mismatch","uid":"mismatch"},"reason":"SQLRowMismatch","message":"`+sibling+`",`+
				`"lastTimestamp":"2026-11-06T09:01:00Z","involvedObject":{"kind":"Pod","name":"ha-1"}}`,
			`{"metadata":{"name":"diag","uid":"diag"},"reason":"ProbeFailed","message":`+string(message)+`,`+
				`"lastTimestamp":"2026-11-06T09:02:00Z","involvedObject":{"kind":"Pod","name":"ha-0"}}`)
		b := NewStateBundle(dir, testLogScenario, r, f, testStatePlan(), DefaultStateLimits(),
			NewLogBudget(1<<30, time.Hour), testStateSince)
		b.Checkpoint(t.Context(), LogsAfterVerdict)

		source := stateSource(t, readStateIndex(t, dir), LogsAfterVerdict, StateEvents)
		if source.Status != LogCollected || source.Stored != 2 || source.File == "" {
			t.Fatalf("the Events source = %+v, want both Events collected", source)
		}
		var stored int64
		for _, s := range b.checkpoint().Sources {
			if s.File == "" {
				continue
			}
			info, err := os.Stat(filepath.Join(dir, s.File))
			if err != nil {
				t.Fatal(err)
			}
			stored += info.Size()
		}
		if stored != b.stored {
			t.Errorf("the index accounts %d bytes, the files hold %d", b.stored, stored)
		}

		data, err := os.ReadFile(filepath.Join(dir, source.File))
		if err != nil {
			t.Fatal(err)
		}
		var file struct {
			Items []stateEvent `json:"items"`
		}
		if err := json.Unmarshal(data, &file); err != nil {
			t.Fatalf("the Events file does not decode: %v\n%s", err, data)
		}
		if len(file.Items) != 2 || file.Items[0].Reason != "SQLRowMismatch" || file.Items[0].Message != sibling ||
			file.Items[1].Reason != "ProbeFailed" ||
			!c.kept(file.Items[1].Message, "could not reach the broker: ") {
			t.Errorf("the Events file lost an Event or its text:\n%s", data)
		}
		readStateObservations(t, dir)
		err = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".json") {
				return err
			}
			if data, err := os.ReadFile(path); err != nil || !json.Valid(data) {
				t.Errorf("%s is not valid JSON: %v\n%s", path, err, data)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoSecret(t, dir, c.secret, r)
	})
}

// The objects of a snapshot are redacted one at a time, and the file that
// holds them is not redacted a second time across them. A Pod whose status
// message ends with a JDBC URL up to its password, as with the empty password
// of dba, does not take the name of the Pod listed after it: that Pod keeps
// its name in the file and in the index, and the bytes stored are the bytes
// counted (#254).
func TestSnapshotKeepsTheNextObjectWhenAnObjectEndsWithACredentialPrefix(t *testing.T) {
	const message = "could not connect with jdbc:cubrid:ha-0:33000:demodb:dba:"
	dir := t.TempDir()
	f := newFakeState()
	f.lists[StatePods] = testStateList(
		`{"metadata":{"name":"`+testMaster+`","uid":"uid-0"},"spec":{"nodeName":"node-a"},`+
			`"status":{"phase":"Pending","message":"`+message+`"}}`,
		`{"metadata":{"name":"`+testSlave+`","uid":"uid-1"},"spec":{"nodeName":"node-b"},"status":{"phase":"Running"}}`)
	b := NewStateBundle(dir, testLogScenario, NewRedactor(), f,
		ClusterStatePlan("system", "ns", "ha", []string{testMaster, testSlave}), DefaultStateLimits(),
		NewLogBudget(1<<30, time.Hour), testStateSince)
	b.Checkpoint(t.Context(), LogsAfterVerdict)

	source := stateSource(t, readStateIndex(t, dir), LogsAfterVerdict, StatePods)
	if source.Status != LogCollected || source.Stored != 2 || len(source.Objects) != 2 {
		t.Fatalf("the Pods source = %+v, want both Pods collected", source)
	}
	data, err := os.ReadFile(filepath.Join(dir, source.File))
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Items []statePod `json:"items"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("the Pods file does not decode: %v\n%s", err, data)
	}
	if len(file.Items) != 2 || file.Items[0].Status.Message != message || file.Items[1].Metadata.Name != testSlave ||
		file.Items[1].Spec.NodeName != "node-b" {
		t.Errorf("the Pods file changed a Pod the index names:\n%s", data)
	}
	checkStoredBytes(t, dir, b)
}

// A raw log, and a file named .json that does not hold JSON, keep the
// conservative redaction of a part of a private key: everything from a begin
// marker without its end, or up to an end marker without its begin, is gone.
func TestWriteFileKeepsTheRawRedactionOfAPartialKey(t *testing.T) {
	for _, rel := range []string{"pod.log", "broken.json", "broken.xml"} {
		for _, text := range []string{
			"before\n-----BEGIN PRIVATE KEY-----\nSYNTHETICPARTIALBODY9\nnext line SYNTHETICPARTIALLINE9\n",
			"SYNTHETICPARTIALBODY9\nnext line SYNTHETICPARTIALLINE9\n-----END PRIVATE KEY-----\nafter\n",
		} {
			dir := t.TempDir()
			if err := NewRedactor().WriteFile(dir, rel, []byte(text)); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(dir, rel))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(data), "SYNTHETICPARTIAL") {
				t.Errorf("%s keeps a part of the key:\n%s", rel, data)
			}
		}
	}
}

// A member named like a credential has its value replaced whole, also when it
// is a number, so that the document stays JSON. An object or array under such
// a name is kept and redacted inside.
func TestWriteFileRedactsCredentialMembersOfJSON(t *testing.T) {
	dir := t.TempDir()
	in := `{"password":"synthetic-member-10","dbPassword":12345678,"token":{"note":"password=synthetic-member-11"},` +
		`"passwordFile":"/etc/x","secret":"","list":["Bearer synthetic-member-12"]}` + "\n"
	if err := NewRedactor().WriteFile(dir, testJSONFile, []byte(in)); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, testJSONFile))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("x.json does not decode: %v\n%s", err, data)
	}
	for _, secret := range []string{"synthetic-member", "12345678"} {
		if strings.Contains(string(data), secret) {
			t.Errorf("x.json holds %q:\n%s", secret, data)
		}
	}
	if got["passwordFile"] != "/etc/x" || got["secret"] != "" || got["password"] != redacted {
		t.Errorf("x.json = %s", data)
	}
}

// splitSecret is a synthetic credential that a string after its prefix holds.
const splitSecret = "SYNTHETICSPLITKEYLINE1"

// splitKeyLines is a synthetic private key laid out one line per string or
// element, as a structured log or a list of lines may hold it.
var splitKeyLines = []string{"-----BEGIN PRIVATE KEY-----", "SYNTHETICSPLITKEYLINE1aaaaaaaaaaaaaaaaaaaa",
	"SYNTHETICSPLITKEYLINE2bbbbbbbbbbbbbbbbbbbb", "SYNTHETICSPLITKEYLINE3", testKeyEnd}

// A private key split over sibling strings or elements loses every line
// between its markers, also when one marker was cut off, as the redaction of
// the raw text did. A credential whose name or prefix ends one string and
// whose value is the next string loses that value. The document still
// decodes, and the failed verdict and the facts beside the key stay.
func TestWriteFileRedactsACredentialSplitOverSiblingStrings(t *testing.T) {
	const verdict, fact = "fail", "row count of table t1 is 3 on the slave, 4 on the master"
	layouts := map[string][]string{
		"a whole key":                      splitKeyLines,
		"a key whose end marker was cut":   splitKeyLines[:4],
		"a key whose begin marker was cut": splitKeyLines[1:],
		"a key with its first line beside its begin marker": {
			"-----BEGIN PRIVATE KEY-----\nSYNTHETICSPLITKEYLINE1aaaaaaaaaaaaaaaaaaaa",
			"SYNTHETICSPLITKEYLINE2bbbbbbbbbbbbbbbbbbbb", "SYNTHETICSPLITKEYLINE3\n-----END PRIVATE KEY-----"},
		"a curl command whose password is the next string": {"curl -sf -u admin:", splitSecret},
		"a JDBC URL whose password is the next string": {
			"jdbc:cubrid:db-host:33000:demodb:dba:", splitSecret},
		"a bearer header whose token is the next string": {"Authorization: Bearer ", splitSecret},
	}
	for name, lines := range layouts {
		t.Run(name+" in JSON", func(t *testing.T) {
			lineJSON, err := json.Marshal(lines)
			if err != nil {
				t.Fatal(err)
			}
			objects := make([]string, len(lines))
			for i, l := range lines {
				quoted, _ := json.Marshal(l)
				objects[i] = `{"line":` + string(quoted) + `}`
			}
			in := `{"result":"` + verdict + `","lines":` + string(lineJSON) + `,"objects":[` +
				strings.Join(objects, ",") + `],"fact":"` + fact + `"}` + "\n"
			dir := t.TempDir()
			if err := NewRedactor().WriteFile(dir, testJSONFile, []byte(in)); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(dir, testJSONFile))
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				Result  string              `json:"result"`
				Lines   []string            `json:"lines"`
				Objects []map[string]string `json:"objects"`
				Fact    string              `json:"fact"`
			}
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("x.json does not decode: %v\n%s", err, data)
			}
			if got.Result != verdict || got.Fact != fact || len(got.Lines) != len(lines) ||
				len(got.Objects) != len(lines) {
				t.Errorf("x.json lost the verdict, a fact or an element:\n%s", data)
			}
			if strings.Contains(string(data), "SYNTHETICSPLIT") {
				t.Errorf("x.json keeps a part of the credential:\n%s", data)
			}
		})
		t.Run(name+" in XML", func(t *testing.T) {
			var b strings.Builder
			b.WriteString(xml.Header + `<run result="` + verdict + `">` + "\n")
			for _, l := range lines {
				b.WriteString("  <line>")
				_ = xml.EscapeText(&b, []byte(l))
				b.WriteString("</line>\n")
			}
			b.WriteString("  <fact>" + fact + "</fact>\n</run>\n")
			dir := t.TempDir()
			if err := NewRedactor().WriteFile(dir, testXMLFile, []byte(b.String())); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(dir, testXMLFile))
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				Result string   `xml:"result,attr"`
				Lines  []string `xml:"line"`
				Fact   string   `xml:"fact"`
			}
			if err := xml.Unmarshal(data, &got); err != nil {
				t.Fatalf("x.xml does not decode: %v\n%s", err, data)
			}
			if got.Result != verdict || got.Fact != fact || len(got.Lines) != len(lines) {
				t.Errorf("x.xml lost the verdict, a fact or an element:\n%s", data)
			}
			if strings.Contains(string(data), "SYNTHETICSPLIT") {
				t.Errorf("x.xml keeps a part of the credential:\n%s", data)
			}
		})
	}
}

// slaveRowCount is a failure reason that holds no credential.
const slaveRowCount = "row count of table t1 is 3 on the slave"

// A registered credential that a JSON document holds as a number, under a
// member that is not named like a credential, is replaced as the redaction
// of the raw text replaced it: the number becomes the string "[REDACTED]",
// so that the document stays JSON and the credential does not reach the file
// (#254). A number that holds no credential, and the literals, stay.
func TestWriteFileRedactsARegisteredCredentialWrittenAsANumber(t *testing.T) {
	const secret = numberSecret
	for rel, in := range map[string]string{
		"member.json": `{"pin":` + secret + `,"count":3,"ready":true,"note":null}` + "\n",
		"array.json":  `{"pins":[1,` + secret + `,-2.5e3],"count":3,"ready":true,"note":null}` + "\n",
		"lines.jsonl": `{"pin":` + secret + `,"count":3,"ready":true,"note":null}` + "\n" + secret + "\n",
	} {
		t.Run(rel, func(t *testing.T) {
			dir := t.TempDir()
			r := NewRedactor(secret)
			if err := r.WriteFile(dir, rel, []byte(in)); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(dir, rel))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(data), secret) {
				t.Errorf("%s holds the credential:\n%s", rel, data)
			}
			dec := json.NewDecoder(strings.NewReader(string(data)))
			var first map[string]any
			if err := dec.Decode(&first); err != nil {
				t.Fatalf("%s does not decode: %v\n%s", rel, err, data)
			}
			if first["count"] != 3.0 || first["ready"] != true || first["note"] != nil {
				t.Errorf("%s changed a value that holds no credential:\n%s", rel, data)
			}
			if leaks, err := r.Leaks(dir); err != nil || len(leaks) != 0 {
				t.Errorf("Leaks = %v, %v", leaks, err)
			}
		})
	}
}

// An XML attribute named like a credential has its value replaced whole, as
// a JSON member of that name has, and the text of a directive or of a
// processing instruction is redacted like any other text. The document still
// decodes, and an attribute that holds no credential stays (#254).
func TestWriteFileRedactsCredentialAttributesAndDirectivesOfXML(t *testing.T) {
	in := xml.Header +
		`<!DOCTYPE run [<!ENTITY e "password=synthetic-directive-13">]>` + "\n" +
		`<?probe token=synthetic-procinst-14?>` + "\n" +
		`<run result="fail">` + "\n" +
		`  <db host="ha-0" password="synthetic-attribute-15" dbPassword="synthetic-attribute-16"` +
		` passwordFile="/etc/x"/>` + "\n" +
		`  <fact>` + slaveRowCount + `</fact>` + "\n" +
		`</run>` + "\n"
	dir := t.TempDir()
	if err := NewRedactor().WriteFile(dir, testXMLFile, []byte(in)); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, testXMLFile))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), syntheticMark) {
		t.Errorf("x.xml keeps a credential:\n%s", data)
	}
	var got struct {
		Result string `xml:"result,attr"`
		DB     struct {
			Host         string `xml:"host,attr"`
			Password     string `xml:"password,attr"`
			PasswordFile string `xml:"passwordFile,attr"`
		} `xml:"db"`
		Fact string `xml:"fact"`
	}
	if err := xml.Unmarshal(data, &got); err != nil {
		t.Fatalf("x.xml does not decode: %v\n%s", err, data)
	}
	if got.Result != "fail" || got.DB.Host != "ha-0" || got.DB.PasswordFile != "/etc/x" ||
		got.DB.Password != redacted || got.Fact != slaveRowCount {
		t.Errorf("x.xml = %s", data)
	}
}

// A failure reason that ends with the start of a credential, such as
// "password=" or "token:", does not take the next scenario's id or verdict:
// the scenarios are siblings in one array of summary.json, and each object is
// a record of its own. The reason is still redacted, and the next scenario
// keeps its id, result and reason in summary.json and junit.xml (#254).
func TestSummaryKeepsTheNextScenarioWhenAReasonEndsWithACredentialPrefix(t *testing.T) {
	for _, ending := range []string{"password=", "token:", "Authorization: Bearer ", "curl -sf -u admin:",
		"jdbc:cubrid:ha-0:33000:demodb:dba:"} {
		t.Run(ending, func(t *testing.T) {
			dir := t.TempDir()
			summary := Summary{RunID: testRunName, Lane: kind, Scenarios: []Scenario{
				{ID: s03, Variant: abrupt, Result: Fail, Reason: "the probe failed with " + ending},
				{ID: s07, Result: Fail, Reason: slaveRowCount},
				{ID: s06, Result: Blocked, Reason: notProven},
			}}
			if err := summary.Write(dir, NewRedactor()); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
			if err != nil {
				t.Fatal(err)
			}
			var got Summary
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("summary.json does not decode: %v\n%s", err, data)
			}
			if len(got.Scenarios) != 3 {
				t.Fatalf("summary.json lost a scenario:\n%s", data)
			}
			if sc := got.Scenarios[1]; sc.ID != s07 || sc.Result != Fail ||
				sc.Reason != slaveRowCount {
				t.Errorf("the next scenario = %+v, want it unchanged\n%s", sc, data)
			}
			if sc := got.Scenarios[2]; sc.ID != s06 || sc.Result != Blocked || sc.Reason != notProven {
				t.Errorf("the last scenario = %+v, want it unchanged\n%s", sc, data)
			}
			report, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
			if err != nil {
				t.Fatal(err)
			}
			var suite junitSuite
			if err := xml.Unmarshal(report, &suite); err != nil {
				t.Fatalf("junit.xml does not decode: %v\n%s", err, report)
			}
			if len(suite.Cases) != 3 || !strings.Contains(suite.Cases[1].Name, s07) ||
				suite.Cases[1].Failure == nil ||
				!strings.Contains(suite.Cases[1].Failure.Message, "row count of table t1") {
				t.Errorf("junit.xml changed the next case:\n%s", report)
			}
		})
	}
}

// Values run together without a separator, such as 1"x y", decode as two
// values but are not a JSON or JSONL file; writing them must fall back to the
// raw redaction instead of reading past the end of the text.
func TestWriteFileRedactsValuesRunTogetherAsRawText(t *testing.T) {
	r := NewRedactor("s3cr3t-value")
	for _, rel := range []string{"run.json", "run.jsonl"} {
		dir := t.TempDir()
		if err := r.WriteFile(dir, rel, []byte(`1"x y"`)); err != nil {
			t.Fatalf("%s: %v", rel, err)
		}
		data, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != `1"x y"` {
			t.Errorf("%s: the raw redaction changed text without a credential: %q", rel, data)
		}
	}
}

// Each line of a JSONL file is a record of its own: a line that ends with a
// credential prefix must not take the next line with it.
func TestWriteFileKeepsTheNextJSONLRecordAfterACredentialPrefix(t *testing.T) {
	dir := t.TempDir()
	r := NewRedactor("s3cr3t-value")
	if err := r.WriteFile(dir, "lines.jsonl", []byte("\"Authorization: Bearer \"\n\"healthy\"\n")); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "lines.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"healthy"`) {
		t.Errorf("the second record was redacted: %s", data)
	}
}

// A blank string between the begin marker of a private key and its body does
// not end the key: the body is still removed.
func TestWriteFileRedactsAKeyBodyAfterABlankSibling(t *testing.T) {
	const body = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7"
	dir := t.TempDir()
	r := NewRedactor("s3cr3t-value")
	doc := `["-----BEGIN PRIVATE KEY-----","","` + body + `","a verdict"]`
	if err := r.WriteFile(dir, "key.json", []byte(doc)); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "key.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), body) {
		t.Errorf("the key body was kept: %s", data)
	}
	var got []string
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("key.json does not decode: %v\n%s", err, data)
	}
	if len(got) != 4 || got[1] != "" || got[3] != "a verdict" {
		t.Errorf("the blank string or the verdict changed: %q", got)
	}
}

// An XML document that binds a namespace prefix keeps the namespace of each
// element and attribute when it is redacted: the root, its child, a child in
// the default namespace and a prefixed attribute decode with the same
// expanded names as before (#254).
func TestWriteFileKeepsTheNamespacesOfXML(t *testing.T) {
	in := `<p:report xmlns:p="urn:evidence" xmlns="urn:default">` +
		`<case p:id="c1"/><p:fact>` + slaveRowCount + `</p:fact></p:report>`
	dir := t.TempDir()
	if err := NewRedactor().WriteFile(dir, testXMLFile, []byte(in)); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, testXMLFile))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := xmlExpandedNames(t, data), xmlExpandedNames(t, []byte(in)); !slices.Equal(got, want) {
		t.Errorf("x.xml decodes to %q, want %q:\n%s", got, want, data)
	}
}

// A registered value that is the body of a JSON escape, such as u003c of the
// escape json.Marshal writes for <, cannot be removed from an Event whose
// message holds < without breaking the escape. That Event is left out, and
// the source is reported truncated, with that reason: the newer Event that
// holds no such value is still stored, in a file that decodes, and the bytes
// of the files are counted. A step whose detail holds <, as the observation
// of that Event does, is likewise left out of observations.jsonl and counted
// as dropped, and the file stays JSON Lines.
func TestSnapshotNeverStoresInvalidJSONForASecretThatIsAnEscapeBody(t *testing.T) {
	dir := t.TempDir()
	f := newFakeState()
	f.lists[StateEvents] = testStateList(
		ltEvent("2026-11-06T09:01:00Z"),
		testEvent("newer", "Started", 1, "2026-11-06T09:02:00Z", "2026-11-06T09:02:00Z"))
	b := NewStateBundle(dir, testLogScenario, NewRedactor(escapeBody), f, testStatePlan(), DefaultStateLimits(),
		NewLogBudget(1<<30, time.Hour), testStateSince)
	b.Mark("fault_step", ltMessage)
	b.Checkpoint(t.Context(), LogsAfterVerdict)

	observations, err := os.ReadFile(filepath.Join(dir, b.rel(stateObservationsName)))
	if err != nil {
		t.Fatal(err)
	}
	if !validJSONLines(observations) || strings.Contains(string(observations), ltMessage) ||
		b.index.DroppedObservations != 2 {
		t.Errorf("observations.jsonl holds a broken line or counts %d dropped, want the Event and the step:\n%s",
			b.index.DroppedObservations, observations)
	}

	source := eventsSource(b)
	_, marked := b.events[ltUID]
	_, newerMarked := b.events["newer"]
	if source.Status != LogTruncated || source.Stored != 1 || marked || !newerMarked ||
		!strings.Contains(source.Reason, invalidJSONReason) {
		t.Fatalf("the Events source = %+v, marked %v and %v; want truncated to the newer Event, with the reason",
			source, marked, newerMarked)
	}
	data, err := os.ReadFile(filepath.Join(dir, source.File))
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(data) || !strings.Contains(string(data), `"newer"`) || strings.Contains(string(data), ltMessage) {
		t.Errorf("the Events file does not decode, or holds the wrong Events:\n%s", data)
	}
	checkStoredBytes(t, dir, b)
}

// writeRedacted stores in through WriteFile under rel and returns what the
// file holds.
func writeRedacted(t *testing.T, r *Redactor, rel, in string) string {
	t.Helper()
	dir := t.TempDir()
	if err := r.WriteFile(dir, rel, []byte(in)); err != nil {
		t.Fatalf("%s: %v", rel, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, rel))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// xmlExpandedNames lists the expanded names of the elements and attributes
// of an XML document, and the value of each attribute that is not a
// namespace declaration.
func xmlExpandedNames(t *testing.T, data []byte) []string {
	t.Helper()
	var got []string
	dec := xml.NewDecoder(bytes.NewReader(data))
	for {
		token, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			t.Fatalf("%v\n%s", err, data)
		}
		if start, ok := token.(xml.StartElement); ok {
			got = append(got, start.Name.Space+" "+start.Name.Local)
			for _, a := range start.Attr {
				if a.Name.Space != "xmlns" && a.Name.Local != "xmlns" {
					got = append(got, "@"+a.Name.Space+" "+a.Name.Local+"="+a.Value)
				}
			}
		}
	}
}

// The members of a JSON object are fields of their own: a message that ends
// with the start of a credential, such as a JDBC URL up to the password of
// dba, does not take the timestamp, the object or the number that follow it
// in the same object, so that a typed reader still decodes the Event (#254).
// Strings of one array, and the same member of the next object, still do,
// also when other members come between them.
func TestWriteFileKeepsTheOtherMembersOfAnObjectAfterACredentialPrefix(t *testing.T) {
	const message = "could not connect with jdbc:cubrid:ha-0:33000:demodb:dba:"
	in := `{"message":"` + message + `","firstTimestamp":"2026-11-06T09:00:00Z",` +
		`"involvedObject":{"kind":"Pod","name":"ha-0"},"note":"row count 3","count":3}` + "\n"
	data := writeRedacted(t, NewRedactor(), "event.json", in)
	var got struct {
		Message        string    `json:"message"`
		FirstTimestamp time.Time `json:"firstTimestamp"`
		InvolvedObject struct {
			Kind string `json:"kind"`
			Name string `json:"name"`
		} `json:"involvedObject"`
		Note  string `json:"note"`
		Count int    `json:"count"`
	}
	if err := json.Unmarshal([]byte(data), &got); err != nil {
		t.Fatalf("event.json does not decode as an Event: %v\n%s", err, data)
	}
	if got.Message != message || got.FirstTimestamp.IsZero() || got.InvolvedObject.Kind != "Pod" ||
		got.InvolvedObject.Name != "ha-0" || got.Note != "row count 3" || got.Count != 3 {
		t.Errorf("event.json changed a member after the message:\n%s", data)
	}

	const secret = "synthetic-next-record-password"
	in = `[{"line":"curl -sf -u admin:","level":"info","n":1},{"line":"` + secret + `","level":"info"}]`
	data = writeRedacted(t, NewRedactor(), "lines.json", in)
	var lines []map[string]any
	if err := json.Unmarshal([]byte(data), &lines); err != nil {
		t.Fatalf("lines.json does not decode: %v\n%s", err, data)
	}
	if strings.Contains(data, secret) || len(lines) != 2 || lines[0]["level"] != "info" || lines[0]["n"] != 1.0 ||
		lines[1]["level"] != "info" {
		t.Errorf("lines.json kept the password of the next record or changed another member:\n%s", data)
	}
}

// A private key laid out over sibling strings or elements loses every string
// between its begin and end markers, also a line that a log prefix, an
// indent or a timestamp starts, and a blank string between its body and its
// end marker. A key whose end marker was cut off keeps its span open over the
// Proc-Type and DEK-Info headers of an encrypted key and over a blank string.
// The strings outside the key stay, and the document still decodes.
func TestWriteFileRedactsEveryLineOfAKeyBetweenItsMarkers(t *testing.T) {
	const (
		verdict  = "a verdict of fail"
		rsaBegin = "-----BEGIN RSA PRIVATE KEY-----"
		headers  = "Proc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,0123456789ABCDEF0123456789ABCDEF"
	)
	layouts := map[string][]string{
		"a key whose lines carry a timestamp or an indent": {verdict, "-----BEGIN PRIVATE KEY-----",
			"2026-12-19T10:00:00Z SYNTHETICPREFIXEDKEYLINE1", "    SYNTHETICPREFIXEDKEYLINE2",
			"I1219 10:00:00.000 key.go:1] SYNTHETICPREFIXEDKEYLINE3", testKeyEnd, verdict},
		"an encrypted key whose end marker was cut off": {verdict, rsaBegin,
			"Proc-Type: 4,ENCRYPTED", "DEK-Info: AES-128-CBC,0123456789ABCDEF0123456789ABCDEF", "",
			"SYNTHETICENCRYPTEDKEYBODY1", verdict},
		"an encrypted key whose two header lines are one string": {verdict, rsaBegin, headers,
			"SYNTHETICENCRYPTEDKEYBODY2", verdict},
		"an encrypted key whose header lines and body start are one string": {verdict, rsaBegin,
			headers + "\n\nSYNTHETICHEADEDKEYBODY3", "SYNTHETICENCRYPTEDKEYBODY4", verdict},
		"a key body separated from its end marker by a blank string": {verdict,
			"SYNTHETICBLANKSEPARATEDKEYBODY1", "", testKeyEnd, verdict},
	}
	for name, lines := range layouts {
		t.Run(name+" in JSON", func(t *testing.T) {
			doc, err := json.Marshal(map[string]any{"lines": lines})
			if err != nil {
				t.Fatal(err)
			}
			data := writeRedacted(t, NewRedactor(), testJSONFile, string(doc)+"\n")
			var got struct {
				Lines []string `json:"lines"`
			}
			if err := json.Unmarshal([]byte(data), &got); err != nil {
				t.Fatalf("x.json does not decode: %v\n%s", err, data)
			}
			if strings.Contains(data, "SYNTHETIC") {
				t.Errorf("x.json keeps a part of the key:\n%s", data)
			}
			if len(got.Lines) != len(lines) || got.Lines[0] != verdict || got.Lines[len(lines)-1] != verdict {
				t.Errorf("x.json lost a string outside the key:\n%s", data)
			}
		})
		t.Run(name+" in XML", func(t *testing.T) {
			var b strings.Builder
			b.WriteString("<run>")
			for _, l := range lines {
				b.WriteString("<line>")
				_ = xml.EscapeText(&b, []byte(l))
				b.WriteString("</line>")
			}
			b.WriteString("</run>\n")
			data := writeRedacted(t, NewRedactor(), testXMLFile, b.String())
			var got struct {
				Lines []string `xml:"line"`
			}
			if err := xml.Unmarshal([]byte(data), &got); err != nil {
				t.Fatalf("x.xml does not decode: %v\n%s", err, data)
			}
			if strings.Contains(data, "SYNTHETIC") {
				t.Errorf("x.xml keeps a part of the key:\n%s", data)
			}
			if len(got.Lines) != len(lines) || got.Lines[0] != verdict || got.Lines[len(lines)-1] != verdict {
				t.Errorf("x.xml lost a string outside the key:\n%s", data)
			}
		})
	}
}

// A URL whose user and colon end one string, and whose password and @ start
// the next, loses that password, as the redaction of the raw text removed it.
func TestWriteFileRedactsAURLPasswordInTheNextString(t *testing.T) {
	const secret = "synthetic-url-password"
	for rel, in := range map[string]string{
		testJSONFile: `["https://user:","` + secret + `@db-host:8443","row count 3"]`,
		testXMLFile:  `<run><line>https://user:</line><line>` + secret + `@db-host:8443</line></run>`,
	} {
		data := writeRedacted(t, NewRedactor(), rel, in)
		if strings.Contains(data, secret) {
			t.Errorf("%s keeps the password:\n%s", rel, data)
		}
	}
}

// A curl command that a backslash continues on the next line, and whose -u
// user: ends its string, takes the next string as its password, as the
// redaction of the string itself would take a password after the colon.
func TestWriteFileRedactsThePasswordAfterAContinuedCurlCommand(t *testing.T) {
	const secret = "synthetic-continued-next"
	for rel, in := range map[string]string{
		testJSONFile: `["curl -sf \\\n  -u admin:","` + secret + `","` + slaveRowCount + `"]`,
		testXMLFile: "<run><line>curl -sf \\\n  -u admin:</line><line>" + secret + "</line><line>" +
			slaveRowCount + "</line></run>",
	} {
		data := writeRedacted(t, NewRedactor(), rel, in)
		if strings.Contains(data, secret) || !strings.Contains(data, slaveRowCount) {
			t.Errorf("%s keeps the password or lost the line after it:\n%s", rel, data)
		}
	}
}

// A number after a string that ends with the start of a credential, as an
// unquoted password of a curl command may be, is that credential: it becomes
// the string "[REDACTED]", and the diagnostic after it stays.
func TestWriteFileRedactsANumberThatContinuesACredential(t *testing.T) {
	const secret = numberSecret
	data := writeRedacted(t, NewRedactor(), testJSONFile, `["curl -u admin:",`+secret+`,"row mismatch"]`)
	var got []any
	if err := json.Unmarshal([]byte(data), &got); err != nil {
		t.Fatalf("x.json does not decode: %v\n%s", err, data)
	}
	if strings.Contains(data, secret) {
		t.Errorf("x.json keeps the numeric password:\n%s", data)
	}
	if len(got) != 3 || got[1] != redacted || got[2] != "row mismatch" {
		t.Errorf("x.json = %s, want the number redacted and the diagnostic kept", data)
	}
}

// A credential whose separator or value crosses the boundary of a CDATA
// section is one text: the parts are redacted together, as the decoded
// element holds them, and the element beside it stays.
func TestWriteFileRedactsACredentialAcrossACDATABoundary(t *testing.T) {
	for name, reason := range map[string]string{
		"the separator in the CDATA section":   `Authorization: Bearer<![CDATA[ synthetic-cdata-token]]>`,
		"the value split by the CDATA section": `curl -u admin:synthetic<![CDATA[-cdata-token]]> -sf`,
	} {
		t.Run(name, func(t *testing.T) {
			in := `<run><reason>` + reason + `</reason><fact>` + slaveRowCount + `</fact></run>`
			data := writeRedacted(t, NewRedactor(), testXMLFile, in)
			if strings.Contains(data, "cdata-token") {
				t.Errorf("x.xml keeps the credential:\n%s", data)
			}
			var got struct {
				Fact string `xml:"fact"`
			}
			if err := xml.Unmarshal([]byte(data), &got); err != nil || got.Fact != slaveRowCount {
				t.Errorf("x.xml lost the fact beside it: %v\n%s", err, data)
			}
		})
	}
}

// A credential in an entity value of a DOCTYPE is redacted inside its quotes:
// the redaction does not take the quote, the bracket or the > that close the
// declaration, so the document still decodes.
func TestWriteFileKeepsTheDoctypeOfXMLWhenAnEntityHoldsACredential(t *testing.T) {
	for name, value := range map[string]string{
		"a curl command": "curl -u admin:synthetic-entity-password",
		"a JDBC URL":     "jdbc:cubrid:db-host:33000:demodb:dba:synthetic-entity-password",
	} {
		t.Run(name, func(t *testing.T) {
			in := xml.Header + `<!DOCTYPE run [<!ENTITY e "` + value + `">]>` + "\n" +
				`<run result="fail"><fact>` + slaveRowCount + `</fact></run>` + "\n"
			data := writeRedacted(t, NewRedactor(), testXMLFile, in)
			if strings.Contains(data, "synthetic-entity-password") {
				t.Errorf("x.xml keeps the credential:\n%s", data)
			}
			var got struct {
				Result string `xml:"result,attr"`
				Fact   string `xml:"fact"`
			}
			if err := xml.Unmarshal([]byte(data), &got); err != nil || got.Result != "fail" ||
				got.Fact != slaveRowCount {
				t.Errorf("x.xml no longer decodes to its verdict: %v\n%s", err, data)
			}
		})
	}
}

// When a registered value survives the structured redaction, in a place it
// does not redact such as an element name, the further redaction starts from
// the structured result and not from the input: a value the structured
// redaction already removed, written there as a character reference, does
// not come back. If the further redaction breaks a document that was well
// formed, WriteFile reports it and stores nothing.
func TestWriteFileNeverRestoresARemovedValueWhenARegisteredValueRemains(t *testing.T) {
	dir := t.TempDir()
	err := NewRedactor("test", "ABCD").WriteFile(dir, testXMLFile, []byte(`<testsuite><x>&#65;BCD</x></testsuite>`))
	data, readErr := os.ReadFile(filepath.Join(dir, testXMLFile))
	switch {
	case err != nil && !errors.Is(readErr, fs.ErrNotExist):
		t.Errorf("WriteFile failed with %v, but stored x.xml:\n%s", err, data)
	case err == nil && strings.Contains(string(data), "&#65;BCD"):
		t.Errorf("x.xml holds the removed value again:\n%s", data)
	}
}

// A .json or .jsonl file that was valid before the redaction is never stored
// invalid with a nil error: when only the raw redaction removes a registered
// value, as one that is the body of the escape \u003c, and that breaks the
// document, WriteFile reports it and stores nothing. A file that was not
// valid keeps the raw redaction and is stored.
func TestWriteFileNeverStoresInvalidJSONThatWasValid(t *testing.T) {
	r := NewRedactor(escapeBody)
	for rel, in := range map[string]string{
		testJSONFile:  `{"reason":"row count 3 \u003c 4"}` + "\n",
		testJSONLFile: `{"reason":"healthy"}` + "\n" + `{"reason":"row count 3 \u003c 4"}` + "\n",
	} {
		dir := t.TempDir()
		err := r.WriteFile(dir, rel, []byte(in))
		data, readErr := os.ReadFile(filepath.Join(dir, rel))
		switch {
		case err != nil && !errors.Is(readErr, fs.ErrNotExist):
			t.Errorf("%s: WriteFile failed with %v, but stored the file:\n%s", rel, err, data)
		case err == nil && !testValidJSONFile(rel, data):
			t.Errorf("%s: WriteFile stored invalid JSON without an error:\n%s", rel, data)
		}
	}
	data := writeRedacted(t, r, "broken.json", `{"reason": password=synthetic-broken`)
	if strings.Contains(data, "synthetic-broken") {
		t.Errorf("broken.json keeps the credential: %s", data)
	}
}

// A .json file holds one JSON value, and each line of a .jsonl file one
// value or nothing. Two values separated by a space are neither: the file is
// redacted as raw text, where the begin marker of a private key takes the
// rest of the text, not a string at a time, where it would take only the
// strings that look like a key.
func TestWriteFileRedactsSeveralValuesOfOneFileOrLineAsRawText(t *testing.T) {
	const values = `"-----BEGIN PRIVATE KEY-----" "SYNTHETIC TWO VALUES"`
	for rel, in := range map[string]string{
		testJSONFile:  values + "\n",
		testJSONLFile: `"healthy"` + "\n" + values + "\n",
	} {
		data := writeRedacted(t, NewRedactor(), rel, in)
		if strings.Contains(data, "SYNTHETIC") {
			t.Errorf("%s was redacted a string at a time:\n%s", rel, data)
		}
	}
	for rel, in := range map[string]string{
		"one.json":  `{"a": 1}` + "\n",
		"two.jsonl": `{"a": 1}` + "\r\n\n" + `"b"` + "\n",
	} {
		if data := writeRedacted(t, NewRedactor(), rel, in); data != in {
			t.Errorf("%s changed without a credential: %q", rel, data)
		}
	}
}

// A namespace declaration whose prefix is named like a credential, such as
// xmlns:token, is no credential: its URI stays, and every element keeps its
// expanded name. A registered value in a declaration is still removed.
func TestWriteFileKeepsANamespaceDeclarationNamedLikeACredential(t *testing.T) {
	in := `<token:report xmlns:token="urn:evidence" xmlns:password="urn:other">` +
		`<token:fact password:kind="row">` + slaveRowCount + `</token:fact></token:report>`
	data := writeRedacted(t, NewRedactor(), testXMLFile, in)
	if got, want := xmlExpandedNames(t, []byte(data)), xmlExpandedNames(t, []byte(in)); !slices.Equal(got, want) {
		t.Errorf("x.xml decodes to %q, want %q:\n%s", got, want, data)
	}
	const secret = "synthetic-namespace-secret"
	data = writeRedacted(t, NewRedactor(secret), "y.xml", `<p:report xmlns:p="urn:`+secret+`"/>`)
	if strings.Contains(data, secret) {
		t.Errorf("y.xml keeps the registered value:\n%s", data)
	}
}

// testValidJSONFile reports whether data is one JSON value for a .json file,
// or one value or nothing on each line for a .jsonl file.
func testValidJSONFile(rel string, data []byte) bool {
	if filepath.Ext(rel) == ".json" {
		return json.Valid(data)
	}
	for line := range bytes.Lines(data) {
		if len(bytes.TrimSpace(line)) > 0 && !json.Valid(line) {
			return false
		}
	}
	return true
}

// A URL whose user and colon end one string loses only the password of the
// next string: the host after the @ stays, so the diagnostic still names the
// destination.
func TestWriteFileKeepsTheHostOfAURLSplitOverStrings(t *testing.T) {
	for rel, in := range map[string]string{
		testJSONFile: `["https://user:","synthetic-url-password@db-host:8443","row count 3"]`,
		testXMLFile:  `<run><line>https://user:</line><line>synthetic-url-password@db-host:8443</line></run>`,
	} {
		data := writeRedacted(t, NewRedactor(), rel, in)
		if strings.Contains(data, "synthetic-url-password") || !strings.Contains(data, redacted+"@db-host:8443") {
			t.Errorf("%s did not replace only the password:\n%s", rel, data)
		}
	}
}

// Each line of a JSON Lines file is a record of its own: the markers of a
// private key on two lines do not take the lines between them, which are
// other records, such as a status or a count.
func TestWriteFileKeepsTheJSONLRecordsBetweenTwoKeyMarkers(t *testing.T) {
	in := `"` + testKeyBegin + `"` + "\n" + `{"status":"healthy","count":3}` + "\n" +
		`"` + testKeyEnd + `"` + "\n"
	data := writeRedacted(t, NewRedactor(), testJSONLFile, in)
	if !strings.Contains(data, `{"status":"healthy","count":3}`) {
		t.Errorf("x.jsonl changed a record between the markers:\n%s", data)
	}
}

// A namespace declaration is never taken as the continuation of a credential
// prefix in another attribute of its element: its URI stays, and every name
// keeps its namespace.
func TestWriteFileKeepsANamespaceDeclarationAfterACredentialPrefix(t *testing.T) {
	for _, in := range []string{
		`<p:report note="Authorization: Bearer " xmlns:p="urn:evidence"><p:fact>` + slaveRowCount + `</p:fact></p:report>`,
		`<report note="Authorization: Bearer " xmlns="urn:evidence"><fact>` + slaveRowCount + `</fact></report>`,
	} {
		data := writeRedacted(t, NewRedactor(), testXMLFile, in)
		if got, want := xmlExpandedNames(t, []byte(data)), xmlExpandedNames(t, []byte(in)); !slices.Equal(got, want) {
			t.Errorf("x.xml decodes to %q, want %q:\n%s", got, want, data)
		}
	}
}

// A registered value that is a whole XML document is not stored as a file
// that a reader cannot decode, such as the bare text "[REDACTED]": a valid
// document must keep one root element, or WriteFile stores nothing and says
// why. A file that was not a document keeps the raw redaction.
func TestWriteFileNeverStoresAnXMLDocumentWithoutItsRoot(t *testing.T) {
	const doc = "<r></r>"
	dir := t.TempDir()
	err := NewRedactor(doc).WriteFile(dir, testXMLFile, []byte(doc))
	data, readErr := os.ReadFile(filepath.Join(dir, testXMLFile))
	switch {
	case err == nil:
		t.Errorf("WriteFile stored x.xml without its root element: %q", data)
	case !errors.Is(readErr, fs.ErrNotExist):
		t.Errorf("WriteFile failed with %v, but stored x.xml: %q", err, data)
	}
	for _, in := range []string{"", "text only", "<a/><b/>"} {
		if validStructured(testXMLFile, []byte(in)) {
			t.Errorf("validStructured(%q) = true, want false for a text without one root element", in)
		}
	}
	for _, in := range []string{"<a/>", xml.Header + "<!-- c -->\n<a>x</a>\n<?pi y?>\n"} {
		if !validStructured(testXMLFile, []byte(in)) {
			t.Errorf("validStructured(%q) = false, want true", in)
		}
	}
}

// writeObjects reports the size of what it stored: nothing when the file
// could not be stored, as when its path is a directory, or when its
// redaction makes it longer than the room its objects were selected for.
func TestWriteObjectsCountsNothingWhenTheWriteFails(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, testJSONFile), 0o750); err != nil {
		t.Fatal(err)
	}
	n, err := NewRedactor().writeObjects(dir, testJSONFile, []byte(`{"a":"b"}`+"\n"), 1<<20)
	if err == nil || n != 0 {
		t.Errorf("writeObjects = %d, %v, want 0 and an error", n, err)
	}
	data := []byte(`{"a":"\u003c\u003c"}` + "\n")
	n, err = NewRedactor(`\u003c`).writeObjects(dir, "y.json", data, int64(len(data)))
	if _, statErr := os.Stat(filepath.Join(dir, "y.json")); err == nil || n != 0 || !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("writeObjects = %d, %v, and stored a file longer than its room: %v", n, err, statErr)
	}
}

// A line of a private key that is indented after a line break inside one
// string is still a part of the key, whichever of its markers was cut off. A
// diagnostic of several words is not.
func TestWriteFileRedactsAnIndentedKeyBodyWithAMissingMarker(t *testing.T) {
	const body = "SYNTHETICINDENTEDKEY1\n    SYNTHETICINDENTEDKEY2\n\tSYNTHETICINDENTEDKEY3"
	for name, lines := range map[string][]string{
		"the end marker cut off":   {slaveRowCount, testKeyBegin, body},
		"the begin marker cut off": {body, testKeyEnd, slaveRowCount},
	} {
		t.Run(name, func(t *testing.T) {
			doc, err := json.Marshal(lines)
			if err != nil {
				t.Fatal(err)
			}
			data := writeRedacted(t, NewRedactor(), testJSONFile, string(doc))
			if strings.Contains(data, "SYNTHETIC") || !strings.Contains(data, slaveRowCount) {
				t.Errorf("x.json keeps the key or lost the diagnostic:\n%s", data)
			}
		})
	}
	if (structuredText{text: "row count\n    of table t1 is 3"}).keyPart(true) {
		t.Error("a diagnostic of several words is taken as a part of a key")
	}
}

// A number, true, false or null beside the marker of a private key is never a
// part of the key: it keeps its type, so a typed reader still decodes the
// record, whichever marker stands alone and whether the other was cut off.
func TestWriteFileKeepsTheNumbersAndLiteralsBesideAKeyMarker(t *testing.T) {
	for name, in := range map[string]string{
		"after a begin marker": `[{"line":"` + testKeyBegin + `","count":3,"faultConfirmed":true}]`,
		"before an end marker": `[{"count":3,"faultConfirmed":false,"line":"` + testKeyEnd + `"}]`,
		"between both markers": `[{"line":"` + testKeyBegin + `","count":3},` +
			`{"line":"SYNTHETICBODY","faultConfirmed":true},{"line":"` + testKeyEnd + `","count":4}]`,
	} {
		t.Run(name, func(t *testing.T) {
			data := writeRedacted(t, NewRedactor(), testJSONFile, in)
			var got []struct {
				Count          int  `json:"count"`
				FaultConfirmed bool `json:"faultConfirmed"`
			}
			if err := json.Unmarshal([]byte(data), &got); err != nil {
				t.Errorf("x.json no longer decodes to its types: %v\n%s", err, data)
			}
			if strings.Contains(data, "SYNTHETIC") {
				t.Errorf("x.json keeps the key:\n%s", data)
			}
		})
	}
}

// A quoted password that runs over a line break inside one string, as a SQL
// statement a diagnostic quotes may, is removed whole up to its closing
// quote, also when it escapes a quote before the line break; and so is the
// password of a curl command that a backslash continues on the next line.
// The raw redaction of a log is not changed.
func TestWriteFileRedactsAMultilineQuotedPasswordInAString(t *testing.T) {
	for name, reason := range map[string]string{
		"a CREATE USER statement": "CREATE USER app PASSWORD 'synthetic-first\nsynthetic-tail'",
		"a quoted field":          "password: \"synthetic-first\nsynthetic-tail\" was refused",
		"a quoted field with an escaped quote": "password: \"synthetic-first\\\"synthetic-middle\nsynthetic-tail\" " +
			"was refused",
		"a curl command continued on the next line": "curl -sf \\\n    -u admin:synthetic-continued-pass http://x",
		"a quoted curl password over a line break":  "curl -u admin:'synthetic-head\nsynthetic-tail' -sf http://x",
		"a quoted curl user and password over a line break": "curl --user=\"admin:synthetic-head\nsynthetic-tail\" " +
			"-sf http://x",
	} {
		t.Run(name, func(t *testing.T) {
			doc, err := json.Marshal(map[string]string{"reason": reason, "fact": slaveRowCount})
			if err != nil {
				t.Fatal(err)
			}
			for rel, in := range map[string]string{
				testJSONFile: string(doc),
				testXMLFile:  "<run><reason>" + reason + "</reason><fact>" + slaveRowCount + "</fact></run>",
			} {
				data := writeRedacted(t, NewRedactor(), rel, in)
				if strings.Contains(data, syntheticMark) || !strings.Contains(data, slaveRowCount) {
					t.Errorf("%s keeps the password or lost the fact:\n%s", rel, data)
				}
			}
		})
	}
}

// A credential whose value comments or processing instructions split is one
// text, as the element holds it: the parts are redacted together, also when
// the split comes after the first line of a quoted password or between the
// words of a curl command, and the comments and the instructions stay in
// the document.
func TestWriteFileRedactsACredentialSplitByACommentOrAnInstruction(t *testing.T) {
	for name, c := range map[string]struct{ reason, markup string }{
		"a comment":      {`curl -u admin:synthetic<!--boundary-->-credential-tail -sf`, "<!--boundary-->"},
		"an instruction": {`curl -u admin:synthetic<?pi boundary?>-credential-tail -sf`, "<?pi boundary?>"},
		"a comment after the first line of a password": {
			`password: "synthetic-first` + "\n" + `synthetic<!--split-->-credential-tail" was refused`, "<!--split-->"},
		"an instruction after the first line of a password": {
			`password: "synthetic-first` + "\n" + `synthetic<?pi split?>-credential-tail" was refused`, "<?pi split?>"},
		"two comments in a curl command": {
			`curl <!--a--> -u admin<!--split-->:synthetic-credential-tail -sf`, "<!--split-->"},
	} {
		t.Run(name, func(t *testing.T) {
			in := `<run><reason>` + c.reason + `</reason><fact>` + slaveRowCount + `</fact></run>`
			data := writeRedacted(t, NewRedactor(), testXMLFile, in)
			if strings.Contains(data, "credential-tail") || !strings.Contains(data, c.markup) {
				t.Errorf("x.xml keeps a part of the password or lost the markup:\n%s", data)
			}
			var got struct {
				Fact string `xml:"fact"`
			}
			if err := xml.Unmarshal([]byte(data), &got); err != nil || got.Fact != slaveRowCount {
				t.Errorf("x.xml lost the fact beside it: %v\n%s", err, data)
			}
		})
	}
}

// A credential prefix at the end of the text of an element reaches the text
// of the next element, not an attribute of that element on the way.
func TestWriteFileRedactsTheNextTextPastTheAttributesOfItsElement(t *testing.T) {
	const secret = "synthetic-attributed-password"
	in := `<run><line seq="1">curl -u admin:</line><line seq="2">` + secret + `</line></run>`
	data := writeRedacted(t, NewRedactor(), testXMLFile, in)
	if strings.Contains(data, secret) || !strings.Contains(data, `seq="2"`) {
		t.Errorf("x.xml keeps the password or lost the attribute:\n%s", data)
	}
}

// The body of a private key in a comment or a processing instruction between
// the markers of the key in the text of sibling elements is a part of it, as
// is text between markers that a comment or an instruction holds.
func TestWriteFileRedactsAKeyBodyInACommentOrAnInstruction(t *testing.T) {
	for name, in := range map[string]string{
		"a body in a comment": `<run><line>-----BEGIN PRIVATE KEY-----</line><!--SYNTHETICKEYBODY-->` +
			`<line>` + testKeyEnd + `</line><fact>` + slaveRowCount + `</fact></run>`,
		"a body in an instruction": `<run><line>-----BEGIN PRIVATE KEY-----</line><?pi SYNTHETICKEYBODY?>` +
			`<line>` + testKeyEnd + `</line><fact>` + slaveRowCount + `</fact></run>`,
		"markers in instructions": `<run><?pi -----BEGIN PRIVATE KEY-----?><line>SYNTHETICKEYBODY</line>` +
			`<?pi ` + testKeyEnd + `?><fact>` + slaveRowCount + `</fact></run>`,
		// The text around the markup is merged into one text, and the markup
		// stays after it: what was between the markers is still removed.
		"a body in a comment of one text": `<run><line>` + testKeyBegin + `<!--SYNTHETICKEYBODY-->` + testKeyEnd +
			`</line><fact>` + slaveRowCount + `</fact></run>`,
		"a body in an instruction of one text": `<run><line>` + testKeyBegin + `<?pi SYNTHETICKEYBODY?>` + testKeyEnd +
			`</line><fact>` + slaveRowCount + `</fact></run>`,
		"a body in markup and text of one text": `<run><line>` + testKeyBegin + `<!--SYNTHETICKEYBODYAAAA-->` +
			`SYNTHETICKEYBODYBBBB<?pi SYNTHETICKEYBODYCCCC?>` + testKeyEnd + `</line><fact>` + slaveRowCount +
			`</fact></run>`,
		"a body in a comment of one text without its begin marker": `<run><line>SYNTHETICKEYBODYAAAA` +
			`<!--SYNTHETICKEYBODYBBBB-->` + testKeyEnd + `</line><fact>` + slaveRowCount + `</fact></run>`,
		"a body in markup of one text without its end marker": `<run><line>key ` + testKeyBegin +
			`<!--SYNTHETICKEYBODYAAAA-->SYNTHETICKEYBODYBBBB<!--SYNTHETICKEYBODYCCCC--></line><fact>` +
			slaveRowCount + `</fact></run>`,
	} {
		t.Run(name, func(t *testing.T) {
			data := writeRedacted(t, NewRedactor(), testXMLFile, in)
			if strings.Contains(data, "SYNTHETIC") {
				t.Errorf("x.xml keeps the key body:\n%s", data)
			}
			var got struct {
				Fact string `xml:"fact"`
			}
			if err := xml.Unmarshal([]byte(data), &got); err != nil || got.Fact != slaveRowCount {
				t.Errorf("x.xml lost the fact after the key: %v\n%s", err, data)
			}
		})
	}
}

// When the JUnit report cannot be stored, as when a registered value is also
// an element name, summary.json with the verdict is still written, and the
// error names the report that failed.
func TestSummaryWritesItsJSONWhenTheJUnitReportFails(t *testing.T) {
	dir := t.TempDir()
	s := Summary{Scenarios: []Scenario{{ID: s01ID, Result: Fail, Reason: slaveRowCount}}}
	// A report of an earlier write would hold the diagnostics of that write.
	if err := s.Write(dir, NewRedactor()); err != nil {
		t.Fatal(err)
	}
	s.Scenarios[0].Reason = "the slave did not answer"
	err := s.Write(dir, NewRedactor("testsuite"))
	if err == nil {
		t.Fatal("Write stored a JUnit report whose element names were redacted")
	}
	if _, statErr := os.Stat(filepath.Join(dir, "summary.json")); statErr != nil {
		t.Errorf("summary.json was not written after the JUnit report failed: %v", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "junit.xml")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the JUnit report of the earlier write is kept beside the newer summary.json: %v", statErr)
	}
}

// A private key whose markers and body a DOCTYPE declares as the values of
// separate entities is redacted as one key: the body between the markers is
// removed, and the declarations stay.
func TestWriteFileRedactsAKeySplitOverEntityValues(t *testing.T) {
	in := `<!DOCTYPE run [<!ENTITY a "` + testKeyBegin + `"><!ENTITY b "SYNTHETICENTITYKEYBODY">` +
		`<!ENTITY c "` + testKeyEnd + `">]><run><fact>` + slaveRowCount + `</fact></run>`
	data := writeRedacted(t, NewRedactor(), testXMLFile, in)
	if strings.Contains(data, "SYNTHETIC") || !strings.Contains(data, `<!ENTITY b "`) {
		t.Errorf("x.xml keeps the key body or lost the entity declaration:\n%s", data)
	}
	var got struct {
		Fact string `xml:"fact"`
	}
	if err := xml.Unmarshal([]byte(data), &got); err != nil || got.Fact != slaveRowCount {
		t.Errorf("x.xml lost the fact after the key: %v\n%s", err, data)
	}
}

// An .xml file that is not one document, as two root elements are not, is
// redacted as raw text, where a private key whose end marker was cut off
// takes the rest of the text.
func TestWriteFileRedactsAnXMLTextWithTwoRootsAsRawText(t *testing.T) {
	in := `<a>` + testKeyBegin + `</a><b>diagnostic SYNTHETICKEYTAIL</b>`
	if data := writeRedacted(t, NewRedactor(), testXMLFile, in); strings.Contains(data, "SYNTHETIC") {
		t.Errorf("x.xml keeps the key after its begin marker:\n%s", data)
	}
}

// A UTF-8 byte order mark before the root element is a part of a valid XML
// document: such a file keeps the structured redaction, and is never stored
// without its root element.
func TestWriteFileKeepsAnXMLDocumentWithAByteOrderMark(t *testing.T) {
	const bom = "\uFEFF"
	if !validStructured(testXMLFile, []byte(bom+"<a/>")) {
		t.Error("an XML document after a byte order mark is not valid")
	}
	if validStructured(testXMLFile, []byte(bom+bom+"<a/>")) {
		t.Error("a second byte order mark, text outside the root, is valid")
	}
	dir := t.TempDir()
	if err := NewRedactor("<r></r>").WriteFile(dir, testXMLFile, []byte(bom+"<r></r>")); err == nil {
		data, _ := os.ReadFile(filepath.Join(dir, testXMLFile))
		t.Errorf("WriteFile stored x.xml without its root element: %q", data)
	}
	// The XML declaration after the byte order mark is the first token of
	// the document, as the encoder of the redacted document requires.
	for _, declaration := range []string{"", `<?xml version="1.0" encoding="UTF-8"?>`} {
		in := bom + declaration + `<run><reason>curl -u admin:synthetic-bom-pass</reason><fact>` +
			slaveRowCount + `</fact></run>`
		data := writeRedacted(t, NewRedactor(), testXMLFile, in)
		var got struct {
			Fact string `xml:"fact"`
		}
		if err := xml.Unmarshal([]byte(strings.TrimPrefix(data, bom)), &got); err != nil ||
			got.Fact != slaveRowCount || strings.Contains(data, "synthetic") ||
			!strings.HasPrefix(data, bom+declaration) {
			t.Errorf("x.xml keeps the password, lost the fact or its start: %v\n%q", err, data)
		}
	}
}

// markKeys finds the end of each key once: many begin markers whose end was
// cut off take time in proportion to their number, not to its square.
func TestMarkKeysTakesLinearTimeForManyUnterminatedKeys(t *testing.T) {
	const n = 30000
	texts := make([]structuredText, n)
	for i := range texts {
		texts[i] = structuredText{text: testKeyBegin, path: []int{1}, scope: 1, record: 1}
	}
	start := time.Now()
	markKeys(texts)
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("markKeys took %v for %d begin markers", took, n)
	}
}

// When the raw redaction of a registered value lengthens the objects of a
// snapshot, as "[REDACTED]" for each escape \u003c does, the objects are
// selected by their final size: the file stays within the size bound of its
// source, and the index counts the bytes it holds.
func TestSnapshotStaysWithinItsSizeBoundAfterTheRawRedaction(t *testing.T) {
	dir := t.TempDir()
	f := newFakeState()
	event := func(name, message, at string) string {
		return `{"metadata":{"name":"` + name + `","uid":"` + name + `"},"reason":"SQLRowMismatch",` +
			`"message":"` + message + `","lastTimestamp":"2026-11-06T09:0` + at + `:00Z",` +
			`"involvedObject":{"kind":"Pod","name":"ha-1"}}`
	}
	// The newer Event, which the snapshot takes first, fits; the older one
	// fits beside it only before the raw redaction lengthens it.
	f.lists[StateEvents] = testStateList(event("lt", strings.Repeat("<", 300), "1"),
		event("small", ltMessage, "2"))
	limits := DefaultStateLimits()
	limits.SourceBytes = 3000
	b := NewStateBundle(dir, testLogScenario, NewRedactor(`\u003c`), f, testStatePlan(), limits,
		NewLogBudget(1<<30, time.Hour), testStateSince)
	b.Checkpoint(t.Context(), LogsAfterVerdict)
	requireStoredWithin(t, dir, b, limits.SourceBytes)
	if source := stateSource(t, readStateIndex(t, dir), LogsAfterVerdict, StateEvents); source.Stored != 1 ||
		source.Status != LogTruncated {
		t.Errorf("the Events source = %+v, want the newer Event stored and the source truncated", source)
	}
}

// requireStoredWithin checks that each file the checkpoint of b names holds
// no more than limit bytes, and that b counts the bytes they hold.
func requireStoredWithin(t *testing.T, dir string, b *StateBundle, limit int64) {
	t.Helper()
	var stored int64
	for _, s := range b.checkpoint().Sources {
		if s.File == "" {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, s.File))
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > limit {
			t.Errorf("the %s file holds %d bytes, more than its bound of %d", s.Source, info.Size(), limit)
		}
		stored += info.Size()
	}
	if stored != b.stored {
		t.Errorf("the index accounts %d bytes, the files hold %d", b.stored, stored)
	}
}

// keySpans finds a private key where Redact removes one: a key between its
// markers, a key whose end marker was cut off, and the text from the start up
// to an end marker that no key before it holds, which takes those keys.
func TestKeySpansFindsTheKeysThatRedactRemoves(t *testing.T) {
	for in, want := range map[string]string{
		"a " + testKeyBegin + " b " + testKeyEnd + " c":                      "a [REDACTED] c",
		"a " + testKeyBegin + " b":                                           "a [REDACTED]",
		"a " + testKeyEnd + " b " + testKeyBegin + " c " + testKeyEnd + " d": "[REDACTED] b [REDACTED] d",
		testKeyBegin + " a " + testKeyEnd + " b " + testKeyEnd + " c":        "[REDACTED] c",
		"plain text": "plain text",
	} {
		var got strings.Builder
		last := 0
		for _, s := range keySpans(in) {
			got.WriteString(in[last:s[0]] + redacted)
			last = s[1]
		}
		got.WriteString(in[last:])
		if got.String() != want || string(NewRedactor().Redact([]byte(in))) != want {
			t.Errorf("keySpans(%q) removes to %q, want %q as Redact does", in, got.String(), want)
		}
	}
}

// A private key that a JSON Lines log writes one line to a record, in one
// field of each, is followed over the records in that field: the key body is
// removed, whole or with a marker cut off, and the other fields of those
// records and the records around the key stay.
func TestWriteFileRedactsAKeySplitOverJSONLRecords(t *testing.T) {
	const ts = `"ts":"2026-11-06T09:00:00Z"`
	records := func(messages ...string) string {
		var out strings.Builder
		for _, m := range messages {
			out.WriteString(`{"level":"info",` + ts + `,"msg":"` + m + `"}` + "\n")
		}
		return out.String()
	}
	const line1, line2, last = "SYNTHETICJSONLKEYLINE1aaaaaaaaaaaa", "SYNTHETICJSONLKEYLINE2bbbbbbbbbbbb", "SYNTHlast"
	for name, key := range map[string][]string{
		"a whole key":                          {testKeyBegin, line1, line2, last, testKeyEnd},
		"a key whose end marker was cut off":   {testKeyBegin, line1, line2},
		"a key whose begin marker was cut off": {line1, line2, last, testKeyEnd},
	} {
		t.Run(name, func(t *testing.T) {
			messages := slices.Concat([]string{"starting"}, key, []string{slaveRowCount})
			data := writeRedacted(t, NewRedactor(), testJSONLFile, records(messages...))
			if strings.Contains(data, "SYNTH") || !strings.Contains(data, `"msg":"starting"`) ||
				!strings.Contains(data, slaveRowCount) || strings.Count(data, `"level":"info",`+ts) != len(messages) {
				t.Errorf("x.jsonl keeps a part of the key or changed another field or record:\n%s", data)
			}
		})
	}
}

// A quoted curl password runs over its line breaks to its closing quote, past
// every quote that a backslash escapes inside it, as a shell reads it; the
// arguments after the closing quote stay.
func TestWriteFileRedactsAQuotedCurlPasswordWithEscapedQuotes(t *testing.T) {
	for name, password := range map[string]string{
		"one escaped quote before a line break": `synthetic-head\"synthetic-middle` + "\n" + `synthetic-tail`,
		"escaped quotes on several lines": `synthetic-a\"synthetic-b` + "\n" + `synthetic-c\"synthetic-d` + "\n" +
			`synthetic-e\"synthetic-tail`,
		"an escaped quote before a space": `synthetic-a\"synthetic-b` + "\n" + `synthetic-c\" synthetic-tail`,
	} {
		t.Run(name, func(t *testing.T) {
			const after = " --max-time 5 http://x"
			reason := `curl -u "admin:` + password + `"` + after
			doc, err := json.Marshal(map[string]string{"reason": reason, "fact": slaveRowCount})
			if err != nil {
				t.Fatal(err)
			}
			for rel, in := range map[string]string{
				testJSONFile: string(doc),
				testXMLFile:  "<run><reason>" + reason + "</reason><fact>" + slaveRowCount + "</fact></run>",
			} {
				data := writeRedacted(t, NewRedactor(), rel, in)
				if strings.Contains(data, syntheticMark) || !strings.Contains(data, after) ||
					!strings.Contains(data, slaveRowCount) {
					t.Errorf("%s keeps a part of the password or lost what follows it:\n%s", rel, data)
				}
			}
		})
	}
}

// A key that a JSON Lines record cuts off continues in the same member of the
// next record, found by its whole path in the record: a member of the same
// name in a nested object before it is another field, and stays.
func TestWriteFileRedactsAKeySplitOverJSONLRecordsPastANestedMemberOfTheSameName(t *testing.T) {
	const nested = `"meta":{"msg":"starting"}`
	in := `{"msg":"` + testKeyBegin + `"}` + "\n" +
		`{` + nested + `,"msg":"SYNTHETICJSONLKEYLINE1aaaaaaaaaaaa"}` + "\n" +
		`{` + nested + `,"msg":"SYNTHETICJSONLKEYLINE2bbbbbbbbbbbb"}` + "\n" +
		`{"msg":"` + slaveRowCount + `"}` + "\n"
	data := writeRedacted(t, NewRedactor(), testJSONLFile, in)
	if strings.Contains(data, "SYNTH") || strings.Count(data, nested) != 2 || !strings.Contains(data, slaveRowCount) {
		t.Errorf("x.jsonl keeps a part of the key or changed another field:\n%s", data)
	}
}

// numberSecret is a registered credential made of digits, as a PIN may be.
const numberSecret = "918273645"

const (
	// escapeBody is a registered value that is the body of the escape
	// json.Marshal writes for <: removing it breaks that escape.
	escapeBody = "u003c"
	// ltMessage holds <, which json.Marshal writes as an escape.
	ltMessage = "row count 3 < 4"
	ltUID     = "lt"
	// invalidJSONReason is in the reason of a source that left out an object
	// whose redaction would not be JSON.
	invalidJSONReason = "invalid JSON"
)

// ltEvent is an Event whose message is ltMessage, last observed at last.
func ltEvent(last string) string {
	return fmt.Sprintf(`{"metadata":{"name":%q,"uid":%q},"reason":"SQLRowMismatch","message":%q,`+
		`"lastTimestamp":%q,"involvedObject":{"kind":"Pod","name":"ha-1"}}`, ltUID, ltUID, ltMessage, last)
}

// A number that holds a registered credential and more, such as a count whose
// digits include it, cannot be redacted and stay a number: replacing it whole
// by the string "[REDACTED]" would change its type and lose the rest of its
// digits, which may be unrelated evidence. Nothing is stored, the previous
// file stays, and the error says why. A number that is the credential alone
// is still replaced (TestWriteFileRedactsARegisteredCredentialWrittenAsANumber).
func TestWriteFileRefusesARegisteredCredentialInsideALargerNumber(t *testing.T) {
	for name, in := range map[string]struct{ rel, data string }{
		"larger":      {testJSONFile, `{"attempted":1` + numberSecret + `0,"reason":"` + slaveRowCount + `"}` + "\n"},
		"negative":    {testJSONFile, `{"attempted":-` + numberSecret + `,"reason":"` + slaveRowCount + `"}` + "\n"},
		"fraction":    {testJSONFile, `[` + numberSecret + `.5,"` + slaveRowCount + `"]` + "\n"},
		"jsonl field": {testJSONLFile, `{"reason":"ready"}` + "\n" + `{"attempted":` + numberSecret + `1}` + "\n"},
		"jsonl alone": {testJSONLFile, `{"reason":"ready"}` + "\n" + `2` + numberSecret + "\n"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			const earlier = `{"earlier":true}` + "\n"
			if err := os.WriteFile(filepath.Join(dir, in.rel), []byte(earlier), 0o600); err != nil {
				t.Fatal(err)
			}
			err := NewRedactor(numberSecret).WriteFile(dir, in.rel, []byte(in.data))
			if err == nil {
				t.Error("WriteFile stored a number that holds the credential and more")
			}
			data, readErr := os.ReadFile(filepath.Join(dir, in.rel))
			if readErr != nil || string(data) != earlier {
				t.Errorf("%s = %q, %v; want the earlier file untouched", in.rel, data, readErr)
			}
		})
	}
}

// An Event of a snapshot whose number holds a registered credential and more
// is left out, as one whose redaction would not be JSON is: the source is
// reported truncated with that reason, and the other Event is stored.
func TestSnapshotLeavesOutAnEventWhoseNumberHoldsACredential(t *testing.T) {
	dir := t.TempDir()
	f := newFakeState()
	f.lists[StateEvents] = testStateList(
		testEvent("plain", "Pulling", 1, "2026-11-06T09:01:00Z", "2026-11-06T09:01:00Z"),
		testEvent("counted", "Created", 1918273645, "2026-11-06T09:02:00Z", "2026-11-06T09:02:00Z"))
	b := NewStateBundle(dir, testLogScenario, NewRedactor(numberSecret), f, testStatePlan(), DefaultStateLimits(),
		NewLogBudget(1<<30, time.Hour), testStateSince)
	b.Checkpoint(t.Context(), LogsAfterVerdict)
	source := eventsSource(b)
	_, counted := b.events["counted"]
	_, plain := b.events["plain"]
	if source.Status != LogTruncated || source.Stored != 1 || counted || !plain ||
		!strings.Contains(source.Reason, invalidJSONReason) {
		t.Fatalf("the Events source = %+v, stored %v and %v; want the older Event alone, with the reason",
			source, counted, plain)
	}
	data, err := os.ReadFile(filepath.Join(dir, source.File))
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(data) || strings.Contains(string(data), numberSecret) || strings.Contains(string(data), redacted) {
		t.Errorf("the Events file does not decode, or holds the counted Event:\n%s", data)
	}
}

// checkStoredBytes checks that the bytes the index of b accounts are those
// its files hold.
func checkStoredBytes(t *testing.T, dir string, b *StateBundle) {
	t.Helper()
	var stored int64
	for _, s := range b.checkpoint().Sources {
		if s.File == "" {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, s.File))
		if err != nil {
			t.Fatal(err)
		}
		stored += info.Size()
	}
	if stored != b.stored {
		t.Errorf("the index accounts %d bytes, the files hold %d", b.stored, stored)
	}
}

// eventsSource returns the Events source of the checkpoint b took last.
func eventsSource(b *StateBundle) StateSource {
	for _, s := range b.checkpoint().Sources {
		if s.Source == StateEvents {
			return s
		}
	}
	return StateSource{}
}

// When the newest Event cannot be redacted into JSON, as one whose message
// holds < while u003c is registered, it alone is left out: the older Events,
// which hold no such value, are still stored and counted as stored, and the
// index names the source truncated with that reason.
func TestSnapshotKeepsTheOlderEventsWhenTheNewestCannotBeRedacted(t *testing.T) {
	dir := t.TempDir()
	f := newFakeState()
	f.lists[StateEvents] = testStateList(
		testEvent("first", "Evicted", 1, "2026-11-06T09:01:00Z", "2026-11-06T09:01:00Z"),
		testEvent("second", "Created", 1, "2026-11-06T09:02:00Z", "2026-11-06T09:02:00Z"),
		ltEvent("2026-11-06T09:03:00Z"))
	b := NewStateBundle(dir, testLogScenario, NewRedactor(escapeBody), f, testStatePlan(), DefaultStateLimits(),
		NewLogBudget(1<<30, time.Hour), testStateSince)
	b.Checkpoint(t.Context(), LogsAfterVerdict)
	source := eventsSource(b)
	_, lt := b.events[ltUID]
	_, first := b.events["first"]
	_, second := b.events["second"]
	if source.Status != LogTruncated || source.Stored != 2 || lt || !first || !second ||
		!strings.Contains(source.Reason, invalidJSONReason) {
		t.Fatalf("the Events source = %+v, stored %v, %v and %v; want the two older Events, with the reason",
			source, lt, first, second)
	}
	data, err := os.ReadFile(filepath.Join(dir, source.File))
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(data) || !strings.Contains(string(data), `"first"`) || !strings.Contains(string(data), `"second"`) ||
		strings.Contains(string(data), ltMessage) {
		t.Errorf("the Events file does not decode, or holds the wrong Events:\n%s", data)
	}
	checkStoredBytes(t, dir, b)
}

// When summary.json cannot be stored, as when removing a registered value
// that is the body of the escape u003c would break it, a summary.json of an
// earlier write is removed too: its verdicts and diagnostics are older than
// those of the JUnit report written beside it, and ReadRun would take them
// for this write's. The error says why.
func TestSummaryRemovesAnEarlierSummaryWhenTheNewOneFails(t *testing.T) {
	dir := t.TempDir()
	s := Summary{Scenarios: []Scenario{{ID: s01ID, Result: Fail, Reason: slaveRowCount}}}
	if err := s.Write(dir, NewRedactor()); err != nil {
		t.Fatal(err)
	}
	s.Scenarios[0].Reason = ltMessage + " on the slave"
	if err := s.Write(dir, NewRedactor(escapeBody)); err == nil {
		t.Fatal("Write stored a summary.json whose escape the redaction breaks")
	}
	if _, err := os.Stat(filepath.Join(dir, "summary.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the summary.json of the earlier write is kept beside the newer JUnit report: %v", err)
	}
}
