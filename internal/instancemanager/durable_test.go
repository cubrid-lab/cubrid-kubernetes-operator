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

package instancemanager

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// envCrashWrite makes the test binary run one metadata write with a file
// size limit and die by SIGXFSZ when the write passes it, as a crash or a
// power loss interrupts a write: "<mode> <limit> <dir>".
const envCrashWrite = "IM_TEST_CRASH_WRITE"

const (
	crashRegister   = "register"
	crashUnregister = "unregister"
	crashRemark     = "remark"
	crashDatabase   = "newdb"
	crashMarked     = "markeddb"
)

var (
	crashOldOwner = "op-" + strings.Repeat("a", 32)
	crashNewOwner = "op-" + strings.Repeat("b", 32)
)

// crashWrite is the child's side of envCrashWrite. It returns only when the
// write did not die; the parent then reports that the fault was not hit.
func crashWrite(spec string) int {
	parts := strings.SplitN(spec, " ", 3)
	if len(parts) != 3 {
		return 2
	}
	limit, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return 2
	}
	dir := parts[2]
	root, err := os.OpenRoot(dir)
	if err != nil {
		return 2
	}
	if err := defaultFileSizeSignal(); err != nil {
		return 2
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: limit, Max: limit}); err != nil {
		return 2
	}
	switch parts[0] {
	case crashRegister:
		_, err = registerRestoreTarget(dir, crashDatabase, "host-0", crashNewOwner)
	case crashUnregister:
		err = unregisterDatabase(root, "db2")
	case crashRemark:
		err = markOwned(root, crashMarked, crashNewOwner)
	default:
		return 2
	}
	if err != nil {
		_, _ = os.Stdout.WriteString(err.Error() + "\n")
		return 3
	}
	return 0
}

// registrations is databases.txt with three databases, each line longer than
// the size limit of the crash.
func registrations(dir string) string {
	var b strings.Builder
	for _, db := range []string{"db1", "db2", "db3"} {
		path := filepath.Join(dir, db)
		b.WriteString(db + "\t\t" + path + "\thost-0\t" + path + "\tfile:" + filepath.Join(path, "lob") + "\n")
	}
	return b.String()
}

// runCrash runs the write in a child that the kernel kills once the write
// passes limit bytes in one file.
func runCrash(t *testing.T, mode string, limit int, dir string) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("the crash is injected with Linux's SIGXFSZ default action")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), envCrashWrite+"="+mode+" "+strconv.Itoa(limit)+" "+dir)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("the write was not interrupted (err %v): %s", err, out)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGXFSZ {
		t.Fatalf("the write ended with %v, not by the size limit (SIGXFSZ): %s", err, out)
	}
}

// A crash in the middle of a metadata write leaves the file as it was before
// the write, never truncated or half written: databases.txt keeps every
// other database's registration (#298), and an ownership marker keeps naming
// an operation, so that the next start neither loses a database nor reads an
// unreadable marker.
func TestMetadataWrites_ACrashLeavesTheEarlierContent(t *testing.T) {
	t.Run("registering a restore target", func(t *testing.T) {
		dir := t.TempDir()
		before := registrations(dir)
		writeFile(t, filepath.Join(dir, databasesTxt), before)
		// 64 bytes pass the 36-byte marker and stop the write of
		// databases.txt, whose every line is longer.
		runCrash(t, crashRegister, 64, dir)
		if got := readFile(t, filepath.Join(dir, databasesTxt)); got != before {
			t.Errorf("databases.txt after a crash in its write =\n%q\nwant the earlier content\n%q", got, before)
		}
	})
	t.Run("unregistering a database", func(t *testing.T) {
		dir := t.TempDir()
		before := registrations(dir)
		writeFile(t, filepath.Join(dir, databasesTxt), before)
		runCrash(t, crashUnregister, 64, dir)
		if got := readFile(t, filepath.Join(dir, databasesTxt)); got != before {
			t.Errorf("databases.txt after a crash in its write =\n%q\nwant the earlier content\n%q", got, before)
		}
	})
	t.Run("handing a marked database to another operation", func(t *testing.T) {
		dir := t.TempDir()
		marker := filepath.Join(dir, crashMarked, ownershipMarker)
		writeFile(t, marker, crashOldOwner+"\n")
		runCrash(t, crashRemark, 10, dir)
		if got := readFile(t, marker); got != crashOldOwner+"\n" {
			t.Errorf("marker after a crash in its write = %q, want the earlier owner %q", got, crashOldOwner+"\n")
		}
	})
}

// After a crash, the next write of the same file succeeds and leaves only
// the new content.
func TestMetadataWrites_TheNextWriteAfterACrashSucceeds(t *testing.T) {
	dir := t.TempDir()
	before := registrations(dir)
	writeFile(t, filepath.Join(dir, databasesTxt), before)
	runCrash(t, crashUnregister, 64, dir)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	if err := unregisterDatabase(root, "db2"); err != nil {
		t.Fatalf("unregister after a crash: %v", err)
	}
	got := readFile(t, filepath.Join(dir, databasesTxt))
	if strings.Contains(got, "db2\t") || !strings.Contains(got, "db1\t") || !strings.Contains(got, "db3\t") {
		t.Errorf("databases.txt = %q, want db1 and db3 only", got)
	}
}

// A new operation whose record was renamed into place but whose directory
// could not be synced is reported as not created, and leaves nothing behind:
// a retry of the same request creates the operation afresh and is answered
// as new, instead of finding a Pending record of an operation that nothing
// runs.
func TestFindOrCreate_AFailedDirectorySyncLeavesNoRecord(t *testing.T) {
	dir := t.TempDir()
	store, err := NewOperationStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	syncErr := errors.New("sync: input/output error")
	syncOperationDir = func(string) error { return syncErr }
	t.Cleanup(func() { syncOperationDir = syncDirPath })

	if _, _, err := store.FindOrCreate(OpRestore, "key", "hash", "db1"); !errors.Is(err, syncErr) {
		t.Fatalf("FindOrCreate with a failed directory sync: err = %v, want %v", err, syncErr)
	}
	syncOperationDir = syncDirPath
	op, existed, err := store.FindOrCreate(OpRestore, "key", "hash", "db1")
	if err != nil || existed {
		t.Fatalf("retry = %+v, existed %v, %v; want a new operation", op, existed, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var records []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".json") {
			records = append(records, e.Name())
		}
	}
	if len(records) != 1 || records[0] != op.ID+".json" {
		t.Errorf("records = %v, want only %s.json", records, op.ID)
	}
}

// Undoing a restore target removes only its own registration: a database
// registered after it stays registered, and databases.txt stays while it
// registers anything.
func TestRegisterRestoreTarget_UndoKeepsLaterRegistrations(t *testing.T) {
	dir := t.TempDir()
	undoA, err := registerRestoreTarget(dir, "dba", "host-0", crashOldOwner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registerRestoreTarget(dir, "dbb", "host-0", crashNewOwner); err != nil {
		t.Fatal(err)
	}
	undoA()
	got := readFile(t, filepath.Join(dir, databasesTxt))
	if strings.Contains(got, "dba\t") || !strings.Contains(got, "dbb\t") {
		t.Errorf("databases.txt after undoing dba = %q, want dbb only", got)
	}
}

// Registrations and their undos of different databases that run at once
// leave databases.txt with exactly the databases still registered: none is
// lost to another's write.
func TestRegisterRestoreTarget_ConcurrentWritersLoseNoRegistration(t *testing.T) {
	dir := t.TempDir()
	const n = 30
	undos := make([]func(), n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			undo, err := registerRestoreTarget(dir, fmt.Sprintf("db%02d", i), "host-0", crashOldOwner)
			if err != nil {
				t.Error(err)
				return
			}
			undos[i] = undo
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	for i := 0; i < n; i += 2 {
		wg.Go(undos[i])
	}
	wg.Wait()
	got := readFile(t, filepath.Join(dir, databasesTxt))
	for i := range n {
		registered := strings.Contains(got, fmt.Sprintf("db%02d\t", i))
		if registered != (i%2 == 1) {
			t.Errorf("db%02d registered = %v, want %v", i, registered, i%2 == 1)
		}
	}
}

// Undoing a restore target in the same order as reclaimIncomplete: the
// registration goes first, while the ownership marker still proves whose the
// directory is, and the directory then leaves the database's name in one
// rename before it is removed. A removal that stops partway, as a crash
// during the undo would, must never leave the database registered without its
// marker: the image's entrypoint would start such a database, and every later
// restore would refuse the target for good.
func TestRegisterRestoreTarget_UndoStoppedPartwayLeavesNoUnmarkedRegistration(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, databasesTxt)
	if err := os.WriteFile(file, []byte(otherDatabaseLine), 0o600); err != nil {
		t.Fatal(err)
	}
	undo, err := registerRestoreTarget(dir, dbName, "host-0", crashOldOwner)
	if err != nil {
		t.Fatal(err)
	}

	// The removal takes the marker first and stops there.
	real := removeTree
	t.Cleanup(func() { removeTree = real })
	removed := false
	removeTree = func(root *os.Root, name string) error {
		removed = true
		if strings.Contains(readFile(t, file), dbName+"\t") {
			t.Errorf("removing %s began while %s was still registered", name, dbName)
		}
		if _, err := root.Lstat(dbName); !os.IsNotExist(err) {
			t.Errorf("removing %s began while the directory still had the database's name (lstat: %v)", name, err)
		}
		if err := root.Remove(filepath.Join(name, ownershipMarker)); err != nil {
			t.Errorf("remove the marker inside %s: %v", name, err)
		}
		return errors.New("stopped partway")
	}
	undo()

	if !removed {
		t.Fatal("the undo removed the directory before it unregistered the database and moved the directory aside")
	}
	if got := readFile(t, file); got != otherDatabaseLine {
		t.Errorf("databases.txt = %q, want only the other database's line", got)
	}
	if hasExistingDB(dir, dbName) {
		t.Errorf("%s is still there under its name", filepath.Join(dir, dbName))
	}
}

// When the undo cannot unregister the database, the database must stay as a
// marked directory under its name, which the entrypoint never starts and the
// next attempt's reclaimIncomplete removes. Moving it aside anyway would leave
// the database registered with no directory and no marker, which every later
// restore refuses for good.
func TestRegisterRestoreTarget_UndoThatCannotUnregisterKeepsTheMarkedDirectory(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, databasesTxt)
	if err := os.WriteFile(file, []byte(otherDatabaseLine), 0o600); err != nil {
		t.Fatal(err)
	}
	undo, err := registerRestoreTarget(dir, dbName, "host-0", crashOldOwner)
	if err != nil {
		t.Fatal(err)
	}

	realRename, realRemove := renameMetadata, removeTree
	t.Cleanup(func() { renameMetadata, removeTree = realRename, realRemove })
	renameMetadata = func(root *os.Root, oldname, newname string) error {
		if newname == databasesTxt {
			return errors.New("the rename of databases.txt failed")
		}
		return realRename(root, oldname, newname)
	}
	removeTree = func(root *os.Root, name string) error {
		t.Errorf("the undo removed %s although %s is still registered", name, dbName)
		return realRemove(root, name)
	}
	undo()

	if got := readFile(t, file); !strings.Contains(got, dbName+"\t") {
		t.Fatalf("databases.txt = %q, want %s still registered after the failed unregistration", got, dbName)
	}
	if _, err := os.Stat(filepath.Join(dir, dbName, ownershipMarker)); err != nil {
		t.Errorf("the marked directory of %s must stay under its name: %v", dbName, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, reclaimDir(dbName))); !os.IsNotExist(err) {
		t.Errorf("the directory was moved aside although %s is still registered (lstat: %v)", dbName, err)
	}
}

// The line can leave databases.txt although the write reports a failure: the
// rename took effect and only the directory sync failed. The database is then
// no longer registered, so the undo goes on to move the directory aside and
// remove it instead of leaving an unregistered directory under the name.
func TestRegisterRestoreTarget_UndoGoesOnWhenOnlyTheSyncAfterUnregisteringFails(t *testing.T) {
	for name, before := range map[string]string{
		"databases.txt kept":    otherDatabaseLine,
		"databases.txt removed": "",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			file := filepath.Join(dir, databasesTxt)
			if before != "" {
				if err := os.WriteFile(file, []byte(before), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			undo, err := registerRestoreTarget(dir, dbName, "host-0", crashOldOwner)
			if err != nil {
				t.Fatal(err)
			}

			real := syncMetadataDir
			t.Cleanup(func() { syncMetadataDir = real })
			failed := false
			syncMetadataDir = func(*os.Root, string) error {
				failed = true
				return errors.New("the directory sync failed")
			}
			undo()

			if !failed {
				t.Fatal("the undo never synced the change of databases.txt")
			}
			if still, err := registeredInDatabasesTxt(dir, dbName); err != nil || still {
				t.Errorf("%s registered = %t (%v), want the line gone", dbName, still, err)
			}
			if before != "" {
				if got := readFile(t, file); got != before {
					t.Errorf("databases.txt = %q, want the other database's line unchanged", got)
				}
			}
			for _, left := range []string{dbName, reclaimDir(dbName)} {
				if _, err := os.Lstat(filepath.Join(dir, left)); !os.IsNotExist(err) {
					t.Errorf("%s is still there after the undo (lstat: %v)", left, err)
				}
			}
		})
	}
}
