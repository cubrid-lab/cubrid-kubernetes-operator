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
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
)

// RestoreRequest asks the manager to restore a backup artifact into an empty,
// operator-owned target (ADR-0008). Credentials come from the manager env, not
// the request body.
type RestoreRequest struct {
	// Database is the CUBRID database name to restore.
	Database string `json:"database"`
	// Bucket / Prefix locate the artifact (prefix holds manifest.json + backup/).
	Bucket string `json:"bucket"`
	Prefix string `json:"prefix"`
	// ExpectedCubridVersion, when set, is the version the cluster declares
	// (spec.version). The member's own engine must be of its series, and so
	// must the manifest's engine version (no restore across series,
	// ADR-0009, ADR-0011).
	ExpectedCubridVersion string `json:"expectedCubridVersion,omitempty"`
	// StagingDir is where downloaded objects land before restoredb, each
	// attempt in a directory of its own below it (restoreAttemptDir).
	StagingDir string `json:"stagingDir"`
	// TargetDir is the empty DB directory to restore into; a pre-existing DB
	// there is a hard block (ADR-0008 wrong-target guard).
	TargetDir string `json:"targetDir"`
	// SeedFromMaster is the host name of the running master the backup was
	// taken on. When set, this member is restored as a slave of that master.
	// Empty for a restore into a new cluster, which has no master to follow.
	SeedFromMaster string `json:"seedFromMaster,omitempty"`
	// ExpectedClusterUID, when set with SeedFromMaster, must equal the UID of
	// the cluster the artifact was taken in: a member is seeded only from
	// its own cluster's master. It is ignored without SeedFromMaster: a
	// restore into a new cluster takes another cluster's artifact.
	ExpectedClusterUID string `json:"expectedClusterUID,omitempty"`
	// ExpectedMember, when set, is the member the restore is meant for, its
	// Pod's host name. A manager refuses the request before it records or
	// stages anything when its own member name (RestoreRoots.Member) is
	// another one, or when it does not know its own: a restore reached a
	// member it was not meant for.
	ExpectedMember string `json:"expectedMember,omitempty"`
	// Rebuild, when set, binds the restore to an accepted member rebuild. It
	// requires SeedFromMaster, the rebuild's source, and ExpectedMember, the
	// member being rebuilt. Before it touches the target or reads the artifact
	// the manager asks the source's Instance Manager for its role, and goes
	// on only on a fresh answer that the source is the active master; the
	// artifact's manifest must then carry the same rebuild. Empty for any
	// other restore, which works as it does without the field.
	Rebuild *RebuildBinding `json:"rebuild,omitempty"`
}

// restoreExpectation is what the artifact of req must say about itself
// before anything is downloaded into staging or registered (ADR-0008
// artifact trust, #276). Every restore takes a full backup of req's
// database and engine version. A member seeded from a running master
// follows that master from the position of its backup, so the backup must
// have been taken on that master, as master, and, when the request names
// it, in this cluster. A restore into a new cluster takes a backup of
// another cluster, taken on a standby or the master. engine is the version
// of the engine that will restore it (RestoreRoots.EngineVersion), which the
// artifact's engine version must share a series with.
func restoreExpectation(req RestoreRequest, engine string) ManifestExpectation {
	// A full backup is the only level a restore takes: restoredb of a level 1
	// or 2 backup needs the backups it builds on, which an artifact does not
	// carry, and the operator takes full backups only (CubridBackupFull).
	fullBackup := 0
	exp := ManifestExpectation{Database: req.Database, CubridVersion: engine, Level: &fullBackup}
	if req.SeedFromMaster != "" {
		exp.RequireSourceRole = string(RoleMaster)
		exp.SourceInstance = req.SeedFromMaster
		exp.ClusterUID = req.ExpectedClusterUID
	}
	exp.Rebuild = req.Rebuild
	return exp
}

// RestoreRoots are the only directories a restore may touch, set from the
// manager's own configuration, never from a request (#119): TargetDir must be
// Target itself, and StagingDir must be one directory directly below Staging.
type RestoreRoots struct {
	// Target is the database root, $CUBRID_DATABASES.
	Target string
	// Staging is the parent of per-restore staging directories.
	Staging string
	// Host is the host column of the databases.txt entry a restore writes:
	// the HA member list for an HA member (docs/poc/RESULTS.md, POC-13).
	// Empty means this member's own host name.
	Host string
	// Member is this member's own name, its Pod's host name, which a request
	// that names its member (ExpectedMember) must name. Empty when the
	// manager could not read it; a request that names a member is then
	// refused.
	Member string
	// Owner is the ID of the durable operation this restore runs for. The
	// database directory is marked with it, and the mark is left for the
	// operation to clear once it has durably completed, so that a later
	// attempt can tell an unfinished restore of its own from someone's data.
	// Empty writes no marker.
	Owner string
	// EngineVersion is the version of the engine this member runs, as the
	// manager read it from cubrid_rel. A restore is refused without it: the
	// artifact's engine is compared with this one (ADR-0011).
	EngineVersion string
	// BeforeRestore, when set, runs once the artifact is verified and staged,
	// right before the target is registered and restoredb runs. An error
	// from it stops the restore there (#598).
	BeforeRestore func() error
	// AfterRestore, when set, runs on the stopped database once restoredb (or
	// restoreslave) has succeeded, before Restore returns. An error from it
	// fails the restore, which then takes the registration and the directory
	// back as a failed restoredb does (#804).
	AfterRestore func(ctx context.Context) error
}

// RestoreResult reports a completed restore (ADR-0008).
type RestoreResult struct {
	Database      string `json:"database"`
	CubridVersion string `json:"cubridVersion"`
	ManifestURI   string `json:"manifestURI"`
}

// ErrTargetHoldsDatabase is the ADR-0008 wrong-target guard's refusal: the
// target already holds the database. A restore of the same request is
// refused there again, whatever is retried, until a person changes what the
// target holds (#798).
var ErrTargetHoldsDatabase = errors.New("the target already holds the database")

// ErrWrongMember refuses a restore whose request names another member than
// this one (RestoreRequest.ExpectedMember).
var ErrWrongMember = errors.New("the restore names another member")

// Restore verifies the artifact's trust (ADR-0007/0008), downloads its objects
// to staging, registers the database at the empty target and runs
// `cubrid restoredb -u -B` into it.
// It refuses to overwrite a pre-existing DB (wrong-target guard) and never
// reports success unless restoredb succeeds against a verified artifact.
func Restore(ctx context.Context, cli CLI, store ObjectStore, roots RestoreRoots, req RestoreRequest) (result RestoreResult, err error) {
	// Everything below is checked before anything is read, written or run, so a
	// rejected request leaves no side effects (#119). From here on only the
	// paths confine builds from the manager's roots are used, never the
	// request's fields.
	if err := validateRestoreRequest(req); err != nil {
		return RestoreResult{}, err
	}
	if err := checkRestoreMember(req, roots.Member); err != nil {
		return RestoreResult{}, err
	}
	targetDir, stagingDir, err := confine(req, roots)
	if err != nil {
		return RestoreResult{}, err
	}
	// Only an HA member can be restored as the slave of a master; roots.Host
	// is the HA member list, which the manager sets for such a member.
	if req.SeedFromMaster != "" && roots.Host == "" {
		return RestoreResult{}, fmt.Errorf("seedFromMaster %q was given, but this member is not an HA member", req.SeedFromMaster)
	}
	if err := checkRestoreEngine(roots.EngineVersion, req.ExpectedCubridVersion); err != nil {
		return RestoreResult{}, err
	}

	// ADR-0008 wrong-target guard: restore only into an empty target. A
	// pre-existing DB volume, or the database already registered in the
	// target's databases.txt, is a hard block, never dropped or overwritten.
	if hasExistingDB(targetDir, req.Database) {
		return RestoreResult{}, fmt.Errorf("target %s already holds database %q; refusing to overwrite (ADR-0008): %w",
			targetDir, req.Database, ErrTargetHoldsDatabase)
	}
	registered, err := registeredInDatabasesTxt(targetDir, req.Database)
	if err != nil {
		return RestoreResult{}, err
	}
	if registered {
		return RestoreResult{}, fmt.Errorf("database %q is already registered in %s; refusing to overwrite (ADR-0008): %w",
			req.Database, filepath.Join(targetDir, databasesTxt), ErrTargetHoldsDatabase)
	}

	// This attempt stages into a directory of its own, created empty below
	// the staging directory, so restoredb is given the objects this attempt
	// verified and nothing else: a file that an earlier attempt, another
	// seed source or a killed process left in the staging directory was not
	// checked against this manifest and is not in it (#866). The attempt's
	// directory is removed when the restore returns, and the staging
	// directory too when this restore created it and nothing else is in it;
	// nothing else in the staging directory is changed. Both are always
	// strictly below roots.Staging.
	attemptDir, err := restoreAttemptDir(stagingDir, roots.Owner)
	if err != nil {
		return RestoreResult{}, err
	}
	if _, err := os.Lstat(attemptDir); !os.IsNotExist(err) {
		return RestoreResult{}, fmt.Errorf("the staging directory %s of this restore attempt already exists (err=%v); it is not reused", attemptDir, err)
	}
	_, statErr := os.Stat(stagingDir)
	created := os.IsNotExist(statErr)
	defer func() {
		_ = os.RemoveAll(attemptDir)
		if created {
			_ = os.Remove(stagingDir)
		}
	}()

	// Every object is read once, into the attempt's directory, and checked
	// against the manifest as it is written: what restoredb reads below is
	// what was verified, not a second copy (#195).
	exp := restoreExpectation(req, roots.EngineVersion)
	manifest, err := stageArtifact(ctx, store, req.Bucket, req.Prefix, exp, attemptDir)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("artifact verification failed: %w", err)
	}
	if roots.BeforeRestore != nil {
		if err := roots.BeforeRestore(); err != nil {
			return RestoreResult{}, err
		}
	}

	// restoredb needs the database registered at its target, and -u to place
	// the volumes there instead of at the paths recorded in the backup
	// (docs/poc/RESULTS.md, POC-11). A failed restore takes the registration
	// and the directory back, so a retry finds an empty target again.
	unregister, err := registerRestoreTarget(targetDir, req.Database, roots.Host, roots.Owner)
	if err != nil {
		return RestoreResult{}, err
	}
	backupDir := filepath.Join(attemptDir, "backup")
	// A member seeded from a running master is restored with restoreslave,
	// which also writes the replication catalog from the backup: the member
	// then applies the master's log from the backup's position. With a plain
	// restoredb it would start at the master's current position and never
	// receive what was committed in between (docs/poc/RESULTS.md, POC-14).
	command := []string{"restoredb", "-u", "-B", backupDir, req.Database}
	if req.SeedFromMaster != "" {
		command = []string{"restoreslave", "-u", "-s", "master", "-m", req.SeedFromMaster, "-B", backupDir, req.Database}
	}
	out, err := cli.Run(ctx, "cubrid", command...)
	if err != nil {
		unregister()
		return RestoreResult{}, fmt.Errorf("%s failed: %w: %s", command[0], err, out)
	}
	if roots.AfterRestore != nil {
		if err := roots.AfterRestore(ctx); err != nil {
			unregister()
			return RestoreResult{}, err
		}
	}

	return RestoreResult{
		Database:      req.Database,
		CubridVersion: manifest.CubridVersion,
		ManifestURI:   fmt.Sprintf("s3://%s/%s", req.Bucket, path.Join(req.Prefix, ManifestObjectName)),
	}, nil
}

// checkRestoreEngine refuses a restore on a member whose engine version is
// not known or cannot be reduced to a series, and, when the request declares
// a version, on one whose engine is of another series than declared
// (ADR-0011). A request without a declared version is checked against the
// member's engine alone, which the artifact is then compared with.
func checkRestoreEngine(engine, declared string) error {
	series := EngineSeries(engine)
	if series == "" {
		return fmt.Errorf("the engine version of this member is not known (%q); a restore needs it to check the artifact (ADR-0011)", engine)
	}
	if declared != "" && EngineSeries(declared) != series {
		return fmt.Errorf("this member runs engine %s, which is not of the declared version %q", engine, declared)
	}
	return nil
}

// databasesTxt is CUBRID's database location file in $CUBRID_DATABASES.
const databasesTxt = "databases.txt"

// databaseNamePattern is a database name that cannot carry a path: a letter,
// then letters, digits or underscores, 17 characters at most. CUBRID 11.4
// does not create a database with a longer name (docs/poc/RESULTS.md,
// POC-24). A stored operation record is checked against it too
// (decodeLocked, #865): a record whose database fails it is unreadable, so
// loosening this rule later must keep records written under it readable.
var databaseNamePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,16}$`)

// hostLabelPattern is a DNS label, the form of an HA member's host name
// (ADR-0004): lower-case letters, digits and hyphens, at most 63 characters,
// not starting or ending with a hyphen.
var hostLabelPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// validateRestoreRequest rejects a request that could restore somewhere other
// than an explicit, separate target (#119): every field is required, the
// database name cannot carry a path, and the staging and target directories are
// clean absolute paths, not the filesystem root, and do not contain each other.
func validateRestoreRequest(req RestoreRequest) error {
	if req.Database == "" || req.Bucket == "" || req.Prefix == "" || req.StagingDir == "" || req.TargetDir == "" {
		return fmt.Errorf("database, bucket, prefix, stagingDir and targetDir are required")
	}
	if !databaseNamePattern.MatchString(req.Database) {
		return fmt.Errorf("database name %q is not a plain identifier", req.Database)
	}
	// The master's name becomes a command argument and an HA host name.
	if req.SeedFromMaster != "" && !hostLabelPattern.MatchString(req.SeedFromMaster) {
		return fmt.Errorf("seedFromMaster %q is not a host name (a DNS label)", req.SeedFromMaster)
	}
	if req.ExpectedMember != "" && !hostLabelPattern.MatchString(req.ExpectedMember) {
		return fmt.Errorf("expectedMember %q is not a host name (a DNS label)", req.ExpectedMember)
	}
	// A rebuild restore is a seed restore from the rebuild's source into the
	// member being rebuilt, which are two different members.
	if r := req.Rebuild; r != nil {
		if err := r.validate(); err != nil {
			return err
		}
		if req.SeedFromMaster == "" || req.ExpectedMember == "" {
			return errors.New("rebuild needs seedFromMaster, the rebuild's source, and expectedMember, the member being rebuilt")
		}
		if req.SeedFromMaster == req.ExpectedMember {
			return fmt.Errorf("rebuild names %q both as its source and as the member being rebuilt", req.ExpectedMember)
		}
	}
	for name, dir := range map[string]string{"targetDir": req.TargetDir, "stagingDir": req.StagingDir} {
		if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == string(filepath.Separator) {
			return fmt.Errorf("%s %q must be a clean absolute path other than the root", name, dir)
		}
	}
	if within(req.StagingDir, req.TargetDir) || within(req.TargetDir, req.StagingDir) {
		return fmt.Errorf("stagingDir %q and targetDir %q must not contain each other", req.StagingDir, req.TargetDir)
	}
	return nil
}

// checkRestoreMember refuses a request that names another member than member,
// this manager's own name, with ErrWrongMember. A manager that does not know
// its own name cannot show that it is the member named, and refuses too. A
// request that names no member is not checked.
func checkRestoreMember(req RestoreRequest, member string) error {
	switch {
	case req.ExpectedMember == "" || req.ExpectedMember == member:
		return nil
	case member == "":
		return fmt.Errorf("%w: the restore names member %q, but this manager does not know its own member name",
			ErrWrongMember, req.ExpectedMember)
	}
	return fmt.Errorf("%w: the restore names member %q, but this is member %q", ErrWrongMember, req.ExpectedMember, member)
}

// stagingNamePattern is one path element: no separator and no "..".
var stagingNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// confine maps the request's directories onto the manager's roots and returns
// paths built from those roots, so nothing after this point uses a path taken
// from the request: the target must be roots.Target itself, and the staging
// directory one plain name directly below roots.Staging.
func confine(req RestoreRequest, roots RestoreRoots) (targetDir, stagingDir string, err error) {
	for _, root := range []string{roots.Target, roots.Staging} {
		if root == "" || !filepath.IsAbs(root) || filepath.Clean(root) != root || root == string(filepath.Separator) {
			return "", "", fmt.Errorf("restore root %q is not configured as a clean absolute path", root)
		}
	}
	if filepath.Clean(req.TargetDir) != roots.Target {
		return "", "", fmt.Errorf("targetDir %q must be the database root %q", req.TargetDir, roots.Target)
	}
	staging := filepath.Clean(req.StagingDir)
	name := filepath.Base(staging)
	if filepath.Dir(staging) != roots.Staging || !stagingNamePattern.MatchString(name) {
		return "", "", fmt.Errorf("stagingDir %q must be one directory directly below %q", req.StagingDir, roots.Staging)
	}
	return roots.Target, filepath.Join(roots.Staging, name), nil
}

// restoreAttemptDir is the directory one restore attempt stages its
// artifact in, directly below the staging directory: named after the
// operation the restore runs for, owner, or "attempt" when it runs for none.
// The manager removes the directory of an operation that has ended
// (reclaimRestoreAttempts).
func restoreAttemptDir(stagingDir, owner string) (string, error) {
	name := owner
	if name == "" {
		name = "attempt"
	}
	if !stagingNamePattern.MatchString(name) {
		return "", fmt.Errorf("the restore's operation ID %q cannot name a staging directory", owner)
	}
	return filepath.Join(stagingDir, name), nil
}

// within reports whether target is dir or lies below it.
func within(target, dir string) bool {
	rel, err := filepath.Rel(dir, target)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// registeredInDatabasesTxt reports whether targetDir's databases.txt already
// lists database. A missing file means nothing is registered.
func registeredInDatabasesTxt(targetDir, database string) (bool, error) {
	f, err := os.Open(filepath.Join(targetDir, databasesTxt)) // #nosec G304 -- targetDir is validated above
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read %s: %w", databasesTxt, err)
	}
	defer func() { _ = f.Close() }()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if fields := strings.Fields(line); fields[0] == database {
			return true, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return false, fmt.Errorf("read %s: %w", databasesTxt, err)
	}
	return false, nil
}

// registerRestoreTarget creates <targetDir>/<database> and registers the
// database there in databases.txt, in the form `cubrid createdb` writes. The
// caller has checked that neither exists. The returned function undoes both:
// it removes the directory and this database's line of databases.txt, and
// removes databases.txt if this call created it and it registers nothing
// else.
//
// Every file operation goes through an os.Root opened on targetDir, so
// nothing here can reach outside the manager's database root whatever the
// database name is.
func registerRestoreTarget(targetDir, database, host, owner string) (undo func(), err error) {
	if !databaseNamePattern.MatchString(database) {
		return nil, fmt.Errorf("database name %q is not a plain identifier", database)
	}
	if host == "" {
		host, err = os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("host name for %s: %w", databasesTxt, err)
		}
	}
	root, err := os.OpenRoot(targetDir)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", targetDir, err)
	}
	defer func() { _ = root.Close() }()

	databasesTxtMu.Lock()
	defer databasesTxtMu.Unlock()
	before, err := root.ReadFile(databasesTxt)
	existed := err == nil
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("read %s: %w", databasesTxt, err)
	}
	if err := root.Mkdir(database, 0o750); err != nil {
		return nil, fmt.Errorf("create %s in %s: %w", database, targetDir, err)
	}
	if err := markOwned(root, database, owner); err != nil {
		_ = root.RemoveAll(database)
		return nil, err
	}
	// createdb makes the lob directory the entry names; restoredb does not,
	// and a LOB write fails without it (docs/poc/RESULTS.md, POC-12).
	if err := root.Mkdir(filepath.Join(database, "lob"), 0o750); err != nil {
		_ = root.RemoveAll(database)
		return nil, fmt.Errorf("create %s/lob in %s: %w", database, targetDir, err)
	}
	if err := syncDir(root, database); err != nil {
		_ = root.RemoveAll(database)
		return nil, err
	}
	// The undo removes only this database's line: another database may have
	// been registered since. A databases.txt that this call created goes
	// again once nothing else is registered in it.
	//
	// It goes in reclaimIncomplete's order. The registration goes first,
	// while the marker still proves whose the directory is; the directory
	// then leaves the database's name in one rename, and only then is it
	// removed. A removal stopped partway, as a crash would stop it, may take
	// the marker before the volumes, and a directory still registered under
	// its name without its marker is one the entrypoint starts and every
	// later restore refuses. When the unregistration fails and the database
	// is still registered, or that cannot be read, the directory stays marked
	// under its name: the entrypoint never starts a marked database, and the
	// next attempt's reclaimIncomplete unregisters and removes it. Moving it
	// aside then would leave the database registered with no directory and no
	// marker, which every later restore refuses. When the line is gone
	// although the write reported a failure (its directory sync failed), the
	// move aside goes on. When the move aside or its sync fails, the rest is
	// left to reclaimIncomplete as well: the directory is then still marked
	// under its name, or already moved aside.
	undoLocked := func(root *os.Root) {
		if err := unregisterDatabaseLocked(root, database, !existed); err != nil {
			if still, rerr := registeredInDatabasesTxt(targetDir, database); rerr != nil || still {
				return
			}
		}
		tomb := reclaimDir(database)
		if err := root.Rename(database, tomb); err != nil {
			return
		}
		if err := syncDir(root, "."); err != nil {
			return
		}
		_ = removeTree(root, tomb)
	}
	undo = func() {
		root, err := os.OpenRoot(targetDir)
		if err != nil {
			return
		}
		defer func() { _ = root.Close() }()
		databasesTxtMu.Lock()
		defer databasesTxtMu.Unlock()
		undoLocked(root)
	}

	dbDir := filepath.Join(targetDir, database)
	content := string(before)
	if content != "" && !strings.HasSuffix(content, "\n") {
		content += "\n"
	}
	content += fmt.Sprintf("%s\t\t%s\t%s\t%s\tfile:%s\n", database, dbDir, host, dbDir, filepath.Join(dbDir, "lob"))
	if err := replaceFile(root, databasesTxt, []byte(content)); err != nil {
		undoLocked(root)
		return nil, fmt.Errorf("register %s in %s: %w", database, databasesTxt, err)
	}
	return undo, nil
}

// hasExistingDB reports whether targetDir already contains the database's main
// volume, indicating a populated DB that must not be overwritten.
func hasExistingDB(targetDir, database string) bool {
	if _, err := os.Stat(filepath.Join(targetDir, database)); err == nil {
		return true
	}
	return false
}

// stageArtifact reads the artifact's manifest, checks it, and downloads each
// object it lists into stagingDir exactly once, verifying size and SHA-256 of
// the bytes as they are written. stagingDir must not exist: it is created
// once the manifest is accepted, so it holds only what this call staged. It returns only when every staged file
// matches the manifest; a file that does not is removed.
//
// The manifest comes from the bucket and is not trusted for paths: a key must
// be a clean path below backup/, and files are created through an os.Root on
// the staging directory, so neither a key nor a symbolic link inside the
// directory can place a file outside it.
func stageArtifact(ctx context.Context, store ObjectStore, bucket, prefix string, exp ManifestExpectation, stagingDir string) (BackupManifest, error) {
	data, err := readObject(ctx, store, bucket, path.Join(prefix, ManifestObjectName), MaxManifestBytes)
	if err != nil {
		return BackupManifest{}, fmt.Errorf("read manifest: %w", err)
	}
	manifest, err := ParseManifest(data)
	if err != nil {
		return BackupManifest{}, err
	}
	if err := manifest.Verify(exp); err != nil {
		return BackupManifest{}, err
	}
	// All keys are checked before anything is written.
	if err := manifest.ValidateObjectKeys(); err != nil {
		return BackupManifest{}, err
	}

	// The directory is created here, empty, and never reused: nothing in it
	// was not staged and verified by this call.
	if err := os.MkdirAll(filepath.Dir(stagingDir), 0o750); err != nil {
		return BackupManifest{}, fmt.Errorf("create the staging directory: %w", err)
	}
	if err := os.Mkdir(stagingDir, 0o750); err != nil {
		return BackupManifest{}, fmt.Errorf("create the staging directory: %w", err)
	}
	root, err := os.OpenRoot(stagingDir)
	if err != nil {
		return BackupManifest{}, fmt.Errorf("open the staging directory: %w", err)
	}
	defer func() { _ = root.Close() }()
	if err := checkStagingSpace(manifest, root, stagingDir); err != nil {
		return BackupManifest{}, err
	}
	for _, obj := range manifest.Objects {
		if err := stageObject(ctx, store, bucket, prefix, obj, root); err != nil {
			return BackupManifest{}, err
		}
	}
	return manifest, nil
}

// stagingFreeBytes returns the bytes an unprivileged writer can still use on
// the file system that holds dir. Tests replace it.
// Tests that replace it must not run in parallel.
var stagingFreeBytes = func(dir string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return st.Bavail * uint64(st.Bsize), nil //nolint:gosec // Bsize is a positive block size
}

// checkStagingSpace refuses a restore whose manifest declares more bytes than
// the staging volume can still hold, before any object is downloaded. A file
// already staged in root under one of the manifest's keys is overwritten, so
// its size counts as free; a restore stages into a new directory (#866), so
// for it there is none. The check does not reserve the
// space: it only refuses a restore that cannot fit when it starts.
func checkStagingSpace(manifest BackupManifest, root *os.Root, stagingDir string) error {
	free, err := stagingFreeBytes(stagingDir)
	if err != nil {
		return fmt.Errorf("read the free space of the staging directory: %w", err)
	}
	var reusable uint64
	for _, obj := range manifest.Objects {
		if fi, err := root.Lstat(filepath.FromSlash(obj.Key)); err == nil && fi.Mode().IsRegular() {
			reusable += uint64(fi.Size()) //nolint:gosec // a regular file's size is not negative
		}
	}
	need := uint64(manifest.TotalSize()) //nolint:gosec // ParseManifest refuses negative sizes and overflow
	if need > free+reusable {
		return fmt.Errorf("the backup's objects need %d bytes, but the staging volume has %d bytes free", need, free+reusable)
	}
	return nil
}

// stageObject downloads one object into the staging root and checks what was
// written against the manifest entry. It writes at most one byte more than the
// entry's size: a longer body fails as soon as that byte arrives, the rest of
// it is not read, and the incomplete file is removed, so a store that returns
// more than the manifest declares cannot fill the staging volume.
func stageObject(ctx context.Context, store ObjectStore, bucket, prefix string, obj ManifestObject, root *os.Root) (err error) {
	name := filepath.FromSlash(obj.Key)
	if err := root.MkdirAll(filepath.Dir(name), 0o750); err != nil {
		return fmt.Errorf("stage directory for %s: %w", obj.Key, err)
	}
	r, err := store.Get(ctx, bucket, path.Join(prefix, obj.Key))
	if err != nil {
		return fmt.Errorf("download %s: %w", obj.Key, err)
	}
	defer func() { _ = r.Close() }()
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("create staged %s: %w", obj.Key, err)
	}
	defer func() {
		_ = f.Close()
		if err != nil {
			_ = root.Remove(name)
		}
	}()

	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(f, hash), io.LimitReader(r, beyond(obj.SizeBytes)))
	if err != nil {
		return fmt.Errorf("write staged %s: %w", obj.Key, err)
	}
	if size > obj.SizeBytes {
		return fmt.Errorf("object %s is larger than its manifest size %d", obj.Key, obj.SizeBytes)
	}
	if size != obj.SizeBytes {
		return fmt.Errorf("object %s size %d does not match manifest %d", obj.Key, size, obj.SizeBytes)
	}
	if sum := hex.EncodeToString(hash.Sum(nil)); sum != obj.SHA256 {
		return fmt.Errorf("object %s checksum mismatch", obj.Key)
	}
	return nil
}
