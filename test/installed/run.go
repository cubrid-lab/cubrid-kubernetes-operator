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

// Package installed runs a namespace-scoped SQL connection smoke against an
// existing Operator. It never installs or removes shared infrastructure.
package installed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/internal/instancemanager"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/sqlcheck"
)

const (
	laneName          = "lab-installed-smoke"
	scenarioID        = "LAB00"
	clusterName       = "smoke"
	databaseName      = "appdb"
	databaseContainer = "cubrid"
	recordFile        = "LAB00/record.json"
	// installedManagedBy labels the namespace an installed command creates,
	// and the lab's object store admits that label (installed-ha.md).
	installedManagedBy = "cubrid-installed-smoke"
)

// NamespaceMode selects who owns the namespace lifecycle.
// Empty retains the fresh namespace default.
type NamespaceMode string

const (
	FreshNamespace        NamespaceMode = "fresh"
	PreallocatedNamespace NamespaceMode = "preallocated"
)

// Config selects the installed target and bounded evidence run.
type Config struct {
	NamespaceMode                                      NamespaceMode
	NamespaceUID, OwnerConfigMap, OwnerUID, OwnerNonce string
	Namespace, OperatorNamespace, OperatorDeployment   string
	OperatorImage, InstanceManagerImage, Commit        string
	StorageClass, EvidenceDir, Level, ClusterUID       string
	Timeout, CleanupTimeout, Poll                      time.Duration
	// MinNodeFreeSpace is the free space, in bytes, every schedulable node
	// must have before the run creates anything; zero reads none
	// (checkNodeFreeSpace).
	MinNodeFreeSpace int64
	// MinNodeFreeMemory is the memory, in bytes, kubelet must report
	// available on every schedulable node before the run creates anything;
	// zero reads none (checkNodeFreeSpace).
	MinNodeFreeMemory int64
	// MemberMemoryRequest and MemberCPURequest are set as
	// spec.resources.requests of every cluster the run creates; both must be
	// positive, so that no member of a run is invisible to the scheduler.
	MemberMemoryRequest, MemberCPURequest resource.Quantity
}

// Runner uses an API client and command runner bound to the same target.
type Runner struct {
	Client   client.Client
	Command  func(context.Context, ...string) (string, error)
	Redactor *evidence.Redactor
	// read is Command for output that is parsed: it returns standard output
	// alone. nil selects Command.
	read func(context.Context, ...string) (string, error)
	// host runs a shell script on the run's host with extra environment;
	// nil selects hostCommand. S04 runs the lab's VM controls with it.
	host func(ctx context.Context, script string, env []string) (string, error)
	// forward opens a port-forward to port of a Service and returns the local
	// address and a func that ends it (Target.forward). S11 reaches the
	// object store through it.
	forward func(ctx context.Context, namespace, service, port string) (string, func(), error)
	// openStore returns the run's own client of the object store at endpoint;
	// nil selects minio-go.
	openStore func(endpoint, accessKey, secretKey string, secure bool) (objectStore, error)
	// podLogs opens a container's log through the API server; S11 searches
	// the installed manager's and the Instance Manager's logs with it.
	podLogs podLogReader
	// followLogs opens a container's log through the API server and follows
	// it until the container ends or ctx does, without the bound on one read
	// that podLogs has; S11 graceful-stop records the log of a member Pod it
	// deletes with it.
	followLogs podLogReader
	// execStream runs kubectl with args and returns its standard output as
	// it is written; Close ends the process. S11 graceful-stop samples a
	// member's processes through it.
	execStream func(ctx context.Context, args ...string) (io.ReadCloser, error)
	// maxLogBytes bounds what S11 reads of one container instance's log;
	// zero selects defaultMaxLogBytes.
	maxLogBytes int64
	// soakClock is the clock the soak schedules its checks by; nil selects
	// the wall clock.
	soakClock soakClock
}

type sqlStep struct {
	Statement string `json:"statement"`
	Output    string `json:"output"`
	Error     string `json:"error,omitempty"`
}

type record struct {
	RunID                 string          `json:"runId"`
	Namespace             string          `json:"namespace"`
	NamespaceUID          string          `json:"namespaceUID,omitempty"`
	ClusterUID            string          `json:"clusterUID,omitempty"`
	KubernetesClusterUID  string          `json:"kubernetesClusterUID"`
	SelectedCommit        string          `json:"selectedCommit"`
	ExpectedOperatorImage string          `json:"expectedOperatorImage"`
	ExpectedInstanceImage string          `json:"expectedInstanceManagerImage"`
	StorageClass          string          `json:"storageClass"`
	StorageProvisioner    string          `json:"storageProvisioner,omitempty"`
	HarnessBuild          harnessBuild    `json:"harnessBuild"` // the command that made the run
	Operator              managerIdentity `json:"operator"`
	OperatorAfter         managerIdentity `json:"operatorAfter"`
	Database              imageIdentity   `json:"database"`
	SQL                   []sqlStep       `json:"sql"`
	// SQLFailureState is what was read from the database Pod when a csql
	// statement failed or printed -199 and -111, before cleanup. It never
	// changes the verdict.
	SQLFailureState *sqlFailureState `json:"sqlFailureState,omitempty"`
	Cleanup         string           `json:"cleanup"`
	NamespaceMode   NamespaceMode    `json:"namespaceMode"`
	OwnershipEpoch  *ownershipEpoch  `json:"ownershipEpoch,omitempty"`
	CleanupScope    string           `json:"cleanupScope"`
	RetainedPVCs    []pvcIdentity    `json:"retainedPVCs"`
	FixtureReusable *bool            `json:"fixtureReusable,omitempty"`
	ResetRequired   *bool            `json:"resetRequired,omitempty"`
	// NodeFreeBytes is the free space each schedulable node reported before
	// the run created anything, when a minimum was set.
	NodeFreeBytes map[string]int64 `json:"nodeFreeBytes,omitempty"`
	// NodeAvailableMemoryBytes is the memory each schedulable node reported
	// available before the run created anything, when a minimum was set.
	NodeAvailableMemoryBytes map[string]int64 `json:"nodeAvailableMemoryBytes,omitempty"`
	// UnschedulableMembers are the members the scheduler could not place
	// when the wait for them ended, with its message (blockOnUnschedulable).
	UnschedulableMembers []unschedulableMember `json:"unschedulableMembers,omitempty"`
	// ManagerChangedAtCleanup is set when preallocated cleanup saw a manager
	// incarnation other than the recorded one. The run then fails.
	ManagerChangedAtCleanup bool `json:"managerChangedAtCleanup,omitempty"`
}

// recordCleanup records the cleanup outcome and returns what fails the run
// because of it. Preallocated cleanup tolerates another manager incarnation;
// the run does not.
func recordCleanup(rec *record, cleanupErr error) error {
	rec.Cleanup = "complete"
	var err error
	if cleanupErr != nil {
		rec.Cleanup = cleanupErr.Error()
		err = fmt.Errorf("scoped cleanup: %w", cleanupErr)
	}
	if rec.ManagerChangedAtCleanup {
		err = errors.Join(err, errors.New("candidate manager incarnation changed before cleanup completed"))
	}
	return err
}

var smokeReleaseTag = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)

// validSmokeImage also accepts the installer's release tag paired with a
// mandatory digest. Only the syntax check sees a tag-free copy. Deployment
// and Pod comparisons and the retained record use the original reference.
func validSmokeImage(image, commit string) bool {
	if evidence.ValidPinnedImage(image, commit) {
		return true
	}
	name, digest, found := strings.Cut(image, "@sha256:")
	colon := strings.LastIndexByte(name, ':')
	if !found || colon < 0 || !smokeReleaseTag.MatchString(name[colon+1:]) {
		return false
	}
	return evidence.ValidDigestImage(name[:colon] + "@sha256:" + digest)
}

func (c Config) validateSmoke() error {
	if c.NamespaceMode == FreshNamespace {
		return c.validateWithImages(validSmokeImage)
	}
	return c.validate()
}

func (c Config) validate() error {
	return c.validateWithImages(evidence.ValidPinnedImage)
}

func (c Config) validateWithImages(validImage func(string, string) bool) error {
	if c.ClusterUID == "" {
		return errors.New("the expected kube-system namespace UID is required to identify the target cluster")
	}
	if c.NamespaceMode != "" && c.NamespaceMode != FreshNamespace && c.NamespaceMode != PreallocatedNamespace {
		return errors.New("namespace mode must be fresh or preallocated")
	}
	if len(validation.IsDNS1123Label(c.Namespace)) != 0 {
		return errors.New("a valid explicit namespace is required")
	}
	if c.NamespaceMode == PreallocatedNamespace {
		if c.NamespaceUID == "" || c.OwnerUID == "" || c.OwnerNonce == "" ||
			len(validation.IsDNS1123Subdomain(c.OwnerConfigMap)) != 0 {
			return errors.New("preallocated mode requires namespace UID, owner ConfigMap name/UID and nonce")
		}
	} else {
		if !strings.HasPrefix(c.Namespace, "cubrid-lab-") || c.Namespace == c.OperatorNamespace {
			return errors.New("a fresh cubrid-lab- namespace distinct from the Operator namespace is required")
		}
		if c.NamespaceUID != "" || c.OwnerConfigMap != "" || c.OwnerUID != "" || c.OwnerNonce != "" {
			return errors.New("external ownership inputs require explicit preallocated mode")
		}
	}
	if len(validation.IsDNS1123Label(c.OperatorNamespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(c.OperatorDeployment)) != 0 ||
		len(validation.IsDNS1123Subdomain(c.StorageClass)) != 0 {
		return errors.New("explicit Operator namespace/deployment and StorageClass names are required")
	}
	if !regexp.MustCompile(`^[a-f0-9]{40}$`).MatchString(c.Commit) {
		return errors.New("the selected commit must be a full lowercase Git SHA")
	}
	for _, image := range []string{c.OperatorImage, c.InstanceManagerImage} {
		if !validImage(image, c.Commit) {
			return errors.New("expected images must be pinned by digest or tagged main-<selected commit>")
		}
	}
	if err := c.validateBudgets(); err != nil {
		return err
	}
	if c.Level != "kind" && c.Level != "vm-lab" && c.Level != "unit" {
		return errors.New("an explicit evidence environment level is required")
	}
	return nil
}

// validateBudgets checks the run's durations, the minimum free space and
// memory a node must have, and the requests of the run's members.
// smokeLane returns the lane of a connection smoke run and the variant of
// the scenario it requires.
func (c Config) smokeLane() (string, string) {
	if c.NamespaceMode == PreallocatedNamespace {
		return preallocatedLane, "preallocated"
	}
	return laneName, ""
}

// smokeRequirements declares a complete smoke lane independently of the run's
// reported evidence level, returning its existing legacy result identity.
func (c Config) smokeRequirements() ([]evidence.Requirement, error) {
	lane, _ := c.smokeLane()
	key := "installed-standalone-sql-smoke"
	if c.NamespaceMode == PreallocatedNamespace {
		key = "installed-preallocated-standalone-smoke"
	}
	requirements, err := evidence.RequirementsForKeys(lane, evidence.LevelVMLab, key)
	if err != nil {
		return nil, fmt.Errorf("declare installed smoke requirements: %w", err)
	}
	return requirements, nil
}

func (c Config) validateBudgets() error {
	if c.Timeout <= 0 || c.CleanupTimeout <= 0 || c.Poll <= 0 {
		return errors.New("run, cleanup and poll durations must be positive")
	}
	if c.MinNodeFreeSpace < 0 || c.MinNodeFreeMemory < 0 {
		return errors.New("the minimum free space and available memory of a node must not be negative")
	}
	if c.MemberMemoryRequest.Sign() <= 0 || c.MemberCPURequest.Sign() <= 0 {
		return errors.New("the memory and CPU requests of a member must be positive")
	}
	return nil
}

// Run uses the installed manager as read-only infrastructure. The only
// cluster-scoped write is creation/deletion of this run's own namespace.
func (r *Runner) Run(ctx context.Context, cfg Config) (runErr error) {
	if cfg.NamespaceMode == "" {
		cfg.NamespaceMode = FreshNamespace
	}
	requirements, declarationErr := cfg.smokeRequirements()
	if err := errors.Join(declarationErr, cfg.validateSmoke()); err != nil {
		return err
	}
	if r.Client == nil || r.Command == nil {
		return errors.New("a target client and command runner are required")
	}
	if err := evidence.RequireEmptyDir(cfg.EvidenceDir); err != nil {
		return err
	}
	redactor := r.Redactor
	if redactor == nil {
		redactor = evidence.NewRedactor()
	}
	rec := record{RunID: string(uuid.NewUUID()), Namespace: cfg.Namespace, SelectedCommit: cfg.Commit,
		ExpectedOperatorImage: cfg.OperatorImage, ExpectedInstanceImage: cfg.InstanceManagerImage,
		StorageClass: cfg.StorageClass, SQL: []sqlStep{}, Cleanup: "not owned", HarnessBuild: readHarnessBuild(),
		NamespaceMode: cfg.NamespaceMode, CleanupScope: "namespace-uid", RetainedPVCs: []pvcIdentity{}}
	summary := evidence.Summary{RunID: rec.RunID, StartedAt: time.Now().UTC(),
		Environment: evidence.Environment{Level: cfg.Level, OperatorCommit: cfg.Commit,
			KubernetesVersion: evidence.Unknown, OperatorImageDigest: evidence.Unknown,
			CubridImageDigest: evidence.Unknown, EngineVersion: evidence.Unknown, ClientDriver: "csql"},
		Notes: []string{"Connection smoke against an installed Operator; no installation, VM fault or S00-S15 qualification",
			"Commit is selected by the campaign; actual runtime image identities are recorded separately",
			"A fresh namespace's cleanup waits until the volumes bound to its claims are deleted; a preallocated " +
				"namespace's retained volumes are not deleted",
			rec.HarnessBuild.note()}}
	lane, variant := cfg.smokeLane()
	if cfg.NamespaceMode == PreallocatedNamespace {
		rec.CleanupScope = ownedWorkloadsScope
		rec.FixtureReusable, rec.ResetRequired = new(false), new(true)
		rec.OwnershipEpoch = &ownershipEpoch{ConfigMap: cfg.OwnerConfigMap, UID: cfg.OwnerUID, Nonce: cfg.OwnerNonce}
		summary.Notes = append(summary.Notes, "Component SQL/owned-workload cleanup only; retained PVCs and ownership epoch "+
			"require separate fixture reset evidence")
	}
	summary.Plan(requirements, "connection smoke has not started")
	scenario := evidence.Scenario{ID: scenarioID, Variant: variant, Result: evidence.Blocked, NeverEvents: []string{}}
	var owned *corev1.Namespace
	var borrowed *namespaceGuard
	var created *databasev1alpha1.CubridCluster
	writeRecord := func() error {
		data, err := json.MarshalIndent(rec, "", "  ")
		if err != nil {
			return err
		}
		return redactor.WriteFile(cfg.EvidenceDir, recordFile, append(data, '\n'))
	}
	checkpoint := func() error {
		if err := writeRecord(); err != nil {
			return err
		}
		return summary.Checkpoint(cfg.EvidenceDir, redactor, lane, time.Now())
	}
	defer func() {
		cleaned := true
		if owned != nil || created != nil {
			cleanupErr := r.cleanupRun(cfg, owned, borrowed)
			cleaned = cleanupErr == nil
			scenario.CleanupSucceeded = &cleaned
			runErr = errors.Join(runErr, recordCleanup(&rec, cleanupErr))
		}
		if err := writeRecord(); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("write connection evidence: %w", err))
		} else {
			scenario.Evidence = []string{recordFile}
		}
		if runErr == nil {
			scenario.Result = evidence.Pass
			scenario.Reason = "committed SQL row read through the installed Operator's new cluster"
		} else {
			scenario.Result = unfinishedResult(owned != nil || created != nil,
				cleaned && !rec.ManagerChangedAtCleanup, runErr)
			scenario.Reason = runErr.Error()
		}
		summary.Record(scenario)
		summary.FinishedAt = time.Now().UTC()
		verdictLane := evidence.Lane{Name: lane, Required: requirements}
		runErr = errors.Join(runErr, summary.Conclude(cfg.EvidenceDir, redactor, verdictLane))
		if runErr != nil {
			runErr = errors.New(string(redactor.Redact([]byte(runErr.Error()))))
		}
	}()
	if err := checkpoint(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	if err := r.observeEnvironment(ctx, cfg, &rec, &summary.Environment); err != nil {
		return err
	}
	if err := checkpoint(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	runNamespace, borrowedGuard, err := r.prepareNamespace(ctx, cfg, &rec, false)
	if err != nil {
		return err
	}
	owned, borrowed = runNamespace, borrowedGuard
	guard := func(ctx context.Context) error { return r.requireOwned(ctx, owned, borrowed) }
	if err := checkpoint(); err != nil {
		return err
	}
	if err := guard(ctx); err != nil {
		return err
	}
	cluster := &databasev1alpha1.CubridCluster{ObjectMeta: metav1.ObjectMeta{Name: clusterName, Namespace: cfg.Namespace},
		Spec: databasev1alpha1.CubridClusterSpec{
			Version: "11.4", Image: &databasev1alpha1.CubridImage{Repository: cfg.InstanceManagerImage},
			Databases: []databasev1alpha1.CubridDatabase{{Name: databaseName}},
			Topology:  databasev1alpha1.CubridTopology{PromotableMembers: 1},
			Resources: cfg.memberResources(),
			Storage: databasev1alpha1.CubridStorage{Data: databasev1alpha1.CubridStorageSpec{
				Size: resource.MustParse("2Gi"), StorageClassName: &cfg.StorageClass}}}}
	if err := r.Client.Create(ctx, cluster); err != nil {
		return fmt.Errorf("create smoke cluster: %w", err)
	}
	if cluster.UID == "" {
		return errors.New("created smoke cluster has no observed UID")
	}
	created = cluster
	rec.ClusterUID = string(cluster.UID)
	if borrowed != nil {
		borrowed.cluster = cluster
	}
	database, err := r.waitDatabase(ctx, cfg, cluster, guard)
	if err != nil {
		if waitCut(ctx, err) {
			return r.blockOnUnschedulable(cfg.Namespace, []string{clusterName + "-0"}, &rec.UnschedulableMembers, err)
		}
		return err
	}
	rec.Database = database
	if borrowed != nil {
		borrowed.requireStorage = true
	}
	summary.Environment.CubridImageDigest = rec.Database.ImageID
	return r.checkSQL(ctx, cfg, guard, &rec, &summary.Environment, checkpoint)
}

func (r *Runner) observeEnvironment(ctx context.Context, cfg Config, rec *record, env *evidence.Environment) error {
	system := &corev1.Namespace{}
	if err := r.Client.Get(ctx, client.ObjectKey{Name: "kube-system"}, system); err != nil {
		return fmt.Errorf("identify target cluster: %w", err)
	}
	if string(system.UID) != cfg.ClusterUID {
		return errors.New("target cluster UID does not match the selected lab; no resources were created")
	}
	rec.KubernetesClusterUID = string(system.UID)
	version, err := r.Command(ctx, "version", "-o", "json")
	if err != nil {
		return fmt.Errorf("observe Kubernetes version: %w", err)
	}
	var observed struct{ ServerVersion struct{ GitVersion string } }
	if err := json.Unmarshal([]byte(version), &observed); err != nil || observed.ServerVersion.GitVersion == "" {
		return errors.New("the Kubernetes server version was not observed")
	}
	env.KubernetesVersion = observed.ServerVersion.GitVersion
	rec.Operator, err = r.observeManager(ctx, cfg)
	if err != nil {
		return err
	}
	env.OperatorImageDigest = rec.Operator.Pods[0].ImageID
	sc := &storagev1.StorageClass{}
	if err := r.Client.Get(ctx, client.ObjectKey{Name: cfg.StorageClass}, sc); err != nil {
		return fmt.Errorf("observe selected StorageClass: %w", err)
	}
	rec.StorageProvisioner = sc.Provisioner
	if err := r.refuseLeftoverVolumes(ctx, cfg); err != nil {
		return err
	}
	return r.checkNodeFreeSpace(ctx, cfg, rec)
}

func (r *Runner) checkSQL(
	ctx context.Context, cfg Config, guard func(context.Context) error, rec *record,
	env *evidence.Environment, checkpoint func() error,
) error {
	execInDatabase := func(args ...string) (string, error) {
		if err := guard(ctx); err != nil {
			return "", err
		}
		current := &corev1.Pod{}
		if err := r.Client.Get(ctx, client.ObjectKey{Namespace: cfg.Namespace, Name: rec.Database.Pod}, current); err != nil {
			return "", err
		}
		identity, err := podIdentity(current, databaseContainer, cfg.InstanceManagerImage)
		if err != nil || identity.UID != rec.Database.UID || identity.ImageID != rec.Database.ImageID ||
			identity.ContainerID != rec.Database.ContainerID {
			return "", errors.New("database identity changed before command execution")
		}
		command := make([]string, 0, 7+len(args))
		command = append(command, "-n", cfg.Namespace, "exec", rec.Database.Pod, "-c", databaseContainer, "--")
		return r.Command(ctx, append(command, args...)...)
	}
	uid, err := execInDatabase("id", "-u")
	if err != nil || strings.TrimSpace(uid) != "1000" {
		return errors.New("database container did not report the expected non-root UID")
	}
	engine, err := execInDatabase("bash", "-c", "PATH=\"$CUBRID/bin:$PATH\" cubrid_rel")
	if err != nil {
		return fmt.Errorf("observe engine version: %w", err)
	}
	env.EngineVersion = instancemanager.ParseEngineVersion(engine)
	if !strings.HasPrefix(env.EngineVersion, "11.4.") {
		return errors.New("the expected CUBRID 11.4 engine version was not observed")
	}
	failedStep := -1
	startRestarts := r.databaseRestartCount(ctx, cfg, rec)
	defer func() {
		if failedStep >= 0 {
			rec.SQLFailureState = r.readSQLFailureState(ctx, cfg, rec, failedStep, startRestarts)
		}
	}()
	// csql connects to the server over TCP by the Pod's own hostname (a
	// StatefulSet Pod's hostname is its name, listed in /etc/hosts), not
	// through the local Unix socket that "localhost" uses, where lab members
	// lost about one session in 40 after printing the whole result and none
	// over TCP did (POC-70, #238). The marker write is never retried, so a
	// lost session after "Committed." would leave its outcome open.
	runSQL := func(statement string) (string, error) {
		out, err := execInDatabase("bash", "-c",
			"PATH=\"$CUBRID/bin:$PATH\" csql -u dba \"$0@$(hostname)\" -c \"$1\"", databaseName, statement)
		step := sqlStep{Statement: statement, Output: out}
		if err != nil {
			step.Error = err.Error()
		}
		if failedStep < 0 && (err != nil || sqlcheck.SessionLost(out)) {
			failedStep = len(rec.SQL)
		}
		rec.SQL = append(rec.SQL, step)
		return out, err
	}
	marker := "installed-" + rec.RunID
	if err := sqlcheck.WriteRow(runSQL, marker); err != nil {
		return err
	}
	if err := checkpoint(); err != nil {
		return err
	}
	if err := sqlcheck.ReadRow(runSQL, marker); err != nil {
		return err
	}
	currentPod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: cfg.Namespace, Name: rec.Database.Pod}
	if err := r.Client.Get(ctx, key, currentPod); err != nil {
		return err
	}
	currentIdentity, err := podIdentity(currentPod, databaseContainer, cfg.InstanceManagerImage)
	if err != nil || currentIdentity.UID != rec.Database.UID || currentIdentity.ImageID != rec.Database.ImageID ||
		currentIdentity.ContainerID != rec.Database.ContainerID {
		return errors.New("database runtime identity changed during the SQL connection check")
	}
	rec.OperatorAfter, err = r.observeManager(ctx, cfg)
	if err != nil {
		return err
	}
	if rec.OperatorAfter.DeploymentUID != rec.Operator.DeploymentUID ||
		!slices.Equal(rec.OperatorAfter.Pods, rec.Operator.Pods) {
		return errors.New("the installed manager identity changed during the connection smoke")
	}
	return nil
}

func (r *Runner) requireNamespace(ctx context.Context, owned *corev1.Namespace) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	current := &corev1.Namespace{}
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(owned), current); err != nil {
		return err
	}
	if owned.UID == "" || current.UID != owned.UID || !current.DeletionTimestamp.IsZero() {
		return errors.New("run namespace was replaced or is terminating; no further work is allowed")
	}
	return nil
}

func (r *Runner) cleanup(ctx context.Context, ns *corev1.Namespace, poll time.Duration) error {
	current := &corev1.Namespace{}
	key := client.ObjectKeyFromObject(ns)
	if err := r.Client.Get(ctx, key, current); err != nil {
		if apierrors.IsNotFound(err) {
			return r.awaitVolumesReclaimed(ctx, ns.Name, poll)
		}
		return err
	}
	if current.UID != ns.UID {
		return errors.New("run namespace was replaced; the replacement was left in place")
	}
	uid := ns.UID
	options := &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}
	if err := r.Client.Delete(ctx, ns, options); err != nil {
		if apierrors.IsNotFound(err) {
			return r.awaitVolumesReclaimed(ctx, ns.Name, poll)
		}
		return err
	}
	if err := pollUntil(ctx, poll, func() (bool, error) {
		err := r.Client.Get(ctx, key, current)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if current.UID != uid {
			return false, errors.New("run namespace was replaced during cleanup; the replacement was left in place")
		}
		return false, nil
	}); err != nil {
		return err
	}
	return r.awaitVolumesReclaimed(ctx, ns.Name, poll)
}

func pollUntil(ctx context.Context, interval time.Duration, check func() (bool, error)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := check()
		if done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// prepareNamespace creates the fresh run namespace, or checks the
// preallocated one. A fresh namespace enforces Pod Security restricted;
// privileged makes it enforce privileged, for the ephemeral container of the
// network faults (test/faults/netfault), and keeps warn and audit at
// restricted, so that a Pod that would break restricted still shows up.
func (r *Runner) prepareNamespace(ctx context.Context, cfg Config, rec *record, privileged bool) (*corev1.Namespace,
	*namespaceGuard, error) {
	if cfg.NamespaceMode == PreallocatedNamespace {
		borrowed := &namespaceGuard{runner: r, cfg: cfg, rec: rec, seen: map[string]string{}}
		if err := borrowed.check(ctx); err != nil {
			return nil, nil, err
		}
		rec.NamespaceUID = cfg.NamespaceUID
		return nil, borrowed, nil
	} else {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cfg.Namespace, Labels: map[string]string{
			"app.kubernetes.io/managed-by": installedManagedBy, "app.kubernetes.io/instance": rec.RunID,
			podSecurityEnforce: podSecurityRestricted}}}
		if privileged {
			ns.Labels[podSecurityEnforce] = podSecurityPrivileged
			ns.Labels[podSecurityWarn], ns.Labels[podSecurityAudit] = podSecurityRestricted, podSecurityRestricted
		}
		if err := r.Client.Create(ctx, ns); err != nil {
			return nil, nil, fmt.Errorf("create fresh run namespace (no cleanup authority granted): %w", err)
		}
		if ns.UID == "" {
			return nil, nil, errors.New("created namespace has no observed UID; cleanup authority was not granted")
		}
		rec.NamespaceUID = string(ns.UID)
		return ns, nil, nil
	}

}

// Pod Security labels and levels of a namespace.
const (
	podSecurityEnforce    = "pod-security.kubernetes.io/enforce"
	podSecurityWarn       = "pod-security.kubernetes.io/warn"
	podSecurityAudit      = "pod-security.kubernetes.io/audit"
	podSecurityRestricted = "restricted"
	podSecurityPrivileged = "privileged"
)

// podSecurityLabels returns the Pod Security labels among labels.
func podSecurityLabels(labels map[string]string) map[string]string {
	found := map[string]string{}
	for _, key := range []string{podSecurityEnforce, podSecurityWarn, podSecurityAudit} {
		if value, ok := labels[key]; ok {
			found[key] = value
		}
	}
	return found
}

func (r *Runner) requireOwned(ctx context.Context, owned *corev1.Namespace, borrowed *namespaceGuard) error {
	if borrowed != nil {
		return borrowed.check(ctx)
	}
	return r.requireNamespace(ctx, owned)
}

func (r *Runner) cleanupRun(cfg Config, owned *corev1.Namespace, borrowed *namespaceGuard) error {
	ctx, cancel := context.WithTimeout(context.Background(), cfg.CleanupTimeout)
	defer cancel()
	if borrowed != nil {
		return borrowed.cleanup(ctx, cfg.Poll)
	}
	return r.cleanup(ctx, owned, cfg.Poll)
}
