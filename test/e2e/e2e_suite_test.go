//go:build e2e
// +build e2e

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

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/utils"
)

var (
	// managerImage is the manager image to be built and loaded for testing,
	// or the candidate's manager image in candidate mode (candidate_images_test.go).
	managerImage = "example.com/cubrid-kubernetes-operator:v0.0.1"
	// fakeIMImage is the test-only fake Instance Manager image (test/fakeim): no CUBRID.
	// Always built locally; never a candidate image.
	fakeIMImage = "example.com/cubrid-fake-instance-manager:e2e"
	// instanceManagerImage is the real Instance Manager image for the
	// real-database scenarios: the official CUBRID image plus the manager.
	// In candidate mode it is the candidate's Instance Manager image.
	instanceManagerImage = "example.com/cubrid-instance-manager:e2e"
	// workloadImage is the test-only SQL workload client (test/workload/client).
	// Always built locally; never a candidate image.
	workloadImage = "example.com/cubrid-workload-client:e2e"
	// workloadDriver names the driver that image is built with
	// (test/workload/client/Dockerfile).
	workloadDriver = "cubrid-jdbc 11.3.2.0053"
	// shouldCleanupCertManager tracks whether CertManager was installed by this suite.
	shouldCleanupCertManager = false
	// kindContextVerified is set once kubectl was found pointing at the Kind
	// cluster; until then nothing may be deployed or removed.
	kindContextVerified = false
)

// TestE2E runs the e2e test suite to validate the solution in an isolated environment.
// The default setup requires Kind and CertManager.
//
// To enable kubectl kuberc (use custom kubectl configurations), set: KUBECTL_KUBERC=true
// By default, kuberc is disabled to ensure consistent test behavior across different environments.
// To skip CertManager installation, set: CERT_MANAGER_INSTALL_SKIP=true
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	// Before anything is built: a filter that selects nothing would otherwise
	// skip the suite's setup and its gate, and the run would pass.
	if err := checkSelection(PreviewSpecs(suiteDescription)); err != nil {
		t.Fatal(err)
	}
	// A step to break on purpose that names no HA step would break nothing.
	if err := checkBreakSettings(); err != nil {
		t.Fatal(err)
	}
	// Before anything is built: a candidate run with an image that is not
	// pinned by digest must not start, nor fall back to a local build.
	images, err := candidateImagesFrom(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	useCandidateImages(images)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting cubrid-kubernetes-operator e2e test suite\n")
	RunSpecs(t, suiteDescription)
}

// The suite sets up what every group of scenarios shares: the manager image
// and, below, the deployed manager. A failure here leaves every planned
// scenario not_run. Each group sets up its own cluster in its BeforeAll.
var _ = BeforeSuite(func() {
	// What the suite prints and what a failed command reports pass through
	// the same redaction as the evidence files. Installed here, not before
	// RunSpecs, which needs Ginkgo's own writer.
	utils.SetRedaction(func(text string) string { return string(redactor.Redact([]byte(text))) })
	read := pairCaptureFunc(readServerState)
	pairCapture.Store(&read)
	// Before anything is built: a run whose evidence would be mixed with an
	// earlier run's is not started (#310).
	// AfterSuite still runs after a refusal, but writes nothing there.
	Expect(acquireEvidenceDir()).To(Succeed())
	planRun()
	// Before anything reaches a cluster, and before AfterSuite may undeploy.
	Expect(utils.RequireKindContext()).To(Succeed())
	kindContextVerified = true

	if candidate != nil {
		// Never built here: the nodes pull the candidate's own manifest.
		ExpectWithOffset(1, pullCandidateImage(managerImage)).To(Succeed(),
			"Failed to pull the candidate manager image on Kind")
	} else {
		By("building the manager image")
		cmd := exec.Command("make", "docker-build", fmt.Sprintf("IMG=%s", managerImage))
		_, err := utils.Run(cmd)
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the manager image")

		// TODO(user): If you want to change the e2e test vendor from Kind,
		// ensure the image is built and available, then remove the following block.
		By("loading the manager image on Kind")
		err = utils.LoadImageToKindClusterWithName(managerImage)
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the manager image into Kind")
	}

	configureKubectlKubeRC()
	setupCertManager()
	deployManager()
	// From here each recorded scenario keeps the manager's memory (#282).
	readManagerMetrics = readManagerMetricsThroughClient
})

// The gate judges the scenarios this process recorded, so it assumes one
// Ginkgo process: with -p each process would judge only its own scenarios.
var _ = AfterSuite(func() {
	// No new read starts from here, and later unit tests in this process must
	// not read a cluster. The ones running end before the ledger is read, for
	// a few seconds at most: concludeRun must still fit in the grace period.
	pairCapture.Store(nil)
	if !csqlLedger.waitForCaptures(pairCaptureWait) {
		_, _ = fmt.Fprintln(GinkgoWriter, "warning: reads of the server state at a lost csql session were still running")
	}
	err := concludeRun()
	// Undeploying removes the CRDs; on a cluster that is not the suite's own
	// it would delete that cluster's CubridClusters.
	if kindContextVerified {
		undeployManager()
		teardownCertManager()
	}
	Expect(err).NotTo(HaveOccurred(), "The run did not pass its required scenarios")
})

// installTime is how long the Operator took to become available: from the
// creationTimestamp of its Deployment to the lastTransitionTime of the
// Deployment's Available condition, both as the API server recorded them, in
// whole seconds. Building and applying the manifests is not included.
// installMeasured is false when it could not be read. S00 is judged by it
// (install_limit).
var (
	installTime     time.Duration
	installMeasured bool
)

// deployManager creates the manager's namespace with the restricted security
// policy, installs the CRDs and deploys the controller.
func deployManager() {
	By("creating manager namespace")
	cmd := exec.Command("kubectl", "create", "ns", namespace)
	_, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

	By("labeling the namespace to enforce the restricted security policy")
	cmd = exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
		"pod-security.kubernetes.io/enforce=restricted")
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to label namespace with restricted policy")

	By("installing CRDs")
	cmd = exec.Command("make", "install")
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

	By("deploying the controller-manager")
	cmd = exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage))
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")

	// Measured, not asserted here: the manager's own specs check its Pod,
	// and a wait that ends without it leaves the time unmeasured.
	By("measuring the time until the controller-manager is available")
	cmd = exec.Command("kubectl", "-n", namespace, "wait", "--for=condition=Available",
		operatorDeployment, "--timeout=5m")
	if _, err := utils.Run(cmd); err != nil {
		return
	}
	cmd = exec.Command("kubectl", "-n", namespace, "get", operatorDeployment, "-o",
		`jsonpath={.metadata.creationTimestamp} {.status.conditions[?(@.type=="Available")].lastTransitionTime}`)
	out, err := utils.Run(cmd)
	if err != nil {
		return
	}
	created, available, found := strings.Cut(strings.TrimSpace(out), " ")
	createdAt, errCreated := time.Parse(time.RFC3339, created)
	availableAt, errAvailable := time.Parse(time.RFC3339, available)
	if found && errCreated == nil && errAvailable == nil && !availableAt.Before(createdAt) {
		installTime, installMeasured = availableAt.Sub(createdAt), true
	}
}

// undeployManager removes what deployManager and the metrics check created.
func undeployManager() {
	By("cleaning up the curl pod for metrics")
	cmd := exec.Command("kubectl", "delete", "pod", "curl-metrics", "-n", namespace)
	_, _ = utils.Run(cmd)

	By("undeploying the controller-manager")
	cmd = exec.Command("make", "undeploy")
	_, _ = utils.Run(cmd)

	By("uninstalling CRDs")
	cmd = exec.Command("make", "uninstall")
	_, _ = utils.Run(cmd)

	By("removing manager namespace")
	cmd = exec.Command("kubectl", "delete", "ns", namespace)
	_, _ = utils.Run(cmd)
}

// Disable kubectl kuberc by default for test isolation.
// This prevents local kubectl configurations from affecting test behavior.
// To enable kuberc, set: KUBECTL_KUBERC=true
func configureKubectlKubeRC() {
	if os.Getenv("KUBECTL_KUBERC") != "true" {
		By("disabling kubectl kuberc for test isolation")
		err := os.Setenv("KUBECTL_KUBERC", "false")
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to disable kubectl kuberc")
		_, _ = fmt.Fprintf(GinkgoWriter,
			"kubectl kuberc disabled for consistent test behavior (override with KUBECTL_KUBERC=true)\n")
	} else {
		_, _ = fmt.Fprintf(GinkgoWriter, "kubectl kuberc enabled (KUBECTL_KUBERC=true)\n")
	}
}

// setupCertManager installs CertManager if needed for webhook tests.
// Skips installation if CERT_MANAGER_INSTALL_SKIP=true or if already present.
func setupCertManager() {
	if os.Getenv("CERT_MANAGER_INSTALL_SKIP") == "true" {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping CertManager installation (CERT_MANAGER_INSTALL_SKIP=true)\n")
		return
	}

	By("checking if CertManager is already installed")
	if utils.IsCertManagerCRDsInstalled() {
		_, _ = fmt.Fprintf(GinkgoWriter, "CertManager is already installed. Skipping installation.\n")
		return
	}

	// Mark for cleanup before installation to handle interruptions and partial installs.
	shouldCleanupCertManager = true

	By("installing CertManager")
	Expect(utils.InstallCertManager()).To(Succeed(), "Failed to install CertManager")
}

// teardownCertManager uninstalls CertManager if it was installed by setupCertManager.
// This ensures we only remove what we installed.
func teardownCertManager() {
	if !shouldCleanupCertManager {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping CertManager cleanup (not installed by this suite)\n")
		return
	}

	By("uninstalling CertManager")
	utils.UninstallCertManager()
}
