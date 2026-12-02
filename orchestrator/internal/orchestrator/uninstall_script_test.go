package orchestrator

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
)

const uninstallScript = "../../../hack/uninstall.sh"

// fakeOC stands in for oc: it logs every call and answers from a small
// cluster with one nested cluster "lab" (namespace lab-ns). After the
// NestedClusters are deleted it reports them for one more poll, then gone.
// FAKE_NOT_READY: no ready orchestrator. FAKE_STUCK: NestedClusters never go.
// FAKE_LATE: a cluster "late" created after the first delete goes only once
// it is deleted too. FAKE_FOREIGN_NS: lab-ns exists without the cluster label.
// FAKE_RENAMED: the NestedCluster is named lab-cr, its spec.clusterName lab.
// FAKE_NS_ERROR: reading lab-ns fails.
const fakeOC = `#!/usr/bin/env bash
echo "$*" >> "$FAKE_LOG"
NS=oct-shift-on-shift-virt
case "$*" in
  "auth can-i * * --all-namespaces") echo yes ;;
  "get crd nestedclusters.octools.io --ignore-not-found -o name") echo customresourcedefinition.apiextensions.k8s.io/nestedclusters.octools.io ;;
  "get crd ippools.octools.io --ignore-not-found -o name") echo customresourcedefinition.apiextensions.k8s.io/ippools.octools.io ;;
  "get nestedclusters.octools.io -A -o jsonpath={range .items[*]}{.metadata.namespace}{\"/\"}{.metadata.name}{\" \"}{.spec.namespace}"*)
    if [ -n "${FAKE_RENAMED:-}" ]; then echo "$NS/lab-cr lab-ns lab"; else echo "$NS/lab lab-ns lab"; fi ;;
  "get nestedclusters.octools.io -A -o jsonpath="*)
    polls=$(grep -c '^get nestedclusters.octools.io -A -o jsonpath=.*phase=' "$FAKE_LOG")
    deletes=$(grep -c '^delete nestedclusters.octools.io --all' "$FAKE_LOG")
    if [ -n "${FAKE_LATE:-}" ]; then
      if [ "$deletes" -le 1 ]; then echo "$NS/late  phase=Installing  created after the delete"; fi
    elif [ -n "${FAKE_STUCK:-}" ] || [ "$polls" -le 1 ]; then echo "$NS/lab  phase=Deleting  tearing down"; fi ;;
  "-n $NS get deployment sos-orchestrator --ignore-not-found -o jsonpath={.status.readyReplicas}")
    [ -n "${FAKE_NOT_READY:-}" ] || echo 1 ;;
  "-n $NS get deployment sos-orchestrator --ignore-not-found -o name") echo deployment.apps/sos-orchestrator ;;
  "get clusterrolebinding oct-shift-on-shift-virt-orchestrator --ignore-not-found -o name") echo clusterrolebinding.rbac.authorization.k8s.io/oct-shift-on-shift-virt-orchestrator ;;
  "get clusterrolebinding sos-orchestrator-supplemental-v2 --ignore-not-found -o name") echo clusterrolebinding.rbac.authorization.k8s.io/sos-orchestrator-supplemental-v2 ;;
  "get clusterrolebindings -l oct-shift-on-shift-virt/cluster -o name")
    echo clusterrolebinding.rbac.authorization.k8s.io/sos-dns-anyuid-lab
    echo clusterrolebinding.rbac.authorization.k8s.io/oct-sos-kubevirt-csi-pv-reader-lab ;;
  "get clusterrole oct-shift-on-shift-virt-orchestrator --ignore-not-found -o name") echo clusterrole.rbac.authorization.k8s.io/oct-shift-on-shift-virt-orchestrator ;;
  "get clusterrole sos-orchestrator-supplemental-v2 --ignore-not-found -o name") echo clusterrole.rbac.authorization.k8s.io/sos-orchestrator-supplemental-v2 ;;
  "get clusterrole oct-sos-kubevirt-csi-pv-reader --ignore-not-found -o name") echo clusterrole.rbac.authorization.k8s.io/oct-sos-kubevirt-csi-pv-reader ;;
  "get consoles.operator.openshift.io cluster -o jsonpath={.spec.plugins[*]}")
    if grep -q '^patch consoles' "$FAKE_LOG"; then echo "other-plugin"; else echo "other-plugin oct-shift-on-shift-virt"; fi ;;
  "get consoleplugin oct-shift-on-shift-virt --ignore-not-found -o name") echo consoleplugin.console.openshift.io/oct-shift-on-shift-virt ;;
  "get namespace $NS --ignore-not-found -o name") echo namespace/$NS ;;
  "get volumesnapshotcontents.snapshot.storage.k8s.io -o jsonpath="*)
    echo "lab-golden-content lab-ns"
    echo "someone-elses-content team-a" ;;
  "get namespaces -l oct-shift-on-shift-virt/cluster -o name") echo namespace/lab-ns ;;
  "get namespace lab-ns --ignore-not-found -o jsonpath={.metadata.name}{\" \"}{.metadata.labels.oct-shift-on-shift-virt/cluster}")
    if [ -n "${FAKE_NS_ERROR:-}" ]; then echo "error: forbidden" >&2; exit 1; fi
    if [ -n "${FAKE_FOREIGN_NS:-}" ]; then echo "lab-ns "; else echo "lab-ns lab"; fi ;;
  "get "*) ;;
  "delete "*|"patch "*|"-n $NS scale "*) ;;
  *) echo "fake oc: unexpected: $*" >&2; exit 3 ;;
esac
`

func runUninstall(t *testing.T, env []string, args ...string) (string, []string, error) {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not on PATH")
	}
	dir := t.TempDir()
	oc := filepath.Join(dir, "oc")
	if err := os.WriteFile(oc, []byte(fakeOC), 0o755); err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(dir, "calls.log")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", append([]string{uninstallScript}, args...)...)
	cmd.Env = append(os.Environ(), append([]string{"OC=" + oc, "FAKE_LOG=" + logFile, "SOS_UNINSTALL_POLL=0"}, env...)...)
	out, err := cmd.CombinedOutput()
	raw, _ := os.ReadFile(logFile)
	var changes []string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		for _, verb := range []string{"delete ", "patch ", "scale "} {
			if strings.HasPrefix(line, verb) || strings.Contains(line, " "+verb) {
				changes = append(changes, line)
				break
			}
		}
	}
	return string(out), changes, err
}

// Without --yes nothing is changed, but everything is listed.
func TestUninstallDryRunChangesNothing(t *testing.T) {
	out, changes, err := runUninstall(t, nil)
	if err != nil {
		t.Fatalf("dry run failed: %v\n%s", err, out)
	}
	if len(changes) != 0 {
		t.Fatalf("dry run must not change anything, ran:\n%s", strings.Join(changes, "\n"))
	}
	for _, want := range []string{
		"nestedcluster oct-shift-on-shift-virt/lab (VMs in namespace lab-ns, which is deleted with it)",
		"would run: ", "delete nestedclusters.octools.io --all -A --wait=false",
		"delete customresourcedefinition.apiextensions.k8s.io/nestedclusters.octools.io",
		"delete clusterrolebinding.rbac.authorization.k8s.io/sos-dns-anyuid-lab",
		"delete clusterrole.rbac.authorization.k8s.io/oct-sos-kubevirt-csi-pv-reader",
		"would remove oct-shift-on-shift-virt from consoles.operator.openshift.io/cluster spec.plugins",
		"delete consoleplugin.console.openshift.io/oct-shift-on-shift-virt",
		"delete namespace/oct-shift-on-shift-virt",
		"Re-run with --yes",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("dry-run output lacks %q:\n%s", want, out)
		}
	}
}

// --yes: the console plugin is disabled first (no new clusters from the
// console), then the nested clusters are torn down (the delete repeated on
// every check), then the CRDs, RBAC (bindings first), the ConsolePlugin and
// the namespace, in that order.
func TestUninstallOrder(t *testing.T) {
	out, changes, err := runUninstall(t, nil, "--yes")
	if err != nil {
		t.Fatalf("uninstall failed: %v\n%s", err, out)
	}
	want := []string{
		`patch consoles.operator.openshift.io cluster --type=json -p [{"op":"test","path":"/spec/plugins/1","value":"oct-shift-on-shift-virt"},{"op":"remove","path":"/spec/plugins/1"}]`,
		"delete nestedclusters.octools.io --all -A --wait=false",
		"delete nestedclusters.octools.io --all -A --wait=false",
		"-n oct-shift-on-shift-virt scale deployment/sos-orchestrator --replicas=0",
		"delete customresourcedefinition.apiextensions.k8s.io/nestedclusters.octools.io",
		"delete customresourcedefinition.apiextensions.k8s.io/ippools.octools.io",
		"delete clusterrolebinding.rbac.authorization.k8s.io/oct-shift-on-shift-virt-orchestrator",
		"delete clusterrolebinding.rbac.authorization.k8s.io/sos-orchestrator-supplemental-v2",
		"delete clusterrolebinding.rbac.authorization.k8s.io/sos-dns-anyuid-lab",
		"delete clusterrolebinding.rbac.authorization.k8s.io/oct-sos-kubevirt-csi-pv-reader-lab",
		"delete clusterrole.rbac.authorization.k8s.io/oct-shift-on-shift-virt-orchestrator",
		"delete clusterrole.rbac.authorization.k8s.io/sos-orchestrator-supplemental-v2",
		"delete clusterrole.rbac.authorization.k8s.io/oct-sos-kubevirt-csi-pv-reader",
		"delete consoleplugin.console.openshift.io/oct-shift-on-shift-virt",
		"delete namespace/oct-shift-on-shift-virt",
	}
	if strings.Join(changes, "\n") != strings.Join(want, "\n") {
		t.Fatalf("changes:\n%s\n\nwant:\n%s\n\noutput:\n%s", strings.Join(changes, "\n"), strings.Join(want, "\n"), out)
	}
	for _, w := range []string{
		"still tearing down:", "oct-shift-on-shift-virt/lab  phase=Deleting", "all NestedClusters are gone",
		"namespace/lab-ns", "volumesnapshotcontent/lab-golden-content (Retain; its snapshot was in lab-ns)",
		"Shift-on-Shift Virt is uninstalled.",
	} {
		if !strings.Contains(out, w) {
			t.Errorf("output lacks %q:\n%s", w, out)
		}
	}
	if strings.Contains(out, "someone-elses-content") {
		t.Errorf("a snapshot content from another namespace must not be listed:\n%s", out)
	}
}

// Without a running orchestrator the finalizers never finish: stop before
// changing anything.
func TestUninstallNeedsOrchestrator(t *testing.T) {
	out, changes, err := runUninstall(t, []string{"FAKE_NOT_READY=1"}, "--yes")
	if err == nil || !strings.Contains(out, "is not running") {
		t.Fatalf("want a failure naming the orchestrator, got %v\n%s", err, out)
	}
	if len(changes) != 0 {
		t.Fatalf("nothing may change, ran:\n%s", strings.Join(changes, "\n"))
	}
	// The dry run only warns.
	out, _, err = runUninstall(t, []string{"FAKE_NOT_READY=1"})
	if err != nil || !strings.Contains(out, "note: the sos-orchestrator Deployment") {
		t.Fatalf("dry run must warn and succeed, got %v\n%s", err, out)
	}
}

// NestedClusters that do not go away stop the script before the CRDs, RBAC
// or namespace are touched (the plugin is already disabled).
func TestUninstallStopsWhenTeardownTimesOut(t *testing.T) {
	out, changes, err := runUninstall(t, []string{"FAKE_STUCK=1"}, "--yes", "--timeout", "0")
	if err == nil || !strings.Contains(out, "NestedClusters still present after 0s") {
		t.Fatalf("want a timeout failure, got %v\n%s", err, out)
	}
	if len(changes) != 2 || !strings.HasPrefix(changes[0], "patch consoles.operator.openshift.io") ||
		changes[1] != "delete nestedclusters.octools.io --all -A --wait=false" {
		t.Fatalf("only the plugin patch and the NestedCluster delete may run, ran:\n%s", strings.Join(changes, "\n"))
	}
}

// A NestedCluster created while the script waits used to be left behind,
// and the CRD delete then hung on its finalizer. The delete is repeated on
// every check.
func TestUninstallDeletesClustersCreatedWhileWaiting(t *testing.T) {
	out, changes, err := runUninstall(t, []string{"FAKE_LATE=1"}, "--yes", "--timeout", "20")
	if err != nil {
		t.Fatalf("uninstall failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "oct-shift-on-shift-virt/late  phase=Installing") || !strings.Contains(out, "all NestedClusters are gone") {
		t.Fatalf("the late cluster must be waited for and deleted:\n%s", out)
	}
	deletes := 0
	for _, c := range changes {
		if c == "delete nestedclusters.octools.io --all -A --wait=false" {
			deletes++
		}
	}
	if deletes != 2 {
		t.Fatalf("want the delete repeated once, ran:\n%s", strings.Join(changes, "\n"))
	}
}

// The script selects objects by the names and label the orchestrator uses.
func TestUninstallScriptMatchesCode(t *testing.T) {
	b, err := os.ReadFile(uninstallScript)
	if err != nil {
		t.Fatal(err)
	}
	script := string(b)
	for _, want := range append([]string{
		"CLUSTER_LABEL=" + k8s.NamespaceOwnerLabel + "\n",
		"FINALIZER=" + cleanupFinalizer + "\n",
		pvReaderClusterRole + `"`,
		"ORCHESTRATOR=sos-orchestrator\n",
	}, k8s.LegacySupplementalRBAC...) {
		if !strings.Contains(script, want) {
			t.Errorf("hack/uninstall.sh lacks %q", want)
		}
	}
	// The script selects per-cluster bindings by label, not by name; this
	// only pins the binding name docs/uninstall.md gives
	// (oct-sos-kubevirt-csi-pv-reader-<cluster>).
	if pvReaderBinding("x") != pvReaderClusterRole+"-x" {
		t.Errorf("pv-reader binding naming changed: %s", pvReaderBinding("x"))
	}
}

// A cluster in a namespace Shift-on-Shift did not create: teardown keeps that
// namespace, and the listing says so instead of implying it goes too.
func TestUninstallSaysForeignNamespaceIsKept(t *testing.T) {
	out, _, err := runUninstall(t, []string{"FAKE_FOREIGN_NS=1"})
	if err != nil {
		t.Fatalf("dry run failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "nestedcluster oct-shift-on-shift-virt/lab (VMs in namespace lab-ns, which Shift-on-Shift did not create: the namespace is kept)") {
		t.Errorf("output:\n%s", out)
	}
}

// The namespace label holds spec.clusterName, which teardown compares with;
// the NestedCluster's own name may differ. A namespace that cannot be read
// is reported and the dry run goes on.
func TestUninstallNamespaceCheck(t *testing.T) {
	out, _, err := runUninstall(t, []string{"FAKE_RENAMED=1"})
	if err != nil || !strings.Contains(out, "nestedcluster oct-shift-on-shift-virt/lab-cr (VMs in namespace lab-ns, which is deleted with it)") {
		t.Errorf("renamed: %v\n%s", err, out)
	}
	out, _, err = runUninstall(t, []string{"FAKE_NS_ERROR=1"})
	if err != nil || !strings.Contains(out, "(VMs in namespace lab-ns; could not check the namespace)") || !strings.Contains(out, "Dry run only.") {
		t.Errorf("namespace error: %v\n%s", err, out)
	}
}
