package orchestrator

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// fakeNestedOC answers configure-virtualization.sh as a nested cluster where
// OpenShift Virtualization installs at once. With FAKE_EXISTING=true the
// Subscription, the StorageProfile's claimPropertySets and the class's
// is-default-virt-class annotation (false) are already there. Commands that
// change something are appended to FAKE_LOG.
const fakeNestedOC = `#!/bin/bash
[ "$1" = --kubeconfig ] && shift 2
args="$*"
existing() { [ "$FAKE_EXISTING" = true ]; }
case "$args" in
  "config view"*) echo nested ;;
  "config set"*) ;;
  "get --raw /readyz") echo ok ;;
  "get subscription kubevirt-hyperconverged -n openshift-cnv --ignore-not-found -o name")
    if existing; then echo subscription.operators.coreos.com/kubevirt-hyperconverged; fi ;;
  "get subscription kubevirt-hyperconverged -n openshift-cnv -o jsonpath="*) printf kubevirt-hyperconverged-v1 ;;
  "get csv "*) printf Succeeded ;;
  "get crd "*|"get storageprofile kubevirt-csi") ;;
  "get hyperconverged "*) printf True ;;
  "get storageprofile kubevirt-csi -o jsonpath="*)
    if existing; then printf '[{"accessModes":["ReadWriteOnce"],"volumeMode":"Filesystem"}]'; fi ;;
  "get storageclass kubevirt-csi -o jsonpath="*) if existing; then printf false; fi ;;
  "get nodes "*) echo 1 ;;
  "apply -f -") cat >/dev/null; echo "$args" >>"$FAKE_LOG" ;;
  apply*|patch*|annotate*|create*|delete*) echo "$args" >>"$FAKE_LOG" ;;
  *) echo "fake oc: unexpected: $args" >&2; exit 1 ;;
esac
exit 0
`

// runVirtScript runs the embedded configure-virtualization.sh (paths moved
// into a temp dir) against fakeNestedOC and returns the changing commands.
func runVirtScript(t *testing.T, existing bool) string {
	t.Helper()
	for _, tool := range []string{"bash", "python3"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not installed", tool)
		}
	}
	dir := t.TempDir()
	paths := strings.NewReplacer("/m/", dir+"/m/", "/nested/", dir+"/nested/", "/tmp", dir+"/tmp")
	files := map[string]string{"nested/kubeconfig": "fake", "bin/oc": fakeNestedOC}
	for _, f := range []string{"lib.sh", "configure-virtualization.sh", "cnv.yaml"} {
		files["m/"+f] = paths.Replace(mustReadCSI(f))
	}
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", filepath.Join(dir, "m", "configure-virtualization.sh"))
	cmd.Env = append(os.Environ(), "PATH="+filepath.Join(dir, "bin")+":"+os.Getenv("PATH"),
		"VIP=192.0.2.10", "DOMAIN=lab.example.com", "INFRA_VSC=snap",
		`NESTED_CPS=[{"accessModes":["ReadWriteOnce"],"volumeMode":"Block"}]`,
		"FAKE_LOG="+filepath.Join(dir, "oc.log"), "FAKE_EXISTING="+strconv.FormatBool(existing))
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "VIRT_OK") {
		t.Fatalf("script failed: %v\n%s", err, out)
	}
	log, _ := os.ReadFile(filepath.Join(dir, "oc.log"))
	return string(log)
}

// ConfigureVirtualization sets the CNV Subscription (channel stable,
// Automatic), the StorageProfile's claimPropertySets and the default
// virtualization class once. A re-run (every install-phase re-run on a live
// cluster ends with it) keeps what is there: it used to reset an admin's
// Manual approval, so a held-back CNV upgrade installed.
func TestConfigureVirtualizationKeepsAdminSettings(t *testing.T) {
	first := runVirtScript(t, false)
	for _, want := range []string{"cnv.yaml", "patch storageprofile kubevirt-csi", "annotate storageclass kubevirt-csi storageclass.kubevirt.io/is-default-virt-class=true"} {
		if !strings.Contains(first, want) {
			t.Errorf("first run: no %q in\n%s", want, first)
		}
	}
	rerun := runVirtScript(t, true)
	for _, bad := range []string{"cnv.yaml", "storageprofile", "annotate"} {
		if strings.Contains(rerun, bad) {
			t.Errorf("re-run changed %q:\n%s", bad, rerun)
		}
	}
}
