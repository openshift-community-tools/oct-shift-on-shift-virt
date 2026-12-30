package orchestrator

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
)

// ODF runs on the schedulable nodes with data disks: the masters of a compact
// cluster, the workers (not the tainted masters) otherwise. Nodes with the
// same disks share a LocalVolume; every disk is an OSD.
func TestODFNodesAndManifests(t *testing.T) {
	nodes := []crd.NodeNameEntry{
		{Name: "m0", Role: "master"}, {Name: "m1", Role: "master"}, {Name: "m2", Role: "master"},
		{Name: "w0", Role: "worker"}, {Name: "w1", Role: "worker"}, {Name: "w2", Role: "worker"},
	}
	nc := &crd.NestedCluster{Spec: crd.NestedClusterSpec{StorageClassName: "rbd", NodeNames: nodes,
		DataDisks: []crd.DataDiskSet{
			{Count: 1, SizeGi: 100, Roles: []string{"master", "worker"}},
			{Count: 1, SizeGi: 200, Roles: []string{"worker"}},
		}}}
	got := odfNodes(nc, nodes)
	if len(got) != 3 || got[0].name != "w0" || len(got[0].paths) != 2 || got[0].paths[1] != "/dev/disk/by-id/virtio-sos-data-2" {
		t.Fatalf("worker cluster: %+v", got)
	}
	lv, sc, osds := odfManifests(got)
	if osds != 6 {
		t.Fatalf("osds = %d", osds)
	}
	docs := strings.Split(strings.TrimSuffix(lv, "---\n"), "\n---\n")
	if len(docs) != 3 || !strings.Contains(docs[0], "name: sos-data-disks-w0") {
		t.Fatalf("one LocalVolume per node, named after it, got %d:\n%s", len(docs), lv)
	}
	var local struct {
		Kind string
		Spec struct {
			NodeSelector struct {
				NodeSelectorTerms []struct {
					MatchExpressions []struct{ Values []string }
				}
			}
			StorageClassDevices []struct {
				StorageClassName string
				VolumeMode       string
				DevicePaths      []string
			}
		}
	}
	if err := yaml.Unmarshal([]byte(docs[0]), &local); err != nil {
		t.Fatalf("LocalVolume YAML: %v\n%s", err, docs[0])
	}
	dev := local.Spec.StorageClassDevices[0]
	if local.Kind != "LocalVolume" || len(local.Spec.NodeSelector.NodeSelectorTerms[0].MatchExpressions[0].Values) != 1 ||
		dev.StorageClassName != odfStorageClass || dev.VolumeMode != "Block" || len(dev.DevicePaths) != 2 {
		t.Fatalf("LocalVolume: %+v", local)
	}
	var cluster struct {
		Spec struct {
			ResourceProfile   string
			FlexibleScaling   bool
			StorageDeviceSets []struct {
				Count, Replica int
			}
		}
	}
	if err := yaml.Unmarshal([]byte(sc), &cluster); err != nil {
		t.Fatalf("StorageCluster YAML: %v\n%s", err, sc)
	}
	if cluster.Spec.ResourceProfile != "lean" || !cluster.Spec.FlexibleScaling ||
		cluster.Spec.StorageDeviceSets[0].Count != 6 || cluster.Spec.StorageDeviceSets[0].Replica != 1 {
		t.Fatalf("StorageCluster: %+v", cluster.Spec)
	}

	// Compact: the masters. A disk added later only grows a node's
	// LocalVolume; its name stays, so no disk moves to another one.
	compact := nodes[:3]
	nc.Spec.NodeNames = compact
	nc.Spec.DataDisks = []crd.DataDiskSet{{Count: 1, SizeGi: 100, Roles: []string{"master"}}}
	got = odfNodes(nc, compact)
	if len(got) != 3 || got[0].name != "m0" {
		t.Fatalf("compact: %+v", got)
	}
	before, _, _ := odfManifests(got)
	got[2].paths = append(got[2].paths, "/dev/disk/by-id/virtio-sos-data-2")
	after, _, osds := odfManifests(got)
	if strings.Count(after, "kind: LocalVolume") != 3 || osds != 4 ||
		!strings.Contains(after, "devicePaths: [/dev/disk/by-id/virtio-sos-data-1, /dev/disk/by-id/virtio-sos-data-2]") {
		t.Fatalf("grown node:\n%s", after)
	}
	for _, n := range []string{"m0", "m1", "m2"} {
		if !strings.Contains(before, "name: sos-data-disks-"+n) || !strings.Contains(after, "name: sos-data-disks-"+n) {
			t.Fatalf("LocalVolume of %s renamed", n)
		}
	}
}

func TestValidateODF(t *testing.T) {
	three := []crd.NodeNameEntry{{Name: "m0", Role: "master"}, {Name: "m1", Role: "master"}, {Name: "m2", Role: "master"}}
	s := crd.NestedClusterSpec{StorageClassName: "rbd", NodeNames: three, ODF: crd.ODFConfig{Enabled: true},
		DataDisks: []crd.DataDiskSet{{Count: 1, SizeGi: 100}}}
	if err := s.ValidateODF(); err != nil {
		t.Fatalf("compact with disks: %v", err)
	}
	s.Distribution = "OKD"
	if err := s.ValidateODF(); err == nil || !strings.Contains(err.Error(), "OpenShift") {
		t.Fatalf("OKD: %v", err)
	}
	s.Distribution = ""
	s.NodeNames = append(three, crd.NodeNameEntry{Name: "w0", Role: "worker"}, crd.NodeNameEntry{Name: "w1", Role: "worker"})
	s.DataDisks = []crd.DataDiskSet{{Count: 1, SizeGi: 100, Roles: []string{"master"}}}
	if err := s.ValidateODF(); err == nil || !strings.Contains(err.Error(), "at least 3") {
		t.Fatalf("disks only on tainted masters: %v", err)
	}
	s.ODF.Enabled = false
	if err := s.ValidateODF(); err != nil {
		t.Fatalf("disabled: %v", err)
	}
}

// fakeODFOC answers configure-odf.sh as a nested OpenShift cluster.
const fakeODFOC = `#!/bin/bash
[ "$1" = --kubeconfig ] && shift 2
args="$*"
case "$args" in
  "config view"*) echo nested ;;
  "config set"*) ;;
  "get --raw /readyz") echo ok ;;
  "get subscription "*"--ignore-not-found -o name") ;;
  "get packagemanifest "*"-o jsonpath="*) printf stable ;;
  "get packagemanifest "*) ;;
  "get subscription local-storage-operator "*) printf lso.v1 ;;
  "get subscription odf-operator "*) printf odf.v1 ;;
  "get csv "*) printf Succeeded ;;
  "get crd "*) ;;
  "label node "*) echo "$args" >>"$FAKE_LOG" ;;
  "get pv -o jsonpath="*) printf 'pv-a\npv-b\npv-c\n' ;;
  "get consoleplugin odf-console") ;;
  "get console.operator cluster -o jsonpath="*) printf '["kubevirt-plugin"]' ;;
  "get storagesystem "*) ;;
  "get storagecluster "*) printf Ready ;;
  "get pvc -n openshift-storage -o jsonpath="*) printf 'Bound\nBound\nBound\n' ;;
  "get sc -o jsonpath="*) ;;
  "get sc ocs-storagecluster-ceph-rbd") ;;
  "apply -f -") echo "APPLY $(cat)" >>"$FAKE_LOG" ;;
  "apply -f "*) echo "APPLYFILE $(cat "${args#apply -f }")" >>"$FAKE_LOG" ;;
  patch*|annotate*) echo "$args" >>"$FAKE_LOG" ;;
  *) echo "fake oc: unexpected: $args" >&2; exit 1 ;;
esac
exit 0
`

func runODFScript(t *testing.T, defaultSC string) string {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not installed")
	}
	dir := t.TempDir()
	paths := strings.NewReplacer("/m/", dir+"/m/", "/nested/", dir+"/nested/", "/tmp", dir+"/tmp")
	files := map[string]string{"nested/kubeconfig": "fake", "bin/oc": fakeODFOC}
	for _, f := range []string{"lib.sh", "configure-odf.sh"} {
		files["m/"+f] = paths.Replace(mustReadCSI(f))
	}
	files["m/lib.sh"] = strings.ReplaceAll(files["m/lib.sh"], "sleep ", "sleep 0 || sleep ")
	for name, body := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.MkdirAll(filepath.Join(dir, "tmp"), 0o755)
	nodes := []odfNode{{"m0", []string{"/dev/disk/by-id/virtio-sos-data-1"}}, {"m1", []string{"/dev/disk/by-id/virtio-sos-data-1"}},
		{"m2", []string{"/dev/disk/by-id/virtio-sos-data-1"}}}
	lv, sc, _ := odfManifests(nodes)
	cmd := exec.Command("bash", filepath.Join(dir, "m", "configure-odf.sh"))
	cmd.Env = append(os.Environ(), "PATH="+filepath.Join(dir, "bin")+":"+os.Getenv("PATH"),
		"VIP=192.0.2.10", "DOMAIN=lab.example.com", "ODF_NODES=m0 m1 m2", "ODF_PVS=3", "ODF_STORAGE_CLASS="+odfStorageClass,
		"ODF_LOCALVOLUMES="+lv, "ODF_STORAGECLUSTER="+sc, "ODF_DEFAULT_SC="+defaultSC, "FAKE_LOG="+filepath.Join(dir, "oc.log"))
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "OK ODF ready on 3 disks") {
		t.Fatalf("script failed: %v\n%s", err, out)
	}
	log, _ := os.ReadFile(filepath.Join(dir, "oc.log"))
	return string(log)
}

func TestConfigureODFScript(t *testing.T) {
	log := runODFScript(t, "yes")
	for _, want := range []string{
		"name: local-storage-operator, source: redhat-operators",
		"targetNamespaces: [openshift-local-storage]",
		"label node m2 cluster.ocs.openshift.io/openshift-storage=",
		"APPLYFILE apiVersion: local.storage.openshift.io/v1",
		"name: odf-operator, source: redhat-operators",
		`"value":"odf-console"`,
		"APPLYFILE apiVersion: ocs.openshift.io/v1",
		"kind: StorageSystem",
		"annotate sc ocs-storagecluster-ceph-rbd storageclass.kubernetes.io/is-default-class=true",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("missing %q in the oc calls:\n%s", want, log)
		}
	}
	// LocalVolumes go in before the ODF operator, the StorageCluster after it.
	if i, j, k := strings.Index(log, "kind: LocalVolume"), strings.Index(log, "name: odf-operator"), strings.Index(log, "kind: StorageCluster"); !(i < j && j < k) {
		t.Errorf("order LocalVolume %d < odf-operator %d < StorageCluster %d", i, j, k)
	}
	if log := runODFScript(t, "no"); strings.Contains(log, "is-default-class") {
		t.Errorf("with KubeVirt CSI the default class is left alone:\n%s", log)
	}
}
