package orchestrator

import (
	"context"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/yaml"
)

func TestStorageQuotaGi(t *testing.T) {
	const gi = int64(1) << 30
	cases := []struct {
		existing int64
		allow    int
		virt     bool
		want     int64
	}{
		// The image registry's volume is always added on top of the allowance.
		{0, 0, false, defaultStorageAllowanceGi + imageRegistryGi},
		{360 * gi, 50, false, 410 + imageRegistryGi},
		{360*gi + 1, 50, false, 411 + imageRegistryGi}, // partial Gi rounds up
		{360 * gi, 50, true, 410 + imageRegistryGi + virtualizationBootSourcesGi},
	}
	for _, c := range cases {
		if got := storageQuotaGi(c.existing, c.allow, c.virt); got != c.want {
			t.Errorf("storageQuotaGi(%d, %d, %v) = %d, want %d", c.existing, c.allow, c.virt, got, c.want)
		}
	}
}

func TestEnforcementYAML(t *testing.T) {
	var with, without map[string]interface{}
	if err := yaml.Unmarshal([]byte(enforcementYAML("rbd", "rbd-snap")), &with); err != nil {
		t.Fatal(err)
	}
	if with["allowAll"] != false || with["allowDefault"] != false {
		t.Fatalf("enforcement must be explicit deny-by-default: %v", with)
	}
	m := with["storageSnapshotMapping"].([]interface{})[0].(map[string]interface{})
	if m["volumeSnapshotClasses"].([]interface{})[0] != "rbd-snap" || m["storageClasses"].([]interface{})[0] != "rbd" {
		t.Fatalf("bad snapshot mapping: %v", m)
	}
	if err := yaml.Unmarshal([]byte(enforcementYAML("rbd", "")), &without); err != nil {
		t.Fatal(err)
	}
	if _, ok := without["storageSnapshotMapping"]; ok {
		t.Fatal("no snapshot class must mean no mapping")
	}
}

func TestParseImageLines(t *testing.T) {
	d := strings.Repeat("a", 64)
	logs := "OK nested API reachable\nIMAGE IMG_DRIVER=quay.io/x/y@sha256:" + d + "\n" +
		"IMAGE IMG_BAD=quay.io/x/y:latest\n+ echo IMAGE IMG_TRACE=quay.io/x@sha256:" + d + "\n"
	got := parseImageLines(logs)
	if len(got) != 1 || got["IMG_DRIVER"] != "quay.io/x/y@sha256:"+d {
		t.Fatalf("got %v", got)
	}
}

func TestRenderControllerTemplate(t *testing.T) {
	vars := map[string]string{"HOST_NS": "c-ns", "CLUSTER": "c"}
	for _, k := range []string{"IMG_DRIVER", "IMG_PROVISIONER", "IMG_ATTACHER", "IMG_RESIZER", "IMG_SNAPSHOTTER", "IMG_LIVENESS"} {
		vars[k] = "quay.io/x/" + k + "@sha256:" + strings.Repeat("b", 64)
	}
	out, err := renderTemplate(mustReadCSI("controller.yaml.tmpl"), vars)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "$(CSI_ENDPOINT)") {
		t.Fatal("Kubernetes $(VAR) expansion must survive rendering")
	}
	var dep appsv1.Deployment
	if err := yaml.UnmarshalStrict([]byte(out), &dep); err != nil {
		t.Fatal(err)
	}
	if dep.Namespace != "c-ns" || len(dep.Spec.Template.Spec.Containers) != 6 {
		t.Fatalf("unexpected deployment: ns=%s containers=%d", dep.Namespace, len(dep.Spec.Template.Spec.Containers))
	}
	delete(vars, "IMG_RESIZER")
	if _, err := renderTemplate(mustReadCSI("controller.yaml.tmpl"), vars); err == nil {
		t.Fatal("a missing image must fail rendering")
	}
}

// Every ${VAR} the nested templates use must be one the job script exports.
func TestNestedTemplatePlaceholdersAreProvided(t *testing.T) {
	script := mustReadCSI("configure-storage.sh")
	for _, f := range []string{"nested.yaml.tmpl", "nested-snapclass.yaml.tmpl"} {
		for _, p := range placeholderRe.FindAllString(mustReadCSI(f), -1) {
			v := p[2 : len(p)-1]
			exported := strings.HasPrefix(v, "IMG_") && regexp.MustCompile(`\b`+v+`=[a-z]`).MatchString(script)
			if !exported && v != "INFRA_SC" && v != "INFRA_VSC" && v != "RWX_BLOCK" {
				t.Errorf("%s uses %s but configure-storage.sh never sets it", f, p)
			}
		}
	}
}

func TestVMMap(t *testing.T) {
	nc := &crd.NestedCluster{}
	nc.Status.Nodes = []crd.NodeStatus{{Name: "c-master-0", IP: "10.0.0.100"}, {Name: "c-master-1"}}
	if got := vmMap(nc); got != "10.0.0.100=c-master-0" {
		t.Fatalf("got %q", got)
	}
}

func TestLastFatal(t *testing.T) {
	if got := lastFatal("OK a\nFATAL: first\nFATAL: second\n"); got != "second" {
		t.Fatalf("got %q", got)
	}
}

// F25: host profiles observed on AZ1 and what the nested class may offer.
func TestNestedClaimPropertySets(t *testing.T) {
	rwo := []claimPropertySet{
		{AccessModes: []string{"ReadWriteOnce"}, VolumeMode: "Block"},
		{AccessModes: []string{"ReadWriteOnce"}, VolumeMode: "Filesystem"},
	}
	rwxBlockFirst := append([]claimPropertySet{{AccessModes: []string{"ReadWriteMany"}, VolumeMode: "Block"}}, rwo...)
	cases := []struct {
		name string
		host []claimPropertySet
		want []claimPropertySet
		rwx  bool
	}{
		{"RBD (RWX Block)", []claimPropertySet{
			{AccessModes: []string{"ReadWriteMany"}, VolumeMode: "Block"},
			{AccessModes: []string{"ReadWriteOnce"}, VolumeMode: "Block"},
			{AccessModes: []string{"ReadWriteOnce"}, VolumeMode: "Filesystem"},
		}, rwxBlockFirst, true},
		{"CephFS (Filesystem only)", []claimPropertySet{
			{AccessModes: []string{"ReadWriteMany"}, VolumeMode: "Filesystem"},
			{AccessModes: []string{"ReadWriteOnce"}, VolumeMode: "Filesystem"},
		}, rwo, false},
		{"local block, RWO only", []claimPropertySet{{AccessModes: []string{"ReadWriteOnce"}, VolumeMode: "Block"}}, rwo, false},
		{"NFS-style RWX Block among others", []claimPropertySet{
			{AccessModes: []string{"ReadWriteMany"}, VolumeMode: "Filesystem"},
			{AccessModes: []string{"ReadWriteOnce", "ReadWriteMany"}, VolumeMode: "Block"},
		}, rwxBlockFirst, true},
		{"unknown (profile unreadable)", nil, rwo, false},
	}
	for _, c := range cases {
		got, rwx := nestedClaimPropertySets(c.host)
		if rwx != c.rwx || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v rwx=%v, want %v rwx=%v", c.name, got, rwx, c.want, c.rwx)
		}
	}
}

func TestRegistryScriptEmbedded(t *testing.T) {
	s := mustReadCSI("configure-registry.sh")
	for _, want := range []string{"REGISTRY_OK", "REGISTRY_SKIPPED", "rollout restart deploy/controller-manager", "storageClassName: kubevirt-csi", "ReadWriteOnce", `"rolloutStrategy":"Recreate"`} {
		if !strings.Contains(s, want) {
			t.Errorf("configure-registry.sh lacks %q", want)
		}
	}
}

// With no host class in the spec, nested storage is set up on the host
// default once; a re-run keeps the class the controller is configured for
// (driver-config) even after the host default moved, so it never recreates
// the nested kubevirt-csi StorageClass on another class. A class in the spec
// always wins.
func TestInfraStorageClassKeepsTheConfiguredClass(t *testing.T) {
	ctx := context.Background()
	classes := []runtime.Object{
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "first-default"}, Provisioner: "csi.one"},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "new-default",
			Annotations: map[string]string{"storageclass.kubevirt.io/is-default-virt-class": "true"}}, Provisioner: "csi.two"},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "chosen"}, Provisioner: "csi.three"},
	}
	driverConfig := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "driver-config", Namespace: labNs},
		Data: map[string]string{"infraStorageClassEnforcement": enforcementYAML("first-default", "snap")}}
	for _, c := range []struct {
		name, spec string
		configured bool
		want, prov string
	}{
		{"first time: the host default", "", false, "new-default", "csi.two"},
		{"re-run: the configured class", "", true, "first-default", "csi.one"},
		{"spec class", "chosen", true, "chosen", "csi.three"},
	} {
		objs := classes
		if c.configured {
			objs = append(append([]runtime.Object{}, classes...), driverConfig)
		}
		s := NewStepExecutor(&k8s.Client{Clientset: fake.NewSimpleClientset(objs...)}, logging.New())
		nc := labAt(crd.PhaseConfigureStorage)
		nc.Spec.Storage.InfraStorageClassName = c.spec
		if sc, prov, err := s.infraStorageClass(ctx, nc); err != nil || sc != c.want || prov != c.prov {
			t.Errorf("%s: got %s %s %v, want %s %s", c.name, sc, prov, err, c.want, c.prov)
		}
	}
}
