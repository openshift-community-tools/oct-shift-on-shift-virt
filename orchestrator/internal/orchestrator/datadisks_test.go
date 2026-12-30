package orchestrator

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
)

func storageProfile(name string, sets ...map[string]interface{}) *unstructured.Unstructured {
	items := []interface{}{}
	for _, s := range sets {
		items = append(items, s)
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "cdi.kubevirt.io/v1beta1", "kind": "StorageProfile",
		"metadata": map[string]interface{}{"name": name},
		"status":   map[string]interface{}{"claimPropertySets": items},
	}}
}

func cps(mode string, access ...string) map[string]interface{} {
	a := []interface{}{}
	for _, x := range access {
		a = append(a, x)
	}
	return map[string]interface{}{"volumeMode": mode, "accessModes": a}
}

// Data disks on the VM class are RWX Block like the root disks; another class
// gets RWX Block when its StorageProfile offers it, else the profile's choice,
// else RWO.
func TestDataDiskAccessFor(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "cdi.kubevirt.io", Version: "v1beta1", Resource: "storageprofiles"}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "StorageProfileList"},
		storageProfile("ceph-rbd", cps("Filesystem", "ReadWriteOnce"), cps("Block", "ReadWriteMany", "ReadWriteOnce")),
		storageProfile("lvms", cps("Block", "ReadWriteOnce")),
		storageProfile("unknown"))
	s := NewStepExecutor(&k8s.Client{DynamicClient: dyn}, logging.New())
	nc := &crd.NestedCluster{Spec: crd.NestedClusterSpec{StorageClassName: "vm-class"}}
	ctx := context.Background()
	for sc, want := range map[string]dataDiskAccess{
		"vm-class": accessRWXBlock, "ceph-rbd": accessRWXBlock, "lvms": accessProfile, "unknown": accessRWO, "missing": accessRWO,
	} {
		got := s.dataDiskAccessFor(ctx, nc, sc)
		if len(got.modes) != len(want.modes) || got.volumeMode != want.volumeMode || (len(want.modes) > 0 && got.modes[0] != want.modes[0]) {
			t.Errorf("%s: got %+v, want %+v", sc, got, want)
		}
	}
	nc.Spec.Masters.Count = 3
	nc.Spec.DataDisks = []crd.DataDiskSet{{Count: 1, SizeGi: 100}, {Count: 1, SizeGi: 200, StorageClassName: "lvms"}}
	disks := s.vmDataDisks(ctx, nc, "c1-master-0", "master", map[string]dataDiskAccess{})
	if len(disks) != 2 || disks[0].DVName != "c1-master-0-data-1" || disks[0].VolumeMode != "Block" ||
		disks[1].StorageClassName != "lvms" || len(disks[1].AccessModes) != 0 {
		t.Fatalf("vmDataDisks: %+v", disks)
	}
}

// The storage quota makes room for day-2 data disks before they are created.
func TestStorageQuotaWithExtra(t *testing.T) {
	s := NewStepExecutor(&k8s.Client{Clientset: kubefake.NewSimpleClientset()}, logging.New())
	nc := &crd.NestedCluster{Spec: crd.NestedClusterSpec{ClusterName: "c1", Namespace: "c1-ns"}}
	ctx := context.Background()
	if ok, err := s.storageQuotaExists(ctx, nc); ok || err != nil {
		t.Fatalf("no quota yet: %v %v", ok, err)
	}
	base, err := s.ensureStorageQuota(ctx, nc)
	if err != nil {
		t.Fatal(err)
	}
	more, err := s.ensureStorageQuotaWith(ctx, nc, 3*(100<<30))
	if err != nil || more != base+300 {
		t.Fatalf("with 300 GiB more: %d, base %d, err %v", more, base, err)
	}
	if ok, _ := s.storageQuotaExists(ctx, nc); !ok {
		t.Fatal("quota exists now")
	}
}
