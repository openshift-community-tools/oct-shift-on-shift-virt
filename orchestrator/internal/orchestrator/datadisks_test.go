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
		got, err := s.dataDiskAccessFor(ctx, nc, sc)
		if err != nil {
			t.Fatalf("%s: %v", sc, err)
		}
		if len(got.modes) != len(want.modes) || got.volumeMode != want.volumeMode || (len(want.modes) > 0 && got.modes[0] != want.modes[0]) {
			t.Errorf("%s: got %+v, want %+v", sc, got, want)
		}
	}
	nc.Spec.Masters.Count = 3
	nc.Spec.DataDisks = []crd.DataDiskSet{{Count: 1, SizeGi: 100}, {Count: 1, SizeGi: 200, StorageClassName: "lvms"}}
	disks, err := s.vmDataDisks(ctx, nc, "c1-master-0", "master", map[string]dataDiskAccess{})
	if err != nil {
		t.Fatal(err)
	}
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

// Express: a clone's node VM is the master's VM object copied (root disk
// rewired to the clone's PVC) plus the clone's own blank data disks.
func TestCloneVMGetsItsOwnDataDisks(t *testing.T) {
	master := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kubevirt.io/v1", "kind": "VirtualMachine",
		"metadata": map[string]interface{}{"name": "cluster-master-0", "namespace": "m1-ns",
			"labels": map[string]interface{}{"oct-shift-on-shift-virt/cluster": "m1", "oct-shift-on-shift-virt/role": "master"}},
		"spec": map[string]interface{}{
			"dataVolumeTemplates": []interface{}{map[string]interface{}{"metadata": map[string]interface{}{"name": "cluster-master-0-rootdisk"}}},
			"template": map[string]interface{}{
				"metadata": map[string]interface{}{"labels": map[string]interface{}{"oct-shift-on-shift-virt/cluster": "m1"}},
				"spec": map[string]interface{}{
					"domain":  map[string]interface{}{"devices": map[string]interface{}{"disks": []interface{}{map[string]interface{}{"name": "rootdisk"}}}},
					"volumes": []interface{}{map[string]interface{}{"name": "rootdisk", "dataVolume": map[string]interface{}{"name": "cluster-master-0-rootdisk"}}},
				}}}}}
	obj := cloneVMObject(master, "cluster-master-0", "c1-ns", "m1", "c1", "cluster-master-0-rootdisk")
	s := NewStepExecutor(&k8s.Client{}, logging.New())
	nc := &crd.NestedCluster{Spec: crd.NestedClusterSpec{ClusterName: "c1", StorageClassName: "rbd",
		Masters: crd.NodeSizing{Count: 3}, DataDisks: []crd.DataDiskSet{{Count: 2, SizeGi: 100}}}}
	disks, err := s.vmDataDisks(context.Background(), nc, "cluster-master-0", master.GetLabels()["oct-shift-on-shift-virt/role"], map[string]dataDiskAccess{})
	if err != nil {
		t.Fatal(err)
	}
	if err := k8s.AddDataDisks(obj, disks); err != nil {
		t.Fatal(err)
	}
	vols, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "volumes")
	if len(vols) != 3 {
		t.Fatalf("volumes: %v", vols)
	}
	root := vols[0].(map[string]interface{})
	if root["persistentVolumeClaim"] == nil || root["dataVolume"] != nil {
		t.Fatalf("root disk must stay on the clone's PVC: %v", root)
	}
	dvts, _, _ := unstructured.NestedSlice(obj.Object, "spec", "dataVolumeTemplates")
	if len(dvts) != 2 || dvts[0].(map[string]interface{})["metadata"].(map[string]interface{})["name"] != "cluster-master-0-data-1" {
		t.Fatalf("only the clone's blank data disks are templates: %v", dvts)
	}
}
