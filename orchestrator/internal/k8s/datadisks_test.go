package k8s

import (
	"context"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func dataDisk(n string, rwx bool) VMDataDisk {
	d := VMDataDisk{Name: "data-" + n, Serial: "sos-data-" + n, DVName: "m0-data-" + n, SizeGi: 100, StorageClassName: "rbd"}
	if rwx {
		d.AccessModes, d.VolumeMode = []string{"ReadWriteMany"}, "Block"
	}
	return d
}

// Data disks follow the root disk: virtio with their serial, a volume, and a
// blank DataVolume template; RWX Block when asked, else CDI's defaults.
func TestCreateVMWithDataDisks(t *testing.T) {
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	c := &Client{DynamicClient: dyn}
	if _, err := c.CreateVM(context.Background(), VMCreateParams{Name: "m0", Namespace: "c1-ns", ClusterName: "c1", Role: "master",
		CPUCores: 4, MemoryGi: 16, DiskGi: 120, StorageClassName: "rbd", MACAddress: "52:54:00:00:00:01",
		DataDisks: []VMDataDisk{dataDisk("1", true), dataDisk("2", false)}}); err != nil {
		t.Fatal(err)
	}
	vm, err := dyn.Resource(vmGVR).Namespace("c1-ns").Get(context.Background(), "m0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	disks, _, _ := unstructured.NestedSlice(vm.Object, "spec", "template", "spec", "domain", "devices", "disks")
	if len(disks) != 3 || disks[0].(map[string]interface{})["name"] != "rootdisk" {
		t.Fatalf("disks: %v", disks)
	}
	d1 := disks[1].(map[string]interface{})
	if d1["name"] != "data-1" || d1["serial"] != "sos-data-1" || !reflect.DeepEqual(d1["disk"], map[string]interface{}{"bus": "virtio"}) || d1["bootOrder"] != nil {
		t.Fatalf("data disk: %v", d1)
	}
	vols, _, _ := unstructured.NestedSlice(vm.Object, "spec", "template", "spec", "volumes")
	if len(vols) != 3 || vols[2].(map[string]interface{})["dataVolume"].(map[string]interface{})["name"] != "m0-data-2" {
		t.Fatalf("volumes: %v", vols)
	}
	dvts, _, _ := unstructured.NestedSlice(vm.Object, "spec", "dataVolumeTemplates")
	if len(dvts) != 3 {
		t.Fatalf("dataVolumeTemplates: %v", dvts)
	}
	rwx, _, _ := unstructured.NestedMap(dvts[1].(map[string]interface{}), "spec", "storage")
	if !reflect.DeepEqual(rwx["accessModes"], []interface{}{"ReadWriteMany"}) || rwx["volumeMode"] != "Block" || rwx["storageClassName"] != "rbd" {
		t.Fatalf("RWX data disk storage: %v", rwx)
	}
	def, _, _ := unstructured.NestedMap(dvts[2].(map[string]interface{}), "spec", "storage")
	if _, ok := def["accessModes"]; ok {
		t.Fatalf("profile data disk must leave the access modes to CDI: %v", def)
	}
	if src, _, _ := unstructured.NestedMap(dvts[2].(map[string]interface{}), "spec", "source"); src["blank"] == nil {
		t.Fatalf("data disk must be blank: %v", src)
	}
}

func TestAddDataDisksIsIdempotent(t *testing.T) {
	vm := &unstructured.Unstructured{Object: map[string]interface{}{"spec": map[string]interface{}{
		"template": map[string]interface{}{"spec": map[string]interface{}{
			"domain":  map[string]interface{}{"devices": map[string]interface{}{"disks": []interface{}{map[string]interface{}{"name": "rootdisk"}}}},
			"volumes": []interface{}{map[string]interface{}{"name": "rootdisk"}},
		}}}}}
	for i := 0; i < 2; i++ {
		if err := AddDataDisks(vm, []VMDataDisk{dataDisk("1", true)}); err != nil {
			t.Fatal(err)
		}
	}
	disks, _, _ := unstructured.NestedSlice(vm.Object, "spec", "template", "spec", "domain", "devices", "disks")
	dvts, _, _ := unstructured.NestedSlice(vm.Object, "spec", "dataVolumeTemplates")
	if len(disks) != 2 || len(dvts) != 1 {
		t.Fatalf("after two adds: %d disks, %d templates", len(disks), len(dvts))
	}
}

// Day 2: the template gets the missing disks (once), and a running instance
// counts as done only when it lists every one of them.
func TestEnsureVMDataDisksAndVMIHasVolumes(t *testing.T) {
	vm := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kubevirt.io/v1", "kind": "VirtualMachine",
		"metadata": map[string]interface{}{"name": "m0", "namespace": "c1-ns"},
		"spec": map[string]interface{}{"template": map[string]interface{}{"spec": map[string]interface{}{
			"domain":  map[string]interface{}{"devices": map[string]interface{}{"disks": []interface{}{map[string]interface{}{"name": "rootdisk"}}}},
			"volumes": []interface{}{map[string]interface{}{"name": "rootdisk"}},
		}}}}}
	vmi := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kubevirt.io/v1", "kind": "VirtualMachineInstance",
		"metadata": map[string]interface{}{"name": "m0", "namespace": "c1-ns"},
		"spec":     map[string]interface{}{"volumes": []interface{}{map[string]interface{}{"name": "rootdisk"}}}}}
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), vm, vmi)
	c := &Client{DynamicClient: dyn}
	ctx := context.Background()
	if running, all, err := c.VMIHasVolumes(ctx, "c1-ns", "m0", []string{"data-1"}); err != nil || !running || all {
		t.Fatalf("before: running %v all %v err %v", running, all, err)
	}
	for i := 0; i < 2; i++ {
		if err := c.EnsureVMDataDisks(ctx, "c1-ns", "m0", []VMDataDisk{dataDisk("1", true)}); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := dyn.Resource(vmGVR).Namespace("c1-ns").Get(ctx, "m0", metav1.GetOptions{})
	disks, _, _ := unstructured.NestedSlice(got.Object, "spec", "template", "spec", "domain", "devices", "disks")
	if len(disks) != 2 {
		t.Fatalf("template disks: %v", disks)
	}
	if running, all, _ := c.VMIHasVolumes(ctx, "c1-ns", "gone", []string{"data-1"}); running || all {
		t.Fatal("no VMI: not running")
	}
	if running, all, _ := c.VMIHasVolumes(ctx, "c1-ns", "m0", nil); !running || !all {
		t.Fatal("nothing wanted: done")
	}
}
