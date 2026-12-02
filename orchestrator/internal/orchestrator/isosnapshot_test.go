package orchestrator

import (
	"context"
	"strings"
	"testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"

	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

func vsc(name, driver string, isDefault bool) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("snapshot.storage.k8s.io/v1")
	u.SetKind("VolumeSnapshotClass")
	u.SetName(name)
	u.Object["driver"] = driver
	if isDefault {
		u.SetAnnotations(map[string]string{"snapshot.storage.kubernetes.io/is-default-class": "true"})
	}
	return u
}

// The ISO snapshot class used to be hardcoded to one lab's ODF name
// (odf-storagecluster-rbdplugin-snapclass); other ODF installs call it
// ocs-storagecluster-rbdplugin-snapclass and MountISO failed there. It must
// follow the VM StorageClass's driver, even when another driver's class is
// the cluster default.
func TestISOSnapshotClassFollowsDriver(t *testing.T) {
	cs := fake.NewSimpleClientset(
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "ocs-storage-ceph-rbd-virt-replica2"}, Provisioner: "openshift-storage.rbd.csi.ceph.com"},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "localsc"}, Provisioner: "kubernetes.io/no-provisioner"},
	)
	scheme := runtime.NewScheme()
	gvr := schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshotclasses"}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{gvr: "VolumeSnapshotClassList"},
		vsc("px-csi-snapclass", "pxd.portworx.com", true),
		vsc("ocs-storagecluster-cephfsplugin-snapclass", "openshift-storage.cephfs.csi.ceph.com", false),
		vsc("ocs-storagecluster-rbdplugin-snapclass", "openshift-storage.rbd.csi.ceph.com", false),
	)
	s := &StepExecutor{client: &k8s.Client{Clientset: cs, DynamicClient: dyn}}

	got, err := s.isoSnapshotClass(context.Background(), "ocs-storage-ceph-rbd-virt-replica2")
	if err != nil || got != "ocs-storagecluster-rbdplugin-snapclass" {
		t.Fatalf("RBD class: got %q, %v; want ocs-storagecluster-rbdplugin-snapclass", got, err)
	}
	if _, err := s.isoSnapshotClass(context.Background(), "localsc"); err == nil || !strings.Contains(err.Error(), "no VolumeSnapshotClass") {
		t.Fatalf("no-provisioner class must fail with an actionable error, got %v", err)
	}
}

var testVSCGVR = schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshotcontents"}

func testSnapContent(name, refNs, refName, policy string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshotContent",
		"metadata": map[string]interface{}{"name": name},
		"spec": map[string]interface{}{"deletionPolicy": policy,
			"volumeSnapshotRef": map[string]interface{}{"namespace": refNs, "name": refName}},
	}}
}

// M-SOS-15: the content behind a snapshot shared into the cluster namespace
// is cluster-scoped. Its name is new for every install (start of the
// NestedCluster UID), so a leftover of an earlier cluster with the same name
// cannot block the next one.
func TestSnapshotContentNameIsPerInstall(t *testing.T) {
	a := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "lab", UID: "1a2b3c4d-5e6f-7a8b-9c0d-1e2f3a4b5c6d"}}
	b := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "lab", UID: "9f8e7d6c-5e6f-7a8b-9c0d-1e2f3a4b5c6d"}}
	if got := snapshotContentName(a, "lab-iso"); got != "lab-iso-1a2b3c4d-content" {
		t.Errorf("got %q", got)
	}
	if snapshotContentName(a, "lab-iso") == snapshotContentName(b, "lab-iso") {
		t.Error("two installs with the same cluster name share a content name")
	}
}

// Teardown removes the ISO's copy in the cluster namespace and its content,
// whatever the content is called (installs before per-install names used
// "<cluster>-iso-content"), and a clone's shared golden snapshots the same
// way. Contents of other snapshots, namespaces or policies stay.
func TestDeleteClusterRemovesSnapshotContents(t *testing.T) {
	ctx := context.Background()
	vsGVR := schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			testCUDNGVR: "ClusterUserDefinedNetworkList", hostRouteGVR: "RouteList",
			testVSCGVR: "VolumeSnapshotContentList", vsGVR: "VolumeSnapshotList",
		},
		&unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
			"metadata": map[string]interface{}{"name": "lab-iso", "namespace": "lab-ns"}}},
		testSnapContent("lab-iso-content", "lab-ns", "lab-iso", "Delete"),
		testSnapContent("lab-iso-1a2b3c4d-content", "lab-ns", "lab-iso", "Delete"),
		testSnapContent("lab-lab-master-0-golden-content", "lab-ns", "lab-lab-master-0-golden", "Retain"),
		testSnapContent("lab-lab-master-1-golden-1a2b3c4d-content", "lab-ns", "lab-lab-master-1-golden", "Retain"),
		testSnapContent("lab-ns-pvc-content", "lab-ns", "user-snap", "Retain"),
		testSnapContent("team-iso-content", "team-a", "lab-iso", "Delete"),
	)
	s := &StepExecutor{client: &k8s.Client{Clientset: fake.NewSimpleClientset(), DynamicClient: dyn}, logger: logging.New()}
	nc := &crd.NestedCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "lab", Namespace: "oct-shift-on-shift-virt"},
		Spec: crd.NestedClusterSpec{ClusterName: "lab", Namespace: "lab-ns",
			Source: &crd.ClusterSource{Master: "gold"}},
	}
	if err := s.DeleteCluster(ctx, nc); err != nil {
		t.Fatalf("DeleteCluster: %v", err)
	}
	if _, err := dyn.Resource(vsGVR).Namespace("lab-ns").Get(ctx, "lab-iso", metav1.GetOptions{}); err == nil {
		t.Error("ISO snapshot copy still present")
	}
	left, err := dyn.Resource(testVSCGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, c := range left.Items {
		names = append(names, c.GetName())
	}
	if strings.Join(names, " ") != "lab-ns-pvc-content team-iso-content" {
		t.Errorf("contents left: %v", names)
	}
}
