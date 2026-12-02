package orchestrator

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
)

var (
	testVMGVR  = schema.GroupVersionResource{Group: "kubevirt.io", Version: "v1", Resource: "virtualmachines"}
	testPVCGVR = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
)

// mountRig is a GenerateISO/MountISO world: masters lab-master-0/1 with root
// disks, VMs in state vmState, and the objects given. VM stops (KubeVirt's
// stop subresource) and rootdisk wipe Jobs are recorded; Jobs complete at
// once; PVC updates fail with a conflict, as they often did on a real
// cluster.
type mountRig struct {
	s     *StepExecutor
	cs    *fake.Clientset
	dyn   *dynamicfake.FakeDynamicClient
	nc    *crd.NestedCluster
	mu    sync.Mutex
	stops []string
	wipes []string
}

const (
	labNs      = "lab-ns"
	isoSnapUID = "iso-snap-uid-2"
	// isoHandle is the backend snapshot of the ISO being mounted.
	isoHandle = "backend-snap-2"
)

var isoSnapCreated = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func newMountRig(t *testing.T, vmState string, objs ...runtime.Object) *mountRig {
	t.Helper()
	r := &mountRig{nc: &crd.NestedCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "lab", Namespace: "oct-shift-on-shift-virt"},
		Spec:       crd.NestedClusterSpec{ClusterName: "lab", Namespace: labNs, StorageClassName: "rbd"},
	}}
	var vms []runtime.Object
	for _, n := range []string{"lab-master-0", "lab-master-1"} {
		r.nc.Status.Nodes = append(r.nc.Status.Nodes, crd.NodeStatus{Name: n, Role: "master"})
		objs = append(objs, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: n + "-rootdisk", Namespace: labNs}})
		vms = append(vms, &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "kubevirt.io/v1", "kind": "VirtualMachine",
			"metadata": map[string]interface{}{"name": n, "namespace": labNs},
			"status":   map[string]interface{}{"printableStatus": vmState},
		}})
	}
	r.cs = fake.NewSimpleClientset(objs...)
	r.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{testVMGVR: "VirtualMachineList", testPVCGVR: "PersistentVolumeClaimList"}, vms...)

	// Wipe Jobs finish at once.
	r.cs.PrependReactor("create", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		job := a.(clienttesting.CreateAction).GetObject().(*batchv1.Job)
		if job.Labels["oct-shift-on-shift-virt/component"] == "rootdisk-wipe" {
			r.mu.Lock()
			r.wipes = append(r.wipes, job.Name)
			r.mu.Unlock()
		}
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		// A pod to read logs from (readFileFromPVC); a repeated name is fine.
		_ = r.cs.Tracker().Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-pod", Namespace: job.Namespace,
			Labels: map[string]string{"job-name": job.Name}}})
		return false, nil, nil
	})
	r.cs.PrependReactor("update", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, "iso", nil)
	})
	// PVCs are created through the dynamic client and read through the typed
	// one: keep one store, and bind them at once.
	r.dyn.PrependReactor("create", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
		u := a.(clienttesting.CreateAction).GetObject().(*unstructured.Unstructured)
		var pvc corev1.PersistentVolumeClaim
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &pvc); err != nil {
			return true, nil, err
		}
		pvc.Status.Phase = corev1.ClaimBound
		_, err := r.cs.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(context.Background(), &pvc, metav1.CreateOptions{})
		return true, u, err
	})
	// KubeVirt's stop subresource: record it and stop the VM.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		parts := strings.Split(req.URL.Path, "/")
		if req.Method != http.MethodPut || len(parts) < 2 || parts[len(parts)-1] != "stop" {
			http.Error(w, "unexpected "+req.Method+" "+req.URL.Path, http.StatusBadRequest)
			return
		}
		name := parts[len(parts)-2]
		r.mu.Lock()
		r.stops = append(r.stops, name)
		r.mu.Unlock()
		vm, err := r.dyn.Resource(testVMGVR).Namespace(labNs).Get(req.Context(), name, metav1.GetOptions{})
		if err == nil {
			_ = unstructured.SetNestedField(vm.Object, "Stopped", "status", "printableStatus")
			_, err = r.dyn.Resource(testVMGVR).Namespace(labNs).Update(req.Context(), vm, metav1.UpdateOptions{})
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	r.s = NewStepExecutor(&k8s.Client{Clientset: r.cs, DynamicClient: r.dyn, RestConfig: &rest.Config{Host: srv.URL}}, logging.New())
	return r
}

// isoSnap is the destination VolumeSnapshot lab-iso being mounted.
func isoSnap() *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
		"metadata": map[string]interface{}{"name": "lab-iso", "namespace": labNs},
	}}
	u.SetUID(isoSnapUID)
	u.SetCreationTimestamp(metav1.NewTime(isoSnapCreated))
	return u
}

// isoPVC is an existing ISO PVC with generation tag gen ("" = untagged),
// created at created.
func isoPVC(node, gen string, created time.Time) *corev1.PersistentVolumeClaim {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: node + "-iso", Namespace: labNs, UID: types.UID("pvc-" + node),
		CreationTimestamp: metav1.NewTime(created),
	}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	if gen != "" {
		pvc.Annotations = map[string]string{isoGenerationAnnotation: gen}
	}
	return pvc
}

func (r *mountRig) mount(t *testing.T) {
	t.Helper()
	if err := r.s.mountISOOnNodes(context.Background(), r.nc, isoSnap(), isoHandle); err != nil {
		t.Fatalf("mount: %v", err)
	}
}

// noWrites checks that only reads reached the API: no VM stopped, no Job,
// no PVC or Secret written, no snapshot touched.
func (r *mountRig) noWrites(t *testing.T) {
	t.Helper()
	if len(r.stops) != 0 || len(r.wipes) != 0 || len(r.dyn.Actions()) != 0 {
		t.Errorf("stopped %v, wiped %v, dynamic calls %v; want none", r.stops, r.wipes, r.dyn.Actions())
	}
	for _, a := range r.cs.Actions() {
		if a.GetVerb() != "get" {
			t.Errorf("unexpected call: %v", a)
		}
	}
}

// kubeconfig is the kubeconfig Secret PostInstall stores, created at created.
func kubeconfig(created time.Time) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "lab-kubeconfig", Namespace: labNs, CreationTimestamp: metav1.NewTime(created)},
		Data: map[string][]byte{"kubeconfig": []byte("apiVersion: v1")}}
}

// keptAsIs checks that no VM was stopped, no disk wiped and every ISO PVC is
// the one that was there (same UID), wired as the VM's cdrom.
func (r *mountRig) keptAsIs(t *testing.T) {
	t.Helper()
	if len(r.stops) != 0 || len(r.wipes) != 0 {
		t.Errorf("stopped %v, wiped %v; want neither", r.stops, r.wipes)
	}
	for _, n := range r.nc.Status.Nodes {
		pvc, err := r.cs.CoreV1().PersistentVolumeClaims(labNs).Get(context.Background(), n.Name+"-iso", metav1.GetOptions{})
		if err != nil || string(pvc.UID) != "pvc-"+n.Name {
			t.Errorf("%s: the ISO PVC must be kept (err %v)", n.Name, err)
		}
		r.cdromWired(t, n.Name)
	}
}

func (r *mountRig) cdromWired(t *testing.T, vm string) {
	t.Helper()
	u, err := r.dyn.Resource(testVMGVR).Namespace(labNs).Get(context.Background(), vm, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vols, _, _ := unstructured.NestedSlice(u.Object, "spec", "template", "spec", "volumes")
	for _, v := range vols {
		if claim, _, _ := unstructured.NestedString(v.(map[string]interface{}), "persistentVolumeClaim", "claimName"); claim == vm+"-iso" {
			return
		}
	}
	t.Errorf("%s: ISO cdrom not wired", vm)
}

// A MountISO re-run when every ISO PVC already holds this ISO: nothing is
// stopped, wiped or recreated.
func TestMountISORerunWithCurrentISO(t *testing.T) {
	later := isoSnapCreated.Add(time.Minute)
	r := newMountRig(t, "Running", isoPVC("lab-master-0", isoHandle, later), isoPVC("lab-master-1", isoHandle, later))
	r.mount(t)
	r.keptAsIs(t)
}

// The copy in the cluster namespace re-made on the same backend snapshot (a
// new VolumeSnapshot, newer than the PVCs) holds the same ISO: the PVCs are
// current, the masters are neither stopped nor wiped. Keyed on the copy's
// UID, every PVC looked stale.
func TestMountISOCopyRemadeOnSameBackendSnapshot(t *testing.T) {
	earlier := isoSnapCreated.Add(-time.Hour)
	r := newMountRig(t, "Running", isoPVC("lab-master-0", isoHandle, earlier), isoPVC("lab-master-1", isoHandle, earlier))
	r.mount(t)
	r.keptAsIs(t)
}

// Earlier versions tagged ISO PVCs with the copy's UID, and 0.7.0 with a
// separate update that lost conflicts, so some are untagged. Restored from
// this copy (its UID, or created after it), they hold this ISO: a re-run
// (here on running masters) must not stop or wipe them. It did: a master of
// a Ready cluster was stopped that way.
func TestMountISORerunWithPVCsFromOlderVersions(t *testing.T) {
	later := isoSnapCreated.Add(2 * time.Minute)
	r := newMountRig(t, "Running", isoPVC("lab-master-0", isoSnapUID, later), isoPVC("lab-master-1", "", later))
	r.mount(t)
	r.keptAsIs(t)
}

// The tag goes into the create request, so a PVC update conflict cannot lose
// it, and the next run finds every PVC current. A first mount with no ISO
// PVC yet wipes nothing, though the root disks exist (the old guard tested a
// Get result that is never nil, so it wiped them).
func TestMountISOTagSurvivesUpdateConflicts(t *testing.T) {
	r := newMountRig(t, "Stopped")
	r.mount(t)
	if len(r.wipes) != 0 {
		t.Errorf("first mount wiped %v", r.wipes)
	}
	for _, n := range r.nc.Status.Nodes {
		pvc, err := r.cs.CoreV1().PersistentVolumeClaims(labNs).Get(context.Background(), n.Name+"-iso", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := pvc.Annotations[isoGenerationAnnotation]; got != isoHandle {
			t.Errorf("%s: generation tag %q, want %q", n.Name, got, isoHandle)
		}
		if src := pvc.Spec.DataSource; src == nil || src.Kind != "VolumeSnapshot" || src.Name != "lab-iso" {
			t.Errorf("%s: dataSource %+v", n.Name, src)
		}
	}
	for _, a := range r.cs.Actions() {
		if a.GetVerb() == "update" && a.GetResource().Resource == "persistentvolumeclaims" {
			t.Errorf("unexpected PVC update: %v", a)
		}
	}

	// Re-run with the masters running.
	for _, n := range r.nc.Status.Nodes {
		vm, _ := r.dyn.Resource(testVMGVR).Namespace(labNs).Get(context.Background(), n.Name, metav1.GetOptions{})
		_ = unstructured.SetNestedField(vm.Object, "Running", "status", "printableStatus")
		if _, err := r.dyn.Resource(testVMGVR).Namespace(labNs).Update(context.Background(), vm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	before := map[string]string{}
	for _, n := range r.nc.Status.Nodes {
		pvc, _ := r.cs.CoreV1().PersistentVolumeClaims(labNs).Get(context.Background(), n.Name+"-iso", metav1.GetOptions{})
		before[n.Name] = string(pvc.UID) + pvc.ResourceVersion
	}
	r.mount(t)
	if len(r.stops) != 0 || len(r.wipes) != 0 {
		t.Errorf("re-run stopped %v, wiped %v; want neither", r.stops, r.wipes)
	}
	for _, n := range r.nc.Status.Nodes {
		pvc, err := r.cs.CoreV1().PersistentVolumeClaims(labNs).Get(context.Background(), n.Name+"-iso", metav1.GetOptions{})
		if err != nil || string(pvc.UID)+pvc.ResourceVersion != before[n.Name] {
			t.Errorf("%s: the ISO PVC must be kept on a re-run (err %v)", n.Name, err)
		}
	}
}

// A genuinely new ISO (the PVC holds an earlier one: another backend
// snapshot, or untagged and older than the copy): the VM is stopped, its root
// disk's boot sectors wiped so it boots the new ISO, and the PVC recreated
// from the new snapshot with its tag.
func TestMountISONewISORemountsAndWipes(t *testing.T) {
	r := newMountRig(t, "Running",
		isoPVC("lab-master-0", "backend-snap-1", isoSnapCreated.Add(-time.Hour)),
		isoPVC("lab-master-1", "", isoSnapCreated.Add(-time.Hour)))
	r.mount(t)
	if strings.Join(r.stops, ",") != "lab-master-0,lab-master-1" {
		t.Errorf("stopped %v, want both masters", r.stops)
	}
	if strings.Join(r.wipes, ",") != "lab-master-0-rootdisk-wipe,lab-master-1-rootdisk-wipe" {
		t.Errorf("wiped %v, want both root disks", r.wipes)
	}
	for _, n := range r.nc.Status.Nodes {
		pvc, err := r.cs.CoreV1().PersistentVolumeClaims(labNs).Get(context.Background(), n.Name+"-iso", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if string(pvc.UID) == "pvc-"+n.Name || pvc.Annotations[isoGenerationAnnotation] != isoHandle {
			t.Errorf("%s: the ISO PVC must be recreated with tag %s (uid %s, tag %q)", n.Name, isoHandle, pvc.UID, pvc.Annotations[isoGenerationAnnotation])
		}
		r.cdromWired(t, n.Name)
	}
}

// An installed cluster (kubeconfig Secret present) is never touched by a
// MountISO or GenerateISO re-run: no snapshot work, no VM stop, no wipe, no
// new install state.
func TestISOPhasesSkipInstalledCluster(t *testing.T) {
	for name, phase := range map[string]func(*StepExecutor, context.Context, *crd.NestedCluster) error{
		"MountISO": (*StepExecutor).mountISO, "GenerateISO": (*StepExecutor).generateISO,
	} {
		r := newMountRig(t, "Running", kubeconfig(isoSnapCreated), isoPVC("lab-master-0", "backend-snap-1", isoSnapCreated.Add(-time.Hour)))
		if err := phase(r.s, context.Background(), r.nc); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		r.noWrites(t)
	}
}

// Whether the cluster is installed must be known: a failed read (here a 500)
// fails the phase instead of letting it run on what may be a live cluster.
// So does an empty kubeconfig Secret. A kubeconfig Secret older than the
// NestedCluster was left by an earlier cluster: the phase fails saying so
// instead of skipping silently.
// (ConfigureNodes uses the same clusterInstalled.)
func TestISOPhasesFailClosedOnInstalledCheck(t *testing.T) {
	quickInstalledCheck(t)
	phases := map[string]func(*StepExecutor, context.Context, *crd.NestedCluster) error{
		"MountISO": (*StepExecutor).mountISO, "GenerateISO": (*StepExecutor).generateISO,
	}
	for name, phase := range phases {
		r := newMountRig(t, "Running")
		r.cs.PrependReactor("get", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(context.DeadlineExceeded)
		})
		if err := phase(r.s, context.Background(), r.nc); err == nil || !strings.Contains(err.Error(), "checking whether the cluster is installed") {
			t.Errorf("%s with an unreadable kubeconfig Secret: got %v", name, err)
		}
		r.noWrites(t)
	}
	for name, phase := range phases {
		empty := kubeconfig(isoSnapCreated)
		empty.Data["kubeconfig"] = nil
		r := newMountRig(t, "Running", empty)
		if err := phase(r.s, context.Background(), r.nc); err == nil || !strings.Contains(err.Error(), "has no kubeconfig") {
			t.Errorf("%s with an empty kubeconfig Secret: got %v", name, err)
		}
		r.noWrites(t)
	}
	for name, phase := range phases {
		r := newMountRig(t, "Running", kubeconfig(isoSnapCreated.Add(-time.Hour)))
		r.nc.CreationTimestamp = metav1.NewTime(isoSnapCreated)
		if err := phase(r.s, context.Background(), r.nc); err == nil || !strings.Contains(err.Error(), "older than this NestedCluster") {
			t.Errorf("%s with a leftover kubeconfig Secret: got %v", name, err)
		}
		r.noWrites(t)

		// This cluster's PostInstall overwrote that leftover (an update keeps
		// the creation time) and recorded it: the cluster is installed.
		r = newMountRig(t, "Running", kubeconfig(isoSnapCreated.Add(-time.Hour)))
		r.nc.CreationTimestamp = metav1.NewTime(isoSnapCreated)
		r.nc.Status.KubeconfigRef = "lab-kubeconfig"
		if err := phase(r.s, context.Background(), r.nc); err != nil {
			t.Errorf("%s on an installed cluster whose Secret predates it: %v", name, err)
		}
		r.noWrites(t)
	}
}

// Once GenerateISO has written a new ISO, the snapshot of the previous one is
// deleted, even if a later step fails, so MountISO snapshots the new ISO
// (MountISO only creates a snapshot that does not exist, so a re-generated
// ISO used to never reach the nodes). Its new backend snapshot makes every
// ISO PVC stale.
func TestGenerateISORetiresTheOldISOSnapshot(t *testing.T) {
	r := newMountRig(t, "Stopped",
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "lab-pull-secret", Namespace: labNs}, Data: map[string][]byte{".dockerconfigjson": []byte(`{"auths":{}}`)}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "lab-ssh-key", Namespace: labNs}, Data: map[string][]byte{"ssh-publickey": []byte("ssh-ed25519 AAAA test")}})
	r.nc.Status.ReleaseImage = "quay.io/example/release@sha256:1"
	vsGVR := schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}
	for _, name := range []string{"lab-iso-block-snap", "other-iso-block-snap"} {
		if err := r.dyn.Tracker().Add(&unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
			"metadata": map[string]interface{}{"name": name, "namespace": r.nc.Namespace},
		}}); err != nil {
			t.Fatal(err)
		}
	}

	// The fake pod logs are not an image reference, so the run stops after
	// the ISO: at reading the release's installer image.
	err := r.s.generateISO(context.Background(), r.nc)
	if err == nil || !strings.Contains(err.Error(), "unexpected installer image") {
		t.Fatalf("want the run to get past the ISO Job, got %v", err)
	}
	if _, err := r.dyn.Resource(vsGVR).Namespace(r.nc.Namespace).Get(context.Background(), "lab-iso-block-snap", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the snapshot of the previous ISO must be deleted: %v", err)
	}
	if _, err := r.dyn.Resource(vsGVR).Namespace(r.nc.Namespace).Get(context.Background(), "other-iso-block-snap", metav1.GetOptions{}); err != nil {
		t.Errorf("another cluster's ISO snapshot must stay: %v", err)
	}
}

// An ISO PVC that cannot be read is not taken for a missing one: the phase
// fails (and is retried) instead of stopping the VM.
func TestMountISOStopsNothingWhenPVCUnreadable(t *testing.T) {
	r := newMountRig(t, "Running")
	r.cs.PrependReactor("get", "persistentvolumeclaims", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(context.DeadlineExceeded)
	})
	if err := r.s.mountISOOnNodes(context.Background(), r.nc, isoSnap(), isoHandle); err == nil {
		t.Fatal("want an error")
	}
	if len(r.stops) != 0 || len(r.wipes) != 0 {
		t.Errorf("stopped %v, wiped %v; want neither", r.stops, r.wipes)
	}
}
