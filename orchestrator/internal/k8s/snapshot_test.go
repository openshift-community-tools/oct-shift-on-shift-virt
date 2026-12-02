package k8s

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
)

const boundProtection = "snapshot.storage.kubernetes.io/volumesnapshotcontent-bound-protection"

func testContent(name, refNs, refName string, deleting time.Duration, finalizers ...string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshotContent",
		"metadata": map[string]interface{}{"name": name},
		"spec": map[string]interface{}{
			"deletionPolicy":    "Delete",
			"source":            map[string]interface{}{"snapshotHandle": "handle-1"},
			"volumeSnapshotRef": map[string]interface{}{"namespace": refNs, "name": refName, "uid": "old-uid"},
		},
	}}
	if deleting > 0 {
		ts := metav1.NewTime(time.Now().Add(-deleting))
		u.SetDeletionTimestamp(&ts)
	}
	if len(finalizers) > 0 {
		u.SetFinalizers(finalizers)
	}
	return u
}

func testSnapshot(ns, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
		"metadata": map[string]interface{}{"name": name, "namespace": ns},
	}}
}

// boundPair is a pre-bound VolumeSnapshot ns/name (UID "vs-uid") and its
// content on handle with deletionPolicy Delete, as CloneSnapshotToNamespace
// made them up to 0.7.0; ready sets readyToUse.
func boundPair(ns, name, contentName, handle string, ready bool) (*unstructured.Unstructured, *unstructured.Unstructured) {
	vs := testSnapshot(ns, name)
	vs.SetUID("vs-uid")
	vs.Object["spec"] = map[string]interface{}{"source": map[string]interface{}{"volumeSnapshotContentName": contentName}}
	if ready {
		vs.Object["status"] = map[string]interface{}{"readyToUse": true, "boundVolumeSnapshotContentName": contentName}
	}
	content := testContent(contentName, ns, name, 0, boundProtection)
	_ = unstructured.SetNestedField(content.Object, "vs-uid", "spec", "volumeSnapshotRef", "uid")
	_ = unstructured.SetNestedField(content.Object, handle, "spec", "source", "snapshotHandle")
	return vs, content
}

// fakeSnapshots is a fake dynamic client that handles VolumeSnapshotContents
// like the API server and the snapshot controller: deleting one with
// finalizers only marks it, and it goes once they are removed. Each time a
// content with deletionPolicy Delete is deleted, directly or through its
// VolumeSnapshot, its handle is recorded in backendDeletes: that is when the
// CSI sidecar deletes the backend snapshot.
//
// With sidecar set it also plays a CSI sidecar that cannot delete backend
// snapshots (ceph-csi without a snapshotter secret: "provided secret is
// empty"): a deleted Retain content goes at once (the sidecar only removes its
// finalizer), a Delete one stays terminating, until it is made Retain.
type fakeSnapshots struct {
	*Client
	backendDeletes []string
	sidecar        bool
}

func snapshotClient(t *testing.T, objs ...runtime.Object) *fakeSnapshots {
	t.Helper()
	old := snapshotPoll
	snapshotPoll = time.Millisecond
	t.Cleanup(func() { snapshotPoll = old })
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{vsGVR: "VolumeSnapshotList", vscGVR: "VolumeSnapshotContentList"}, objs...)
	f := &fakeSnapshots{Client: &Client{DynamicClient: dyn}}
	tracker := dyn.Tracker()
	content := func(name string) *unstructured.Unstructured {
		obj, err := tracker.Get(vscGVR, "", name)
		if err != nil {
			return nil
		}
		return obj.(*unstructured.Unstructured)
	}
	policy := func(u *unstructured.Unstructured) string {
		p, _, _ := unstructured.NestedString(u.Object, "spec", "deletionPolicy")
		return p
	}
	recordBackendDelete := func(u *unstructured.Unstructured) {
		if policy(u) == "Delete" {
			f.backendDeletes = append(f.backendDeletes, contentHandle(u))
		}
	}
	// The object goes once nothing holds it: no finalizers, or a sidecar
	// that removes its own from a Retain content.
	released := func(u *unstructured.Unstructured) bool {
		return len(u.GetFinalizers()) == 0 || (f.sidecar && policy(u) == "Retain")
	}
	dyn.PrependReactor("delete", "volumesnapshots", func(a clienttesting.Action) (bool, runtime.Object, error) {
		da := a.(clienttesting.DeleteAction)
		if obj, err := tracker.Get(vsGVR, da.GetNamespace(), da.GetName()); err == nil {
			bound, _, _ := unstructured.NestedString(obj.(*unstructured.Unstructured).Object, "spec", "source", "volumeSnapshotContentName")
			if u := content(bound); u != nil {
				recordBackendDelete(u)
			}
		}
		return false, nil, nil
	})
	dyn.PrependReactor("delete", "volumesnapshotcontents", func(a clienttesting.Action) (bool, runtime.Object, error) {
		u := content(a.(clienttesting.DeleteAction).GetName())
		if u == nil {
			return false, nil, nil
		}
		recordBackendDelete(u)
		if len(u.GetFinalizers()) == 0 {
			return false, nil, nil
		}
		if released(u) {
			return true, nil, tracker.Delete(vscGVR, "", u.GetName())
		}
		if u.GetDeletionTimestamp() == nil {
			now := metav1.Now()
			u.SetDeletionTimestamp(&now)
			return true, nil, tracker.Update(vscGVR, u, "")
		}
		return true, nil, nil
	})
	dyn.PrependReactor("patch", "volumesnapshotcontents", func(a clienttesting.Action) (bool, runtime.Object, error) {
		handled, obj, err := clienttesting.ObjectReaction(tracker)(a)
		if err != nil {
			return handled, obj, err
		}
		name := a.(clienttesting.PatchAction).GetName()
		if u := content(name); u != nil && u.GetDeletionTimestamp() != nil && released(u) {
			return true, obj, tracker.Delete(vscGVR, "", name)
		}
		return handled, obj, err
	})
	return f
}

func contentExists(t *testing.T, c *fakeSnapshots, name string) bool {
	t.Helper()
	_, err := c.DynamicClient.Resource(vscGVR).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil && !errors.IsNotFound(err) {
		t.Fatal(err)
	}
	return err == nil
}

// M-SOS-15: an earlier cluster's ISO content, stuck deleting under
// bound-protection with its VolumeSnapshot long gone, kept the fixed name
// "<cluster>-iso-content" taken, and the next cluster with the same name
// failed at MountISO ("still present after 3m0s"). The new install uses a
// name of its own and the stale content of the same snapshot is released.
func TestCloneSnapshotWithStaleContentOfEarlierCluster(t *testing.T) {
	ctx := context.Background()
	c := snapshotClient(t,
		testContent("lab-iso-content", "lab-ns", "lab-iso", time.Hour, boundProtection),
		testContent("team-content", "team-a", "lab-iso", time.Hour, boundProtection),
	)

	if err := c.CloneSnapshotToNamespace(ctx, "lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "csi.example", "handle-2", "snapclass"); err != nil {
		t.Fatalf("clone: %v", err)
	}
	if contentExists(t, c, "lab-iso-content") {
		t.Error("the stale content of the same snapshot must be released")
	}
	if !contentExists(t, c, "team-content") {
		t.Error("a content of another namespace must be left alone")
	}
	got, err := c.DynamicClient.Resource(vscGVR).Get(ctx, "lab-iso-1a2b3c4d-content", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("new content: %v", err)
	}
	if h, _, _ := unstructured.NestedString(got.Object, "spec", "source", "snapshotHandle"); h != "handle-2" {
		t.Errorf("new content handle %q", h)
	}
	vs, err := c.DynamicClient.Resource(vsGVR).Namespace("lab-ns").Get(ctx, "lab-iso", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if n, _, _ := unstructured.NestedString(vs.Object, "spec", "source", "volumeSnapshotContentName"); n != "lab-iso-1a2b3c4d-content" {
		t.Errorf("snapshot bound to %q", n)
	}
}

// Teardown deletes the snapshot, then every content pointing at it whatever
// its name, and waits until they are gone. Contents of other snapshots stay.
func TestDeleteClonedSnapshots(t *testing.T) {
	ctx := context.Background()
	c := snapshotClient(t,
		testSnapshot("lab-ns", "lab-iso"),
		testContent("lab-iso-1a2b3c4d-content", "lab-ns", "lab-iso", 0),
		testContent("lab-iso-content", "lab-ns", "lab-iso", time.Hour, boundProtection),
		testContent("lab-other-content", "lab-ns", "lab-other", 0, boundProtection),
	)
	if err := c.DeleteClonedSnapshots(ctx, "lab-ns", time.Minute, "lab-iso"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := c.DynamicClient.Resource(vsGVR).Namespace("lab-ns").Get(ctx, "lab-iso", metav1.GetOptions{}); !errors.IsNotFound(err) {
		t.Errorf("snapshot still present: %v", err)
	}
	for _, name := range []string{"lab-iso-1a2b3c4d-content", "lab-iso-content"} {
		if contentExists(t, c, name) {
			t.Errorf("%s still present", name)
		}
	}
	if !contentExists(t, c, "lab-other-content") {
		t.Error("a content of another snapshot must be left alone")
	}
	if err := c.DeleteClonedSnapshots(ctx, "lab-ns", time.Minute, "lab-iso"); err != nil {
		t.Errorf("deleting again must succeed: %v", err)
	}
}

// Finalizers are removed only from a content that has been terminating for
// the grace period, and only once its snapshot is gone.
func TestDeleteClonedSnapshotWaitsBeforeReleasing(t *testing.T) {
	short := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 50*time.Millisecond)
	}
	finalizers := func(c *fakeSnapshots, name string) []string {
		u, err := c.DynamicClient.Resource(vscGVR).Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return u.GetFinalizers()
	}

	// Being deleted for a moment only: the CSI sidecar may still finish it.
	c := snapshotClient(t, testContent("lab-iso-content", "lab-ns", "lab-iso", 0, boundProtection))
	ctx, cancel := short()
	defer cancel()
	if err := c.DeleteClonedSnapshots(ctx, "lab-ns", time.Hour, "lab-iso"); err == nil {
		t.Fatal("want a timeout")
	}
	if len(finalizers(c, "lab-iso-content")) == 0 {
		t.Error("finalizers removed before the grace period")
	}

	// The snapshot is still there (stuck): its content is left alone.
	c = snapshotClient(t, testSnapshot("lab-ns", "lab-iso"), testContent("lab-iso-content", "lab-ns", "lab-iso", time.Hour, boundProtection))
	c.DynamicClient.(*dynamicfake.FakeDynamicClient).PrependReactor("delete", "volumesnapshots",
		func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, nil })
	ctx2, cancel2 := short()
	defer cancel2()
	if err := c.DeleteClonedSnapshots(ctx2, "lab-ns", time.Minute, "lab-iso"); err == nil {
		t.Fatal("want a timeout")
	}
	if len(finalizers(c, "lab-iso-content")) == 0 {
		t.Error("finalizers removed while the snapshot still exists")
	}
}

// A cluster built before per-install content names has the pair
// "<cluster>-iso" / "<cluster>-iso-content". A MountISO re-run (an upgrade
// mid-install, or by hand on an installed cluster) must keep it while it is
// ready and on the same handle: deleting it would delete the backend snapshot
// (its content is Delete), which is the source snapshot's own.
func TestCloneSnapshotKeepsOldNamePair(t *testing.T) {
	ctx := context.Background()
	vs, content := boundPair("lab-ns", "lab-iso", "lab-iso-content", "handle-1", true)
	c := snapshotClient(t, vs, content)

	if err := c.CloneSnapshotToNamespace(ctx, "lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "csi.example", "handle-1", "snapclass"); err != nil {
		t.Fatalf("clone: %v", err)
	}
	if got, err := c.DynamicClient.Resource(vsGVR).Namespace("lab-ns").Get(ctx, "lab-iso", metav1.GetOptions{}); err != nil || got.GetUID() != "vs-uid" {
		t.Fatalf("the ready snapshot must be kept as it is: %v", err)
	}
	if !contentExists(t, c, "lab-iso-content") || contentExists(t, c, "lab-iso-1a2b3c4d-content") {
		t.Error("the old content must be kept and no new one made")
	}
	if len(c.backendDeletes) != 0 {
		t.Errorf("backend snapshots deleted: %v", c.backendDeletes)
	}
}

// When the pair must be redone (here: the content is bound to an earlier
// VolumeSnapshot, SnapshotContentMisbound), the old contents are switched to
// Retain before they are deleted, whatever their handle: a backend snapshot
// belongs to its source snapshot, never to a copy.
func TestCloneSnapshotSweepKeepsSharedBackend(t *testing.T) {
	ctx := context.Background()
	vs, content := boundPair("lab-ns", "lab-iso", "lab-iso-content", "handle-1", false)
	content.SetFinalizers(nil) // the sidecar lets a Retain content go at once
	_ = unstructured.SetNestedField(content.Object, "earlier-vs-uid", "spec", "volumeSnapshotRef", "uid")
	oldGen := testContent("lab-iso-0f0f0f0f-content", "lab-ns", "lab-iso", 0)
	_ = unstructured.SetNestedField(oldGen.Object, "handle-0", "spec", "source", "snapshotHandle")
	c := snapshotClient(t, vs, content, oldGen)

	if err := c.CloneSnapshotToNamespace(ctx, "lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "csi.example", "handle-1", "snapclass"); err != nil {
		t.Fatalf("clone: %v", err)
	}
	if len(c.backendDeletes) != 0 {
		t.Fatalf("backend snapshots deleted through a copy: %v", c.backendDeletes)
	}
	if contentExists(t, c, "lab-iso-content") || contentExists(t, c, "lab-iso-0f0f0f0f-content") || !contentExists(t, c, "lab-iso-1a2b3c4d-content") {
		t.Error("the not-ready pair must be replaced by a new content")
	}
	got, err := c.DynamicClient.Resource(vsGVR).Namespace("lab-ns").Get(ctx, "lab-iso", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if n, _, _ := unstructured.NestedString(got.Object, "spec", "source", "volumeSnapshotContentName"); n != "lab-iso-1a2b3c4d-content" {
		t.Errorf("new snapshot bound to %q", n)
	}
}

// A pair bound to this handle but not ready yet (an orchestrator restart right
// after creating it) is kept: the caller waits for it instead of redoing it.
func TestCloneSnapshotKeepsBoundPairNotReadyYet(t *testing.T) {
	ctx := context.Background()
	for _, uid := range []string{"vs-uid", ""} { // bound, or binding not done yet
		vs, content := boundPair("lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "handle-1", false)
		_ = unstructured.SetNestedField(content.Object, uid, "spec", "volumeSnapshotRef", "uid")
		c := snapshotClient(t, vs, content)
		if err := c.CloneSnapshotToNamespace(ctx, "lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "csi.example", "handle-1", "snapclass"); err != nil {
			t.Fatalf("uid %q: clone: %v", uid, err)
		}
		got, err := c.DynamicClient.Resource(vsGVR).Namespace("lab-ns").Get(ctx, "lab-iso", metav1.GetOptions{})
		if err != nil || got.GetUID() != "vs-uid" || len(c.backendDeletes) != 0 {
			t.Errorf("uid %q: the pair must be kept as it is (err %v, backend deletes %v)", uid, err, c.backendDeletes)
		}
	}
}

// A ready pair whose snapshot or content is being deleted is not accepted:
// it is redone, still without deleting the shared backend snapshot.
func TestCloneSnapshotRedoesDyingPair(t *testing.T) {
	ctx := context.Background()
	for _, dying := range []string{"snapshot", "content"} {
		vs, content := boundPair("lab-ns", "lab-iso", "lab-iso-content", "handle-1", true)
		content.SetFinalizers(nil)
		now := metav1.Now()
		if dying == "snapshot" {
			vs.SetDeletionTimestamp(&now)
		} else {
			content.SetDeletionTimestamp(&now)
		}
		c := snapshotClient(t, vs, content)
		if err := c.CloneSnapshotToNamespace(ctx, "lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "csi.example", "handle-1", "snapclass"); err != nil {
			t.Fatalf("dying %s: clone: %v", dying, err)
		}
		if !contentExists(t, c, "lab-iso-1a2b3c4d-content") {
			t.Errorf("dying %s: the pair must be redone", dying)
		}
		for _, h := range c.backendDeletes {
			if h == "handle-1" {
				t.Errorf("dying %s: the shared backend snapshot was deleted", dying)
			}
		}
	}
}

// Deleting several snapshots does not stop at the first failure: the others
// are still deleted, and the failure is reported.
func TestDeleteClonedSnapshotsKeepsGoingAfterAnError(t *testing.T) {
	ctx := context.Background()
	c := snapshotClient(t,
		testSnapshot("lab-ns", "lab-a-golden"), testContent("lab-a-content", "lab-ns", "lab-a-golden", 0),
		testSnapshot("lab-ns", "lab-b-golden"), testContent("lab-b-content", "lab-ns", "lab-b-golden", 0),
	)
	c.DynamicClient.(*dynamicfake.FakeDynamicClient).PrependReactor("delete", "volumesnapshots",
		func(a clienttesting.Action) (bool, runtime.Object, error) {
			if a.(clienttesting.DeleteAction).GetName() == "lab-a-golden" {
				return true, nil, errors.NewInternalError(context.DeadlineExceeded)
			}
			return false, nil, nil
		})
	err := c.DeleteClonedSnapshots(ctx, "lab-ns", 10*time.Millisecond, "lab-a-golden", "lab-b-golden")
	if err == nil || !strings.Contains(err.Error(), "deleting snapshot lab-ns/lab-a-golden") {
		t.Fatalf("want the failure reported, got %v", err)
	}
	if _, gerr := c.DynamicClient.Resource(vsGVR).Namespace("lab-ns").Get(ctx, "lab-b-golden", metav1.GetOptions{}); !errors.IsNotFound(gerr) {
		t.Error("the second snapshot must still be deleted")
	}
	if contentExists(t, c, "lab-a-content") || contentExists(t, c, "lab-b-content") {
		t.Error("both contents must still be deleted")
	}
}

// Teardown logs it when the ISO's source snapshot has a Retain content (a
// Retain VolumeSnapshotClass): its backend snapshot then outlives the
// cluster. The copies on the same handle are Retain by design and do not
// count.
func TestRetainedContent(t *testing.T) {
	ctx := context.Background()
	vs := testSnapshot("ops", "lab-iso-block-snap")
	vs.Object["status"] = map[string]interface{}{"boundVolumeSnapshotContentName": "snapcontent-1"}
	src := testContent("snapcontent-1", "ops", "lab-iso-block-snap", 0)
	clone := testContent("lab-iso-1a2b3c4d-content", "lab-ns", "lab-iso", 0)
	_ = unstructured.SetNestedField(clone.Object, "Retain", "spec", "deletionPolicy")
	c := snapshotClient(t, vs, src, clone)

	if handle, content, err := c.RetainedContent(ctx, "ops", "lab-iso-block-snap"); err != nil || handle != "" || content != "" {
		t.Errorf("a Delete source with a Retain copy: got %q %q %v, want nothing", handle, content, err)
	}
	if _, err := c.DynamicClient.Resource(vscGVR).Patch(ctx, "snapcontent-1", types.MergePatchType,
		[]byte(`{"spec":{"deletionPolicy":"Retain"}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	if handle, content, err := c.RetainedContent(ctx, "ops", "lab-iso-block-snap"); err != nil || handle != "handle-1" || content != "snapcontent-1" {
		t.Errorf("a Retain source: got %q %q %v", handle, content, err)
	}
	if _, content, err := c.RetainedContent(ctx, "ops", "gone"); err != nil || content != "" {
		t.Errorf("a missing snapshot: %q %v", content, err)
	}
}

// A new copy is Retain: deleting it must never delete the source's backend
// snapshot, and needs no snapshotter secret (pre-provisioned contents carry
// no deletion-secret annotations).
func TestCloneSnapshotMakesRetainCopy(t *testing.T) {
	ctx := context.Background()
	c := snapshotClient(t)
	if err := c.CloneSnapshotToNamespace(ctx, "lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "csi.example", "handle-1", "snapclass"); err != nil {
		t.Fatalf("clone: %v", err)
	}
	got, err := c.DynamicClient.Resource(vscGVR).Get(ctx, "lab-iso-1a2b3c4d-content", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if p, _, _ := unstructured.NestedString(got.Object, "spec", "deletionPolicy"); p != "Retain" {
		t.Errorf("deletionPolicy %q, want Retain", p)
	}
}

// Teardown of an ISO copy made up to 0.7.0 (Delete, no snapshotter secret):
// the sidecar can never delete it ("provided secret is empty"), its snapshot
// waited for it, and every teardown sat out the whole grace period. Made
// Retain first, it goes at once, and so does one already stuck terminating.
// No backend snapshot is deleted through a copy.
func TestDeleteClonedSnapshotsOldDeleteCopyGoesAtOnce(t *testing.T) {
	vs, content := boundPair("lab-ns", "lab-iso", "lab-iso-1a2b3c4d-content", "handle-1", true)
	stuck := testContent("lab-iso-content", "lab-ns", "lab-iso", time.Minute, boundProtection)
	c := snapshotClient(t, vs, content, stuck)
	c.sidecar = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := c.DeleteClonedSnapshots(ctx, "lab-ns", time.Hour, "lab-iso"); err != nil {
		t.Fatalf("must not wait for the grace period: %v", err)
	}
	if contentExists(t, c, "lab-iso-1a2b3c4d-content") || contentExists(t, c, "lab-iso-content") {
		t.Error("contents still present")
	}
	if len(c.backendDeletes) != 0 {
		t.Errorf("backend snapshots deleted through a copy: %v", c.backendDeletes)
	}
}

// GenerateISO deletes the old ISO's snapshot; MountISO then creates it again
// and waits for it. The old one must never pass for the new one: a snapshot
// being deleted is not ready, and after AlreadyExists a snapshot that cannot
// be read is an error, not a snapshot to reuse.
func TestCreateAndWaitDoNotTrustAnOldISOSnapshot(t *testing.T) {
	ctx := context.Background()
	dying := testSnapshot("ops", "lab-iso-block-snap")
	now := metav1.Now()
	dying.SetDeletionTimestamp(&now)
	dying.SetFinalizers([]string{"snapshot.storage.kubernetes.io/volumesnapshot-bound-protection"})
	dying.Object["status"] = map[string]interface{}{"readyToUse": true, "boundVolumeSnapshotContentName": "snapcontent-1"}
	content := testContent("snapcontent-1", "ops", "lab-iso-block-snap", 0)
	content.Object["status"] = map[string]interface{}{"snapshotHandle": "handle-1"}
	c := snapshotClient(t, dying, content)

	if _, _, handle, err := c.WaitForVolumeSnapshot(ctx, "ops", "lab-iso-block-snap", 20*time.Millisecond); err == nil {
		t.Errorf("a snapshot being deleted passed as ready (handle %q)", handle)
	}

	c.DynamicClient.(*dynamicfake.FakeDynamicClient).PrependReactor("get", "volumesnapshots",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.NewInternalError(context.DeadlineExceeded)
		})
	if err := c.CreateVolumeSnapshot(ctx, "ops", "lab-iso-block-snap", "lab-iso-block", "snapclass"); err == nil ||
		!strings.Contains(err.Error(), "checking the existing snapshot ops/lab-iso-block-snap") {
		t.Errorf("an existing snapshot that cannot be read: got %v, want an error", err)
	}
}
