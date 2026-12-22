package k8s

import (
	"context"
	stderrors "errors"
	"fmt"
	"log"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var (
	vsGVR = schema.GroupVersionResource{
		Group:    "snapshot.storage.k8s.io",
		Version:  "v1",
		Resource: "volumesnapshots",
	}
	vscGVR = schema.GroupVersionResource{
		Group:    "snapshot.storage.k8s.io",
		Version:  "v1",
		Resource: "volumesnapshotcontents",
	}
)

func (c *Client) CreateVolumeSnapshot(ctx context.Context, namespace, name, pvcName, snapshotClassName string) error {
	vs := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": namespace,
			},
			"spec": map[string]interface{}{
				"volumeSnapshotClassName": snapshotClassName,
				"source": map[string]interface{}{
					"persistentVolumeClaimName": pvcName,
				},
			},
		},
	}

	_, err := c.DynamicClient.Resource(vsGVR).Namespace(namespace).Create(ctx, vs, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		existing, gerr := c.DynamicClient.Resource(vsGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		if gerr != nil {
			// Unknown is not reusable: it may be the snapshot GenerateISO
			// has just deleted, whose handle must not be mounted again.
			return fmt.Errorf("checking the existing snapshot %s/%s: %w", namespace, name, gerr)
		}
		if existing.GetDeletionTimestamp() != nil {
			// Same AlreadyExists-while-terminating race as PVCs: wait it
			// out and re-create instead of trusting a dying object.
			if err := c.waitGVRGone(ctx, vsGVR, namespace, name, 3*time.Minute); err != nil {
				return err
			}
			_, err = c.DynamicClient.Resource(vsGVR).Namespace(namespace).Create(ctx, vs, metav1.CreateOptions{})
			if errors.IsAlreadyExists(err) {
				return nil
			}
			return err
		}
		return nil
	}
	return err
}

// waitGVRGone polls until a (cluster- or namespaced-) resource stops
// existing. Pass ns="" for cluster-scoped resources.
func (c *Client) waitGVRGone(ctx context.Context, gvr schema.GroupVersionResource, ns, name string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var err error
		if ns == "" {
			_, err = c.DynamicClient.Resource(gvr).Get(ctx, name, metav1.GetOptions{})
		} else {
			_, err = c.DynamicClient.Resource(gvr).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
		}
		if errors.IsNotFound(err) {
			return nil
		}
		if err != nil && !errors.IsGone(err) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s %s/%s still present after %v", gvr.Resource, ns, name, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// WaitForVolumeSnapshot waits until the snapshot is readyToUse and returns
// the VolumeSnapshotContent name, the CSI driver name, and the snapshot handle.
func (c *Client) WaitForVolumeSnapshot(ctx context.Context, namespace, name string, timeout time.Duration) (contentName, driver, handle string, err error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return "", "", "", err
		}
		vs, getErr := c.DynamicClient.Resource(vsGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		if getErr != nil {
			return "", "", "", fmt.Errorf("getting snapshot %s: %w", name, getErr)
		}
		ready, _, _ := unstructured.NestedBool(vs.Object, "status", "readyToUse")
		// A snapshot being deleted is not ready, whatever its status says:
		// its backend snapshot is going (GenerateISO deletes the old ISO's).
		// The wait fails once it is gone.
		if ready && vs.GetDeletionTimestamp() == nil {
			cn, _, _ := unstructured.NestedString(vs.Object, "status", "boundVolumeSnapshotContentName")
			if cn == "" {
				return "", "", "", fmt.Errorf("snapshot %s ready but no content name", name)
			}
			vsc, getErr := c.DynamicClient.Resource(vscGVR).Get(ctx, cn, metav1.GetOptions{})
			if getErr != nil {
				return "", "", "", fmt.Errorf("getting content %s: %w", cn, getErr)
			}
			d, _, _ := unstructured.NestedString(vsc.Object, "spec", "driver")
			h, _, _ := unstructured.NestedString(vsc.Object, "status", "snapshotHandle")
			return cn, d, h, nil
		}
		select {
		case <-ctx.Done():
			return "", "", "", ctx.Err()
		case <-time.After(snapshotPoll):
		}
	}
	return "", "", "", fmt.Errorf("snapshot %s not ready within %v", name, timeout)
}

// CloneSnapshotToNamespace creates a static VolumeSnapshotContent (named
// contentName) and a pre-bound VolumeSnapshot in the destination namespace,
// pointing at the same underlying CSI snapshot handle. This is the standard
// cross-namespace snapshot restore pattern — no pods or network access
// required. The content is cluster-scoped: give it a name no earlier install
// used (a content can outlive its install, stuck deleting).
//
// The content is Retain: the backend snapshot belongs to the source snapshot
// (the agent ISO's in the operator namespace, an Express master's golden
// snapshot), and the source's own content deletes it. Deleting a copy then
// needs no CSI call and no snapshotter secret. ISO copies used to be Delete
// without the deletion-secret annotations only dynamically created contents
// get, so on ceph-csi every teardown waited for them ("provided secret is
// empty"); copying those annotations instead would have made deleting a copy
// delete the backend snapshot the source still uses.
func (c *Client) CloneSnapshotToNamespace(ctx context.Context, dstNs, dstSnapshotName, contentName, driver, snapshotHandle, snapshotClassName string) error {
	// Re-entrancy: keep an existing pair bound to this handle, whatever its
	// content is called (installs before per-install names used
	// "<snapshot>-content"). Not ready yet (a restart right after creating
	// it) is fine: the caller waits for it.
	if ok, err := c.clonedSnapshotUsable(ctx, dstNs, dstSnapshotName, snapshotHandle); err != nil || ok {
		return err
	}
	// Otherwise remove the snapshot and every content pointing at it, and wait
	// for them to be gone, before recreating: a phase retry that recreates the
	// VolumeSnapshot (new UID) leaves the pre-bound content reporting
	// SnapshotContentMisbound forever, so the snapshot never goes ready
	// (observed after an engine restart mid-MountISO), and a content left by
	// an earlier cluster with the same name may still be there.
	if err := c.DeleteClonedSnapshots(ctx, dstNs, 90*time.Second, dstSnapshotName); err != nil {
		return fmt.Errorf("sweeping stale snapshot %s/%s: %w", dstNs, dstSnapshotName, err)
	}

	vsc := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshotContent",
			"metadata": map[string]interface{}{
				"name": contentName,
			},
			"spec": map[string]interface{}{
				"deletionPolicy": "Retain",
				"driver":         driver,
				"source": map[string]interface{}{
					"snapshotHandle": snapshotHandle,
				},
				"volumeSnapshotClassName": snapshotClassName,
				"volumeSnapshotRef": map[string]interface{}{
					"name":      dstSnapshotName,
					"namespace": dstNs,
				},
			},
		},
	}

	_, err := c.DynamicClient.Resource(vscGVR).Create(ctx, vsc, metav1.CreateOptions{})
	if err != nil && !errors.IsAlreadyExists(err) {
		return fmt.Errorf("creating VolumeSnapshotContent %s: %w", contentName, err)
	}

	vs := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]interface{}{
				"name":      dstSnapshotName,
				"namespace": dstNs,
			},
			"spec": map[string]interface{}{
				// CDI refuses to clone from a snapshot without a class.
				"volumeSnapshotClassName": snapshotClassName,
				"source": map[string]interface{}{
					"volumeSnapshotContentName": contentName,
				},
			},
		},
	}

	_, err = c.DynamicClient.Resource(vsGVR).Namespace(dstNs).Create(ctx, vs, metav1.CreateOptions{})
	if err != nil && !errors.IsAlreadyExists(err) {
		return fmt.Errorf("creating VolumeSnapshot %s in %s: %w", dstSnapshotName, dstNs, err)
	}

	return nil
}

// CreatePVCFromSnapshot creates a Block-mode PVC restored from a VolumeSnapshot,
// with annotations set in the same request (nothing to lose to a conflict).
//
// This is the agent ISO cdrom. It is RWX, like the VM root disks on the same
// class, so a node VM is live-migratable for the whole install. Up to 0.9.0 it
// was RWO: a VM with the ISO attached could not migrate, so an eviction (a
// host drain, or the Kube Descheduler's KubeVirtRelieveAndMigrate profile)
// restarted it, killing the bootstrap host or a master mid-install. With
// LiveMigrateIfPossible an eviction now migrates it instead.
func (c *Client) CreatePVCFromSnapshot(ctx context.Context, namespace, name, snapshotName, storageClassName, size string, annotations map[string]string) error {
	return c.createPVCFromSnapshot(ctx, namespace, name, snapshotName, storageClassName, size, []string{"ReadWriteMany"}, nil, annotations)
}

// CreatePVCFromSnapshotModes is CreatePVCFromSnapshot with explicit access
// modes and labels (Express clone disks are RWX Block, like the master's).
func (c *Client) CreatePVCFromSnapshotModes(ctx context.Context, namespace, name, snapshotName, storageClassName, size string, accessModes []string, labels map[string]string) error {
	return c.createPVCFromSnapshot(ctx, namespace, name, snapshotName, storageClassName, size, accessModes, labels, nil)
}

func (c *Client) createPVCFromSnapshot(ctx context.Context, namespace, name, snapshotName, storageClassName, size string, accessModes []string, labels, annotations map[string]string) error {
	modes := make([]interface{}, 0, len(accessModes))
	for _, m := range accessModes {
		modes = append(modes, m)
	}
	lbl := map[string]interface{}{}
	for k, v := range labels {
		lbl[k] = v
	}
	ann := map[string]interface{}{}
	for k, v := range annotations {
		ann[k] = v
	}
	pvc := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "PersistentVolumeClaim",
			"metadata": map[string]interface{}{
				"name":        name,
				"namespace":   namespace,
				"labels":      lbl,
				"annotations": ann,
			},
			"spec": map[string]interface{}{
				"accessModes":      modes,
				"volumeMode":       "Block",
				"storageClassName": storageClassName,
				"resources": map[string]interface{}{
					"requests": map[string]interface{}{
						"storage": size,
					},
				},
				"dataSource": map[string]interface{}{
					"name":     snapshotName,
					"kind":     "VolumeSnapshot",
					"apiGroup": "snapshot.storage.k8s.io",
				},
			},
		},
	}

	pvcGVR := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "persistentvolumeclaims"}
	_, err := c.DynamicClient.Resource(pvcGVR).Namespace(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		return c.reclaimTerminatingPVC(ctx, namespace, name, func() error {
			_, err := c.DynamicClient.Resource(pvcGVR).Namespace(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			if errors.IsAlreadyExists(err) {
				return nil
			}
			return err
		})
	}
	return err
}

func (c *Client) DeleteVolumeSnapshot(ctx context.Context, namespace, name string) error {
	err := c.DynamicClient.Resource(vsGVR).Namespace(namespace).Delete(ctx, name, metav1.DeleteOptions{})
	if errors.IsNotFound(err) {
		return nil
	}
	return err
}

func (c *Client) DeleteVolumeSnapshotContent(ctx context.Context, name string) error {
	err := c.DynamicClient.Resource(vscGVR).Delete(ctx, name, metav1.DeleteOptions{})
	if errors.IsNotFound(err) {
		return nil
	}
	return err
}

// snapshotPoll is how often DeleteClonedSnapshots and WaitForVolumeSnapshot
// check (tests shorten it).
var snapshotPoll = 5 * time.Second

// clonedSnapshotUsable reports whether the VolumeSnapshot ns/name and the
// content it names (whatever that name is) are a live pair on handle: neither
// is being deleted, and the content's volumeSnapshotRef UID is the snapshot's
// (or not set yet: the snapshot controller is still binding them). Ready or
// not: only a wrong UID (SnapshotContentMisbound, it never goes ready), a
// wrong handle, or a dying object needs a new pair.
func (c *Client) clonedSnapshotUsable(ctx context.Context, ns, name, handle string) (bool, error) {
	vs, err := c.DynamicClient.Resource(vsGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking snapshot %s/%s: %w", ns, name, err)
	}
	if vs.GetDeletionTimestamp() != nil {
		return false, nil
	}
	contentName, _, _ := unstructured.NestedString(vs.Object, "spec", "source", "volumeSnapshotContentName")
	if contentName == "" {
		contentName, _, _ = unstructured.NestedString(vs.Object, "status", "boundVolumeSnapshotContentName")
	}
	if contentName == "" {
		return false, nil
	}
	content, err := c.DynamicClient.Resource(vscGVR).Get(ctx, contentName, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking snapshot content %s: %w", contentName, err)
	}
	if content.GetDeletionTimestamp() != nil {
		return false, nil
	}
	refUID, _, _ := unstructured.NestedString(content.Object, "spec", "volumeSnapshotRef", "uid")
	return (refUID == "" || refUID == string(vs.GetUID())) && contentHandle(content) == handle, nil
}

// contentHandle is the backend snapshot a VolumeSnapshotContent stands for.
func contentHandle(content *unstructured.Unstructured) string {
	if h, _, _ := unstructured.NestedString(content.Object, "spec", "source", "snapshotHandle"); h != "" {
		return h
	}
	h, _, _ := unstructured.NestedString(content.Object, "status", "snapshotHandle")
	return h
}

// retainContents sets deletionPolicy Retain on contents that are not Retain
// yet (copies made before CloneSnapshotToNamespace made them Retain).
func (c *Client) retainContents(ctx context.Context, contents []unstructured.Unstructured) error {
	for i := range contents {
		if policy, _, _ := unstructured.NestedString(contents[i].Object, "spec", "deletionPolicy"); policy == "Retain" {
			continue
		}
		_, err := c.DynamicClient.Resource(vscGVR).Patch(ctx, contents[i].GetName(), types.MergePatchType,
			[]byte(`{"spec":{"deletionPolicy":"Retain"}}`), metav1.PatchOptions{})
		if err != nil && !errors.IsNotFound(err) {
			return fmt.Errorf("keeping the backend snapshot of content %s: %w", contents[i].GetName(), err)
		}
	}
	return nil
}

// DeleteClonedSnapshots deletes VolumeSnapshots made by
// CloneSnapshotToNamespace in ns, then every VolumeSnapshotContent pointing
// at them, whatever its name (each install names its contents differently),
// and waits until all of them are gone, for at most twice grace.
//
// Those contents are made Retain first, before their snapshots are deleted:
// the backend snapshot is the source's (see CloneSnapshotToNamespace). Copies
// made by earlier versions are Delete: deleting one would delete the source's
// backend snapshot under it and the next copy, or, on a driver that needs a
// secret, never finish (its snapshot waits for it, so teardown waited the
// whole grace period). One already stuck that way is finished by the CSI
// sidecar once it is Retain.
//
// A content still terminating after grace with its VolumeSnapshot gone has
// its finalizers removed: nothing would ever finish it, because the CSI
// sidecar deletes a bound content only once it has seen its VolumeSnapshot
// being deleted. One stuck that way under
// volumesnapshotcontent-bound-protection kept its fixed name taken, and a new
// cluster with the same name then failed at MountISO (M-SOS-15). Only contents
// referencing these snapshots are touched.
func (c *Client) DeleteClonedSnapshots(ctx context.Context, ns string, grace time.Duration, names ...string) error {
	contents, err := c.contentsForSnapshots(ctx, ns, names...)
	if err != nil {
		return err
	}
	if err := c.retainContents(ctx, contents); err != nil {
		return err
	}
	// A failed delete does not stop the others; its error is reported if the
	// object is still there at the end.
	var errs []error
	for _, name := range names {
		if err := c.DeleteVolumeSnapshot(ctx, ns, name); err != nil {
			errs = append(errs, fmt.Errorf("deleting snapshot %s/%s: %w", ns, name, err))
		}
	}
	for i := range contents {
		if contents[i].GetDeletionTimestamp() != nil {
			continue
		}
		if err := c.DeleteVolumeSnapshotContent(ctx, contents[i].GetName()); err != nil {
			errs = append(errs, fmt.Errorf("deleting snapshot content %s: %w", contents[i].GetName(), err))
		}
	}
	deadline := time.Now().Add(2 * grace)
	releaseErrs := map[string]error{}
	for {
		present := map[string]bool{}
		for _, name := range names {
			_, err := c.DynamicClient.Resource(vsGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if err == nil {
				present[name] = true
			} else if !errors.IsNotFound(err) {
				return fmt.Errorf("checking snapshot %s/%s: %w", ns, name, err)
			}
		}
		left, err := c.contentsForSnapshots(ctx, ns, names...)
		if err != nil {
			return err
		}
		if len(present) == 0 && len(left) == 0 {
			return nil
		}
		for i := range left {
			snap, _, _ := unstructured.NestedString(left[i].Object, "spec", "volumeSnapshotRef", "name")
			if present[snap] || !stuckFor(&left[i], grace) {
				continue
			}
			if err := c.releaseContent(ctx, &left[i], fmt.Sprintf("terminating for over %v with its snapshot %s/%s gone", grace, ns, snap)); err != nil {
				releaseErrs[left[i].GetName()] = err
			}
		}
		if time.Now().After(deadline) {
			stuck := make([]string, 0, len(left))
			for i := range left {
				stuck = append(stuck, left[i].GetName())
				if err := releaseErrs[left[i].GetName()]; err != nil {
					errs = append(errs, err)
				}
			}
			still := make([]string, 0, len(present))
			for name := range present {
				still = append(still, name)
			}
			sort.Strings(still)
			return stderrors.Join(append(errs, fmt.Errorf("snapshots %v in %s or contents %v still there after %v", still, ns, stuck, 2*grace))...)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(snapshotPoll):
		}
	}
}

// RetainedContent returns the backend snapshot handle of the VolumeSnapshot
// ns/name and the name of its content when that content is Retain (a Retain
// VolumeSnapshotClass): deleting the snapshot then leaves the backend snapshot
// behind. Its copies in cluster namespaces are Retain by design and never
// delete it, so only the snapshot's own content counts. Empty when the
// snapshot or its content is gone, or the content is Delete.
func (c *Client) RetainedContent(ctx context.Context, ns, name string) (handle, content string, err error) {
	vs, err := c.DynamicClient.Resource(vsGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	bound, _, _ := unstructured.NestedString(vs.Object, "status", "boundVolumeSnapshotContentName")
	if bound == "" {
		return "", "", nil
	}
	vsc, err := c.DynamicClient.Resource(vscGVR).Get(ctx, bound, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	if policy, _, _ := unstructured.NestedString(vsc.Object, "spec", "deletionPolicy"); policy != "Retain" {
		return "", "", nil
	}
	return contentHandle(vsc), bound, nil
}

// releaseContent removes the finalizers of a VolumeSnapshotContent stuck
// deleting. Its backend snapshot is not deleted through it: the handle is
// logged for a manual cleanup if nothing else owns it.
func (c *Client) releaseContent(ctx context.Context, content *unstructured.Unstructured, why string) error {
	log.Printf("[snapshot] volumeSnapshotContent %s %s: removing its finalizers %v; its backend snapshot (snapshotHandle=%s) may need manual cleanup",
		content.GetName(), why, content.GetFinalizers(), contentHandle(content))
	_, err := c.DynamicClient.Resource(vscGVR).Patch(ctx, content.GetName(), types.MergePatchType,
		[]byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("removing the finalizers of snapshot content %s: %w", content.GetName(), err)
	}
	return nil
}

// stuckFor: the object has been terminating for longer than d and still has
// finalizers.
func stuckFor(obj *unstructured.Unstructured, d time.Duration) bool {
	ts := obj.GetDeletionTimestamp()
	return ts != nil && time.Since(ts.Time) >= d && len(obj.GetFinalizers()) > 0
}
