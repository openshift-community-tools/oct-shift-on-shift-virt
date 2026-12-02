# Uninstalling Shift-on-Shift Virt

The storefront's **Remove** action only disables the console plugin. The orchestrator, its cluster-wide permissions and every nested cluster keep running. To remove the tool completely, use `hack/uninstall.sh` or the manual steps below. You need cluster-admin.

> **This deletes every nested cluster** (VMs, disks, snapshots and the namespaces Shift-on-Shift created for them). Save anything you need from them first.

**Do not just delete the `oct-shift-on-shift-virt` project.** That stops the orchestrator before it can tear the nested clusters down. Their VMs, namespaces and per-cluster bindings stay behind, and the NestedCluster objects hang on their cleanup finalizer. It also leaves the cluster-wide ClusterRoleBinding to the `sos-orchestrator` ServiceAccount in place: anyone allowed to create projects could create the namespace and that ServiceAccount again and inherit the orchestrator's permissions.

## With the script

```bash
hack/uninstall.sh                         # dry run: lists what would be deleted, changes nothing
hack/uninstall.sh --yes                   # uninstall
hack/uninstall.sh --yes --timeout 3600    # allow more than the default 1800 s for the nested clusters
```

The script uses the current `oc` context (set `OC=kubectl` to use kubectl). It selects objects by exact name or by the per-cluster label `oct-shift-on-shift-virt/cluster`, never by a name prefix. Re-running it is safe: whatever is already gone is skipped. If the nested clusters are not gone within the timeout, it stops before touching anything else; check the orchestrator log and run it again.

## What it does, in this order

1. **Disable the plugin**: remove `oct-shift-on-shift-virt` from `consoles.operator.openshift.io/cluster` `spec.plugins`, so nobody creates a nested cluster from the console during the uninstall.
2. **Delete every NestedCluster and wait.** The orchestrator tears each nested cluster down (VMs, Jobs, Routes, snapshots, the per-cluster bindings, the cluster's network, and the cluster namespace if Shift-on-Shift created it), then releases the `sos.octools.io/cleanup` finalizer. The script shows each cluster's phase while it waits and repeats the delete on every check, so a cluster created in the meantime is deleted too (otherwise its finalizer would keep the CRD from being deleted). The orchestrator must be running for this; the script checks that before changing anything. Afterwards it scales the orchestrator to 0 so nothing recreates objects during the remaining steps.
3. **Delete the CRDs** `nestedclusters.octools.io` and `ippools.octools.io` (this also deletes the IP pools).
4. **Delete the cluster-scoped RBAC**, bindings first:
   - ClusterRoleBinding and ClusterRole `oct-shift-on-shift-virt-orchestrator` (from `deploy/install.yaml`);
   - ClusterRoleBinding and ClusterRole `sos-orchestrator-supplemental-v1` and `-v2`, created by older orchestrators;
   - any per-cluster ClusterRoleBinding a teardown left behind (anyuid and nested-storage `oct-sos-kubevirt-csi-pv-reader-<cluster>`), selected by the label `oct-shift-on-shift-virt/cluster`;
   - the shared ClusterRole `oct-sos-kubevirt-csi-pv-reader`.
5. **Delete the ConsolePlugin** `oct-shift-on-shift-virt`.
6. **Delete the namespace** `oct-shift-on-shift-virt`.

## Manually

```bash
# 1. Disable the plugin: remove oct-shift-on-shift-virt from spec.plugins
oc edit consoles.operator.openshift.io cluster

# 2. Tear down the nested clusters (the orchestrator must be running): repeat the delete
#    until the get lists nothing, then stop the orchestrator
oc delete nestedclusters.octools.io --all -A --wait=false
oc get nestedclusters.octools.io -A
oc -n oct-shift-on-shift-virt scale deployment/sos-orchestrator --replicas=0

# 3. CRDs
oc delete crd nestedclusters.octools.io ippools.octools.io

# 4. Cluster-scoped RBAC, bindings first
oc delete clusterrolebinding oct-shift-on-shift-virt-orchestrator sos-orchestrator-supplemental-v1 sos-orchestrator-supplemental-v2 --ignore-not-found
oc delete clusterrolebinding -l oct-shift-on-shift-virt/cluster
oc delete clusterrole oct-shift-on-shift-virt-orchestrator sos-orchestrator-supplemental-v1 sos-orchestrator-supplemental-v2 oct-sos-kubevirt-csi-pv-reader --ignore-not-found

# 5. and 6.
oc delete consoleplugin oct-shift-on-shift-virt
oc delete namespace oct-shift-on-shift-virt
```

## What can be left over

The script lists these at the end; it does not delete them.

- **VolumeSnapshotContents with `deletionPolicy: Retain`.** A Retain content outlives its VolumeSnapshot. Shift-on-Shift shares snapshots into a cluster's namespace through Retain copies: the install ISO (`<cluster>-iso-<id>-content`, sharing the ISO snapshot in `oct-shift-on-shift-virt`) and Express clones (`<clone>-<disk>-golden-<id>-content`, sharing the master's snapshot). Teardown deletes them, but a failed teardown can leave one. If the host VolumeSnapshotClass itself uses Retain, every snapshot Shift-on-Shift took (install ISO, Express golden images) leaves a content behind. List them with the namespace of the snapshot they belonged to:

  ```bash
  oc get volumesnapshotcontents -o jsonpath='{range .items[?(@.spec.deletionPolicy=="Retain")]}{.metadata.name}{"\t"}{.spec.volumeSnapshotRef.namespace}{"/"}{.spec.volumeSnapshotRef.name}{"\n"}{end}'
  ```

  The ones whose namespace is `oct-shift-on-shift-virt` or a nested cluster namespace (the wizard's default is `<cluster>-ns`) were created by Shift-on-Shift. `oc delete volumesnapshotcontent <name>` removes the object but keeps the snapshot on the storage backend. To delete that too, first run `oc patch volumesnapshotcontent <name> --type=merge -p '{"spec":{"deletionPolicy":"Delete"}}'`, but only for a snapshot's own content (the snapshot controller names it `snapcontent-<uid>`). Never do it for a shared copy (`-iso-` or `-golden-` in its name): its backend snapshot belongs to the source snapshot's own content (the ISO's in `oct-shift-on-shift-virt`, the Express master's in its namespace), and the copy has no snapshotter secret, so on ceph-csi the delete hangs and on other drivers it deletes the source's backend snapshot. Delete a copy as it is.
- **A nested cluster's network or namespace** whose teardown failed: `oc get clusteruserdefinednetworks,namespaces -l oct-shift-on-shift-virt/cluster`. Check what is inside before deleting them. A network or namespace without that label was never Shift-on-Shift's, and teardown leaves it alone.

## Older versions: the supplemental ClusterRole

Orchestrators up to 0.7.0 created a ClusterRole and ClusterRoleBinding `sos-orchestrator-supplemental-v1` (later `-v2`) at every start. Everything they granted is in the shipped ClusterRole, so newer orchestrators delete both at start. If the orchestrator log says *could not remove the legacy supplemental RBAC*, delete them by hand:

```bash
oc delete clusterrolebinding,clusterrole sos-orchestrator-supplemental-v1 sos-orchestrator-supplemental-v2 --ignore-not-found
```
