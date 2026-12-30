package orchestrator

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// OpenShift Data Foundation on the data disks (spec.odf, phase ConfigureODF).
//
// configure-odf.sh (in the storage scripts ConfigMap) runs in the cluster
// namespace against the nested API: it installs the Local Storage Operator
// and ODF from redhat-operators, labels the storage nodes, applies the
// LocalVolumes and the StorageCluster rendered here, and waits until the
// StorageCluster is Ready.
//
//   - LocalVolumes list the data disks by their by-id paths
//     (/dev/disk/by-id/virtio-sos-data-<n>), never a device filter, so the
//     KubeVirt CSI volumes (SCSI disks) on the same nodes are never taken.
//     Nodes with the same disks share one LocalVolume.
//   - The StorageCluster uses flexible scaling (failure domain host): one
//     device set, replica 1, count = every data disk, so each disk is an OSD
//     and the pools still keep 3 copies on different nodes. Lean resource
//     profile; the Multicloud Object Gateway is left out (NooBaa needs
//     another 6 CPU / 15 GiB, more than test clusters spare).
//   - Re-running is how disks added later become OSDs: the LocalVolumes get
//     the new paths and the count grows.

// odfStorageClass is the Local Storage Operator class of the data disks.
const odfStorageClass = "sos-data-disks"

// odfNode is a nested node that runs ODF and its data disks' by-id paths.
type odfNode struct {
	name  string
	paths []string
}

// odfNodes returns the schedulable nodes with data disks (ODFNodeRoles), in
// node order.
func odfNodes(nc *crd.NestedCluster, nodes []crd.NodeNameEntry) []odfNode {
	roles := map[string]bool{}
	for _, r := range nc.Spec.ODFNodeRoles() {
		roles[r] = true
	}
	var out []odfNode
	for _, n := range nodes {
		if !roles[n.Role] {
			continue
		}
		var paths []string
		for _, d := range nc.Spec.DataDisksFor(n.Role) {
			paths = append(paths, "/dev/disk/by-id/virtio-"+d.Serial())
		}
		if len(paths) > 0 {
			out = append(out, odfNode{name: n.Name, paths: paths})
		}
	}
	return out
}

// odfManifests renders the LocalVolumes (one per distinct set of disks) and
// the StorageCluster for these nodes, and returns the number of OSDs.
func odfManifests(nodes []odfNode) (localVolumes, storageCluster string, osds int) {
	groups := map[string][]string{} // joined paths -> node names
	for _, n := range nodes {
		key := strings.Join(n.paths, ",")
		groups[key] = append(groups[key], n.name)
		osds += len(n.paths)
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		fmt.Fprintf(&b, `apiVersion: local.storage.openshift.io/v1
kind: LocalVolume
metadata:
  name: sos-data-disks-%d
  namespace: openshift-local-storage
spec:
  nodeSelector:
    nodeSelectorTerms:
    - matchExpressions:
      - key: kubernetes.io/hostname
        operator: In
        values: [%s]
  storageClassDevices:
  - storageClassName: %s
    volumeMode: Block
    devicePaths: [%s]
---
`, i, strings.Join(groups[k], ", "), odfStorageClass, strings.ReplaceAll(k, ",", ", "))
	}
	localVolumes = b.String()
	storageCluster = fmt.Sprintf(`apiVersion: ocs.openshift.io/v1
kind: StorageCluster
metadata:
  name: ocs-storagecluster
  namespace: openshift-storage
  annotations:
    cluster.ocs.openshift.io/local-devices: "true"
spec:
  resourceProfile: lean
  manageNodes: false
  monDataDirHostPath: /var/lib/rook
  flexibleScaling: true
  multiCloudGateway:
    reconcileStrategy: ignore
  storageDeviceSets:
  - name: sos-data-disks
    count: %d
    replica: 1
    portable: false
    dataPVCTemplate:
      spec:
        accessModes: [ReadWriteOnce]
        volumeMode: Block
        storageClassName: %s
        resources:
          requests:
            storage: "1"
`, osds, odfStorageClass)
	return localVolumes, storageCluster, osds
}

// configureODF is phase ConfigureODF (and the day-2 EnableODF): non-fatal
// like ConfigureStorage; ODFReady says how it went.
func (s *StepExecutor) configureODF(ctx context.Context, nc *crd.NestedCluster) error {
	if !nc.Spec.ODF.Enabled {
		return nil
	}
	log := s.logger.WithCluster(nc.Spec.ClusterName).WithComponent("odf")
	if err := nc.Spec.ValidateODF(); err != nil {
		setCondition(nc, crd.ConditionODFReady, metav1.ConditionFalse, "NotPossible", err.Error())
		s.updateCRStatus(ctx, nc)
		return nil
	}
	nodes := odfNodes(nc, s.buildNodeList(nc))
	localVolumes, storageCluster, osds := odfManifests(nodes)
	names := make([]string, len(nodes))
	for i, n := range nodes {
		names[i] = n.name
	}
	if err := s.ensureStorageScripts(ctx, nc); err != nil {
		return err
	}
	defaultSC := "no"
	if !nc.Spec.StorageWanted() {
		defaultSC = "yes" // no kubevirt-csi: ODF's RBD class becomes the default
	}
	s.setProgress(ctx, nc, fmt.Sprintf("Installing OpenShift Data Foundation: %d OSDs on %d nodes", osds, len(nodes)))
	log.Info("installing ODF", "nodes", strings.Join(names, ","), "osds", osds)
	_, err := s.runStorageJob(ctx, nc, nc.Spec.ClusterName+"-configure-odf", "configure-odf.sh", []corev1.EnvVar{
		{Name: "ODF_NODES", Value: strings.Join(names, " ")},
		{Name: "ODF_PVS", Value: strconv.Itoa(osds)},
		{Name: "ODF_STORAGE_CLASS", Value: odfStorageClass},
		{Name: "ODF_LOCALVOLUMES", Value: localVolumes},
		{Name: "ODF_STORAGECLUSTER", Value: storageCluster},
		{Name: "ODF_DEFAULT_SC", Value: defaultSC},
	}, 100*time.Minute) // operators + StorageCluster; the script's waits add up to ~90 min
	if err != nil {
		log.Error("ODF not installed (cluster still healthy)", "error", err.Error())
		setCondition(nc, crd.ConditionODFReady, metav1.ConditionFalse, "ConfigureFailed", err.Error())
		s.updateCRStatus(ctx, nc)
		return nil
	}
	setCondition(nc, crd.ConditionODFReady, metav1.ConditionTrue, "Ready",
		fmt.Sprintf("StorageCluster Ready: %d OSDs on %d nodes (lean profile)", osds, len(nodes)))
	s.updateCRStatus(ctx, nc)
	return nil
}
