package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// dataDiskAccess is how a data disk's DataVolume asks for storage on a class.
type dataDiskAccess struct {
	modes      []string
	volumeMode string
}

var (
	accessRWXBlock = dataDiskAccess{modes: []string{"ReadWriteMany"}, volumeMode: "Block"}
	accessProfile  = dataDiskAccess{}                                 // CDI's StorageProfile decides
	accessRWO      = dataDiskAccess{modes: []string{"ReadWriteOnce"}} // a class CDI knows nothing about
)

func (a dataDiskAccess) migratable() bool { return len(a.modes) == 1 && a.modes[0] == "ReadWriteMany" }

// dataDiskAccessFor decides the access of data disks on class sc. The VM
// class binds RWX Block (the root disks need it), so disks on it get the
// same; another class gets RWX Block when its CDI StorageProfile offers it,
// else whatever the profile prefers, else (no profile, or an empty one) RWO.
// Any other error is returned: a passing API error must not make the disks
// RWO, and so the nodes unmigratable, for good.
func (s *StepExecutor) dataDiskAccessFor(ctx context.Context, nc *crd.NestedCluster, sc string) (dataDiskAccess, error) {
	if sc == nc.Spec.StorageClassName {
		return accessRWXBlock, nil
	}
	sets, err := s.hostClaimPropertySets(ctx, sc)
	if apierrors.IsNotFound(err) || errors.Is(err, errNoClaimPropertySets) || (err == nil && len(sets) == 0) {
		return accessRWO, nil
	}
	if err != nil {
		return dataDiskAccess{}, fmt.Errorf("reading the StorageProfile of %s: %w", sc, err)
	}
	for _, set := range sets {
		if set.VolumeMode == "Block" {
			for _, m := range set.AccessModes {
				if m == "ReadWriteMany" {
					return accessRWXBlock, nil
				}
			}
		}
	}
	return accessProfile, nil
}

// vmDataDisks resolves the data disks of node VM vm (role) for k8s.CreateVM.
// access caches dataDiskAccessFor per class across the cluster's VMs.
func (s *StepExecutor) vmDataDisks(ctx context.Context, nc *crd.NestedCluster, vm, role string, access map[string]dataDiskAccess) ([]k8s.VMDataDisk, error) {
	var out []k8s.VMDataDisk
	for _, d := range nc.Spec.DataDisksFor(role) {
		a, seen := access[d.StorageClassName]
		if !seen {
			var err error
			if a, err = s.dataDiskAccessFor(ctx, nc, d.StorageClassName); err != nil {
				return nil, err
			}
			access[d.StorageClassName] = a
			if !a.migratable() {
				s.logger.WithCluster(nc.Spec.ClusterName).WithComponent("data-disks").Info(
					"data disks on a class without RWX Block: nodes holding them cannot live-migrate, and an eviction restarts them",
					"storageClass", d.StorageClassName)
			}
		}
		out = append(out, k8s.VMDataDisk{
			Name: d.Name(), Serial: d.Serial(), DVName: d.DVName(vm), SizeGi: d.SizeGi,
			StorageClassName: d.StorageClassName, AccessModes: a.modes, VolumeMode: a.volumeMode,
		})
	}
	return out, nil
}

// AddDataDisks is the day-2 step of phase AddDataDisks: every node VM gets the
// data disks spec.dataDisks gives its role (the API appended the new entry),
// and the nodes that lacked some restart to attach them: one at a time with a
// drain in the nested cluster, or all at once (the restart-mode annotation),
// exactly like the virtualization restart. All disks are virtio, so a running
// VM needs that restart (a hot-plugged disk would be SCSI, like the KubeVirt
// CSI volumes a storage system must not take). A retry restarts only the
// nodes whose running instance still lacks a disk.
func (s *StepExecutor) AddDataDisks(ctx context.Context, nc *crd.NestedCluster) error {
	log := s.logger.WithCluster(nc.Spec.ClusterName).WithComponent("data-disks")
	ns := nc.Spec.Namespace
	vms, err := s.client.ListVMs(ctx, ns, nc.Spec.ClusterName)
	if err != nil {
		return err
	}
	access := map[string]dataDiskAccess{}
	disks := map[string][]k8s.VMDataDisk{}
	var nodes []string
	var missing int64
	pvcs := s.client.Clientset.CoreV1().PersistentVolumeClaims(ns)
	for _, vm := range nodeVMs(vms) {
		name := vm.GetName()
		d, err := s.vmDataDisks(ctx, nc, name, vm.GetLabels()["oct-shift-on-shift-virt/role"], access)
		if err != nil {
			return err
		}
		disks[name], nodes = d, append(nodes, name)
		for _, x := range d {
			if _, err := pvcs.Get(ctx, x.DVName, metav1.GetOptions{}); apierrors.IsNotFound(err) {
				missing += int64(x.SizeGi) << 30
			} else if err != nil {
				return fmt.Errorf("checking data disk %s: %w", x.DVName, err)
			}
		}
	}
	// With nested storage the namespace has a storage quota: make room for the
	// new disks first (twice their size: CDI fills a disk through a same-size
	// prime PVC), and settle it again once they exist.
	quota, err := s.storageQuotaExists(ctx, nc)
	if err != nil {
		return err
	}
	if quota && missing > 0 {
		// 2.2x: CDI also grows Filesystem-mode volumes (target and prime) by
		// about 5% for the file system.
		if _, err := s.ensureStorageQuotaWith(ctx, nc, 2*missing+missing/5); err != nil {
			return err
		}
	}
	if err := s.ensureStorageScripts(ctx, nc); err != nil {
		return err
	}
	r := &clusterRestarter{s: s, ctx: ctx, nc: nc, goal: goalDataDisks, disks: disks}
	simultaneous := nc.Spec.NodeCount() == 1 || nc.RestartModeOf() == crd.RestartSimultaneous
	if err := restartNodes(nodes, simultaneous, r, goalDataDisks,
		func(msg string) { s.setProgress(ctx, nc, msg) }, log); err != nil {
		setCondition(nc, crd.ConditionDataDisksReady, metav1.ConditionFalse, "AttachFailed", err.Error())
		s.updateCRStatus(ctx, nc)
		return err
	}
	if quota {
		if _, err := s.ensureStorageQuota(ctx, nc); err != nil {
			log.Error("storage quota not settled after the data disks (it stays larger)", "error", err.Error())
		}
	}
	summary := nc.Spec.DataDiskSummary()
	setCondition(nc, crd.ConditionDataDisksReady, metav1.ConditionTrue, "Attached", summary)
	s.updateCRStatus(ctx, nc)
	log.Info("data disks attached", "disks", summary)
	// With ODF the new disks become OSDs: the LocalVolumes get their paths and
	// the device set grows (non-fatal, ODFReady reports it).
	return s.configureODF(ctx, nc)
}
