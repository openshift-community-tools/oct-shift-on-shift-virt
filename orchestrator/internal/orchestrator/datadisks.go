package orchestrator

import (
	"context"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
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
// else whatever the profile prefers, else RWO.
func (s *StepExecutor) dataDiskAccessFor(ctx context.Context, nc *crd.NestedCluster, sc string) dataDiskAccess {
	if sc == nc.Spec.StorageClassName {
		return accessRWXBlock
	}
	sets, err := s.hostClaimPropertySets(ctx, sc)
	if err != nil || len(sets) == 0 {
		return accessRWO
	}
	for _, set := range sets {
		if set.VolumeMode == "Block" {
			for _, m := range set.AccessModes {
				if m == "ReadWriteMany" {
					return accessRWXBlock
				}
			}
		}
	}
	return accessProfile
}

// vmDataDisks resolves the data disks of node VM vm (role) for k8s.CreateVM.
// access caches dataDiskAccessFor per class across the cluster's VMs.
func (s *StepExecutor) vmDataDisks(ctx context.Context, nc *crd.NestedCluster, vm, role string, access map[string]dataDiskAccess) []k8s.VMDataDisk {
	var out []k8s.VMDataDisk
	for _, d := range nc.Spec.DataDisksFor(role) {
		a, seen := access[d.StorageClassName]
		if !seen {
			a = s.dataDiskAccessFor(ctx, nc, d.StorageClassName)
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
	return out
}
