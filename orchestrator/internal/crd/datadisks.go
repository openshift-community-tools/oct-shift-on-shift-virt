package crd

import (
	"fmt"
	"strings"
)

// Data disks: extra blank disks on the node VMs, for a storage system inside
// the nested cluster (ODF on attached devices, Rook, Portworx, ...), with or
// without the KubeVirt CSI driver. Shift-on-Shift only attaches them.
//
// Every data disk is a virtio disk with the serial sos-data-<n>, so a node
// sees /dev/disk/by-id/virtio-sos-data-<n> (the same on every node) and lsblk
// reports vendor 0x1af4. KubeVirt CSI volumes are hot-plugged SCSI disks
// (vendor QEMU), so a Local Storage Operator filter on the vendor or the
// by-id paths never claims them. The root disk stays /dev/vda, pinned for the
// agent installer with rootDeviceHints.

// DataDiskSet adds Count blank disks of SizeGi GiB to every node VM of Roles.
type DataDiskSet struct {
	Count  int `json:"count"`
	SizeGi int `json:"sizeGi"`
	// Roles: "master", "worker", "infra". Empty means DefaultDataDiskRoles.
	Roles []string `json:"roles,omitempty"`
	// StorageClassName on the host; empty means spec.storageClassName.
	StorageClassName string `json:"storageClassName,omitempty"`
}

// Limits of the API (also in the CRD schema).
const (
	MaxDataDiskSets     = 4 // entries; each day-2 addition is one
	MaxDataDisksPerSet  = 4
	MaxDataDisksPerNode = 8
	MinDataDiskGi       = 10
	MaxDataDiskGi       = 65536
)

// DataDisk is one data disk of one node VM.
type DataDisk struct {
	Index            int // 1-based, per node, in spec order
	SizeGi           int
	StorageClassName string // resolved: never empty for a valid spec
}

// Name is the disk and volume name in the VM.
func (d DataDisk) Name() string { return fmt.Sprintf("data-%d", d.Index) }

// Serial is the disk serial the node sees (/dev/disk/by-id/virtio-<serial>).
func (d DataDisk) Serial() string { return fmt.Sprintf("sos-data-%d", d.Index) }

// DVName is the DataVolume (and PVC) of the disk for node VM vm.
func (d DataDisk) DVName(vm string) string { return vm + "-" + d.Name() }

// DefaultDataDiskRoles is where data disks go when an entry names no roles:
// the workers when there are any (ODF runs there), else the masters (compact).
func (s NestedClusterSpec) DefaultDataDiskRoles() []string {
	if s.nodeCount("worker") > 0 {
		return []string{"worker"}
	}
	return []string{"master"}
}

// RolesOf returns the roles of a data disk entry, defaulted.
func (s NestedClusterSpec) RolesOf(set DataDiskSet) []string {
	if len(set.Roles) == 0 {
		return s.DefaultDataDiskRoles()
	}
	return set.Roles
}

// DataDisksWithRoles returns spec.dataDisks with every entry's roles written
// out (RolesOf), for storing the spec as the API understood it.
func (s NestedClusterSpec) DataDisksWithRoles() []DataDiskSet {
	if len(s.DataDisks) == 0 {
		return nil
	}
	out := make([]DataDiskSet, len(s.DataDisks))
	for i, set := range s.DataDisks {
		set.Roles = append([]string(nil), s.RolesOf(set)...)
		out[i] = set
	}
	return out
}

// DataDisksFor returns the data disks of a node VM of the given role, in
// order. The numbering only depends on the entries before, so an appended
// entry never renames an existing disk.
func (s NestedClusterSpec) DataDisksFor(role string) []DataDisk {
	var out []DataDisk
	for _, set := range s.DataDisks {
		if !containsRole(s.RolesOf(set), role) {
			continue
		}
		sc := set.StorageClassName
		if sc == "" {
			sc = s.StorageClassName
		}
		for i := 0; i < set.Count; i++ {
			out = append(out, DataDisk{Index: len(out) + 1, SizeGi: set.SizeGi, StorageClassName: sc})
		}
	}
	return out
}

// DataDiskGi is the total size of all data disks of the cluster.
func (s NestedClusterSpec) DataDiskGi() int {
	total := 0
	for _, role := range []string{"master", "worker", "infra"} {
		n := s.nodeCount(role)
		for _, d := range s.DataDisksFor(role) {
			total += n * d.SizeGi
		}
	}
	return total
}

// nodeCount is the number of node VMs of a role: spec.nodeNames when set
// (the VMs CreateVMs makes, as the wizard sends them), else the counts.
func (s NestedClusterSpec) nodeCount(role string) int {
	if len(s.NodeNames) > 0 {
		n := 0
		for _, e := range s.NodeNames {
			if e.Role == role {
				n++
			}
		}
		return n
	}
	switch role {
	case "master":
		return s.Masters.Count
	case "worker":
		return s.Workers.Count
	case "infra":
		return s.Infra.Count
	}
	return 0
}

func containsRole(roles []string, role string) bool {
	for _, r := range roles {
		if r == role {
			return true
		}
	}
	return false
}

// ValidateDataDisks checks the data disk entries against the node layout.
func (s NestedClusterSpec) ValidateDataDisks() error {
	if len(s.DataDisks) > MaxDataDiskSets {
		return fmt.Errorf("at most %d data disk entries", MaxDataDiskSets)
	}
	for i, set := range s.DataDisks {
		where := fmt.Sprintf("data disks entry %d", i+1)
		switch {
		case set.Count < 1 || set.Count > MaxDataDisksPerSet:
			return fmt.Errorf("%s: count must be 1 to %d", where, MaxDataDisksPerSet)
		case set.SizeGi < MinDataDiskGi || set.SizeGi > MaxDataDiskGi:
			return fmt.Errorf("%s: size must be %d to %d GiB", where, MinDataDiskGi, MaxDataDiskGi)
		}
		seen := map[string]bool{}
		for _, r := range set.Roles {
			if r != "master" && r != "worker" && r != "infra" {
				return fmt.Errorf("%s: unknown role %q (master, worker or infra)", where, r)
			}
			if seen[r] {
				return fmt.Errorf("%s: role %q listed twice", where, r)
			}
			seen[r] = true
		}
		for _, r := range s.RolesOf(set) {
			if s.nodeCount(r) == 0 {
				return fmt.Errorf("%s: the cluster has no %s nodes", where, r)
			}
		}
		if set.StorageClassName == "" && s.StorageClassName == "" {
			return fmt.Errorf("%s: no storage class (set one, or the cluster's storageClassName)", where)
		}
	}
	for _, r := range []string{"master", "worker", "infra"} {
		if n := len(s.DataDisksFor(r)); n > MaxDataDisksPerNode {
			return fmt.Errorf("%s nodes would get %d data disks; at most %d per node", r, n, MaxDataDisksPerNode)
		}
	}
	return nil
}

// DataDiskSummary describes the data disks per role for logs and messages,
// e.g. "master: 1 x 100 GiB; worker: none".
func (s NestedClusterSpec) DataDiskSummary() string {
	var parts []string
	for _, r := range []string{"master", "worker", "infra"} {
		if s.nodeCount(r) == 0 {
			continue
		}
		disks := s.DataDisksFor(r)
		if len(disks) == 0 {
			continue
		}
		var sizes []string
		for _, d := range disks {
			sizes = append(sizes, fmt.Sprintf("%d GiB", d.SizeGi))
		}
		parts = append(parts, fmt.Sprintf("%s: %s", r, strings.Join(sizes, ", ")))
	}
	return strings.Join(parts, "; ")
}

// AddDataDisksRequest is a day-2 request to add data disks: one new
// spec.dataDisks entry, then a restart of the node VMs that get disks.
type AddDataDisksRequest struct {
	Count            int      `json:"count"`
	SizeGi           int      `json:"sizeGi"`
	Roles            []string `json:"roles,omitempty"`
	StorageClassName string   `json:"storageClassName,omitempty"`
	// RestartMode: RestartRolling (default) or RestartSimultaneous.
	RestartMode string `json:"restartMode,omitempty"`
	// Retry re-runs the attach of the disks already in spec.dataDisks (after
	// a failed addition: DataDisksReady False) without a new entry; Count,
	// SizeGi, Roles and StorageClassName must then be empty.
	Retry bool `json:"retry,omitempty"`
}

// Set is the spec.dataDisks entry of the request (roles not yet defaulted).
func (r AddDataDisksRequest) Set() DataDiskSet {
	return DataDiskSet{Count: r.Count, SizeGi: r.SizeGi, Roles: r.Roles, StorageClassName: r.StorageClassName}
}

// AddDataDisksRefusal says why the request cannot run ("" if it can): only a
// Ready cluster that is not a master, and only an entry that keeps the spec
// valid.
func (nc *NestedCluster) AddDataDisksRefusal(req AddDataDisksRequest) string {
	switch {
	case nc.Status.Phase != PhaseReady:
		return fmt.Sprintf("only a Ready cluster can get data disks (phase %s)", nc.Status.Phase)
	case req.RestartMode != "" && req.RestartMode != RestartRolling && req.RestartMode != RestartSimultaneous:
		return fmt.Sprintf("restartMode must be %q or %q", RestartRolling, RestartSimultaneous)
	case req.Retry && (req.Count != 0 || req.SizeGi != 0 || len(req.Roles) > 0 || req.StorageClassName != ""):
		return "a retry adds no disks: leave count, sizeGi, roles and storageClassName out"
	case req.Retry && len(nc.Spec.DataDisks) == 0:
		return "the cluster has no data disks to attach"
	case req.Retry && nc.ConditionTrue(ConditionDataDisksReady):
		return "every node already runs with its data disks"
	case req.Retry:
		return ""
	case len(nc.Spec.DataDisks) >= MaxDataDiskSets:
		return fmt.Sprintf("the cluster already has %d data disk entries, the most there can be", MaxDataDiskSets)
	}
	spec := nc.Spec
	spec.DataDisks = append(append([]DataDiskSet(nil), nc.Spec.DataDisks...), req.Set())
	if err := spec.ValidateDataDisks(); err != nil {
		return err.Error()
	}
	return ""
}

// ApplyAddDataDisks appends the request's entry, roles written out (nothing
// for a retry).
func (nc *NestedCluster) ApplyAddDataDisks(req AddDataDisksRequest) {
	if req.Retry {
		return
	}
	set := req.Set()
	set.Roles = append([]string(nil), nc.Spec.RolesOf(set)...)
	nc.Spec.DataDisks = append(nc.Spec.DataDisks, set)
}

// ODFConfig installs OpenShift Data Foundation in the nested cluster, on its
// data disks: the Local Storage Operator turns them into PVs (LocalVolumes on
// their by-id paths, so KubeVirt CSI disks are never taken) and a
// StorageCluster (lean profile, flexible scaling) makes every one an OSD.
type ODFConfig struct {
	Enabled bool `json:"enabled,omitempty"`
}

// ODFMinNodes is the fewest nodes with data disks ODF runs on.
const ODFMinNodes = 3

// ODFNodeRoles are the roles whose nodes run ODF: the schedulable ones. In a
// cluster with workers the masters are tainted, so their disks do not count.
func (s NestedClusterSpec) ODFNodeRoles() []string {
	if s.nodeCount("worker") > 0 || s.nodeCount("infra") > 0 {
		return []string{"worker", "infra"}
	}
	return []string{"master"}
}

// ODFNodeCount is the number of schedulable nodes with at least one data disk.
func (s NestedClusterSpec) ODFNodeCount() int {
	n := 0
	for _, r := range s.ODFNodeRoles() {
		if len(s.DataDisksFor(r)) > 0 {
			n += s.nodeCount(r)
		}
	}
	return n
}

// ValidateODF checks that ODF can be installed: OpenShift (ODF comes from the
// Red Hat catalog) and data disks on at least ODFMinNodes schedulable nodes.
func (s NestedClusterSpec) ValidateODF() error {
	if !s.ODF.Enabled {
		return nil
	}
	if s.Distribution == "OKD" {
		return fmt.Errorf("ODF is for OpenShift clusters (it comes from the Red Hat catalog); on OKD install Rook on the data disks yourself")
	}
	if n := s.ODFNodeCount(); n < ODFMinNodes {
		return fmt.Errorf("ODF needs data disks on at least %d schedulable nodes (%s); the cluster has %d",
			ODFMinNodes, strings.Join(s.ODFNodeRoles(), " or "), n)
	}
	return nil
}

// EnableODFRefusal says why ODF cannot be added to the cluster now ("" if it
// can): a Ready cluster whose data disks are on enough schedulable nodes, not
// one where ODF already works.
func (nc *NestedCluster) EnableODFRefusal() string {
	switch {
	case nc.Status.Phase != PhaseReady:
		return fmt.Sprintf("only a Ready cluster can get ODF (phase %s)", nc.Status.Phase)
	case nc.Spec.ODF.Enabled && nc.ConditionTrue(ConditionODFReady):
		return "ODF is already installed on this cluster"
	}
	spec := nc.Spec
	spec.ODF.Enabled = true
	if err := spec.ValidateODF(); err != nil {
		return err.Error()
	}
	return ""
}
