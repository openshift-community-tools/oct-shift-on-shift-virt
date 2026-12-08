package api

import (
	"context"
	"sync"
	"time"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// VMPower is the power state of a nested cluster's VMs (masters, workers, the
// bastion), read live from KubeVirt. The phase only says the cluster was
// installed: Ready stays Ready when someone stops the VMs, so the Manage tab
// shows this next to it. The cluster list and detail responses carry it as
// "vms"; it is left out when the VMs could not be read (unknown).
//
// It is read with the orchestrator's ServiceAccount and served behind the
// same permission check as the cluster routes, so it holds counts by state
// only, never VM names.
type VMPower struct {
	Total int `json:"total"`
	// Running counts the VMs that are up: printableStatus Running, or
	// Migrating (a live migration keeps the guest running).
	Running int `json:"running"`
	// States counts the VMs by KubeVirt printableStatus (Running, Stopped,
	// Starting, Stopping, Paused, ErrorUnschedulable, ...). A VM without a
	// status yet counts as NoStatus (KubeVirt's own Unknown means its node
	// is unreachable).
	States map[string]int `json:"states"`
}

// vmNoStatus is the States key of a VM that has no printableStatus yet.
const vmNoStatus = "NoStatus"

// vmListTimeout bounds the VM read, so a slow list never stalls the cluster
// list or detail.
const vmListTimeout = 5 * time.Second

// vmOwner identifies a nested cluster's VMs: those in its namespace
// (spec.namespace) with its cluster label, the rule Express uses for a
// cluster's VMs (clusterVMs) and ListVMs implements.
type vmOwner struct {
	namespace, cluster string
}

func vmRunning(state string) bool {
	return state == "Running" || state == "Migrating"
}

// summarizeVMs groups VMs by owning cluster and counts their states.
func summarizeVMs(vms []unstructured.Unstructured) map[vmOwner]*VMPower {
	out := map[vmOwner]*VMPower{}
	for i := range vms {
		cluster := vms[i].GetLabels()[k8s.ClusterLabel]
		if cluster == "" {
			continue
		}
		key := vmOwner{namespace: vms[i].GetNamespace(), cluster: cluster}
		p := out[key]
		if p == nil {
			p = &VMPower{States: map[string]int{}}
			out[key] = p
		}
		state, _, _ := unstructured.NestedString(vms[i].Object, "status", "printableStatus")
		if state == "" {
			state = vmNoStatus
		}
		p.Total++
		p.States[state]++
		if vmRunning(state) {
			p.Running++
		}
	}
	return out
}

// clusterVMOwner is the key a NestedCluster's VMs are grouped under.
func clusterVMOwner(obj *unstructured.Unstructured) vmOwner {
	cluster, _, _ := unstructured.NestedString(obj.Object, "spec", "clusterName")
	if cluster == "" {
		cluster = obj.GetName()
	}
	return vmOwner{namespace: clusterSecretNamespace(obj), cluster: cluster}
}

// anyReady reports whether a listed cluster is Ready: only those show the
// power state, so without one the VM list is skipped (the Masters tab polls
// the cluster list and never uses it).
func anyReady(items []unstructured.Unstructured) bool {
	for i := range items {
		if phase, _, _ := unstructured.NestedString(items[i].Object, "status", "phase"); phase == string(crd.PhaseReady) {
			return true
		}
	}
	return false
}

// allVMPower reads every nested cluster's VMs in one list call, for the
// cluster list. nil when the list fails: the clusters are then returned
// without "vms".
func (s *Server) allVMPower(ctx context.Context) map[vmOwner]*VMPower {
	ctx, cancel := context.WithTimeout(ctx, vmListTimeout)
	defer cancel()
	vms, err := s.client.ListAllClusterVMs(ctx)
	if err != nil {
		s.vmReadFailed("cannot read VM power state; clusters listed without it", "error", err.Error())
		return nil
	}
	return summarizeVMs(vms)
}

// clusterVMPower reads one cluster's VMs (one list call in its namespace).
// nil when the list fails. A cluster without VMs gets total 0: not unknown.
func (s *Server) clusterVMPower(ctx context.Context, obj *unstructured.Unstructured) *VMPower {
	ctx, cancel := context.WithTimeout(ctx, vmListTimeout)
	defer cancel()
	owner := clusterVMOwner(obj)
	vms, err := s.client.ListVMs(ctx, owner.namespace, owner.cluster)
	if err != nil {
		s.vmReadFailed("cannot read VM power state; cluster returned without it", "cluster", obj.GetName(), "error", err.Error())
		return nil
	}
	return vmPowerFor(summarizeVMs(vms), owner)
}

// vmPowerFor picks one cluster's summary out of a grouped list: total 0 when
// it has no VMs, nil when the VMs are unknown (byOwner nil).
func vmPowerFor(byOwner map[vmOwner]*VMPower, owner vmOwner) *VMPower {
	if byOwner == nil {
		return nil
	}
	if p := byOwner[owner]; p != nil {
		return p
	}
	return &VMPower{States: map[string]int{}}
}

// warnThrottle lets one warning through per interval; the UI polls every
// 15 seconds, so a VM read that keeps failing would otherwise fill the log.
type warnThrottle struct {
	mu       sync.Mutex
	interval time.Duration
	last     time.Time
}

func (w *warnThrottle) allow(now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.last.IsZero() && now.Sub(w.last) < w.interval {
		return false
	}
	w.last = now
	return true
}

// vmReadFailed logs a failed VM read: a warning at most once a minute, debug
// otherwise.
func (s *Server) vmReadFailed(msg string, args ...any) {
	if s.vmWarn.allow(time.Now()) {
		s.logger.Warn(msg, args...)
		return
	}
	s.logger.Debug(msg, args...)
}
