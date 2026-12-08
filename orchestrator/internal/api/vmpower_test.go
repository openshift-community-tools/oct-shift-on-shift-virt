package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

var testVMGVR = schema.GroupVersionResource{Group: "kubevirt.io", Version: "v1", Resource: "virtualmachines"}

// testVM is a KubeVirt VM in namespace ns; cluster "" leaves the cluster
// label off, state "" leaves the status off (a VM KubeVirt has not seen yet).
func testVM(ns, name, cluster, state string) *unstructured.Unstructured {
	meta := map[string]interface{}{"name": name, "namespace": ns}
	if cluster != "" {
		meta["labels"] = map[string]interface{}{k8s.ClusterLabel: cluster}
	}
	obj := map[string]interface{}{"apiVersion": "kubevirt.io/v1", "kind": "VirtualMachine", "metadata": meta}
	if state != "" {
		obj["status"] = map[string]interface{}{"printableStatus": state}
	}
	return &unstructured.Unstructured{Object: obj}
}

func testCluster(name, ns, phase string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "octools.io/v1alpha1", "kind": "NestedCluster",
		"metadata": map[string]interface{}{"name": name, "namespace": clusterNamespace},
		"spec":     map[string]interface{}{"clusterName": name, "namespace": ns},
		"status":   map[string]interface{}{"phase": phase},
	}}
}

func vmPowerServer(objs ...runtime.Object) (*Server, *dynamicfake.FakeDynamicClient) {
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList", testVMGVR: "VirtualMachineList"}, objs...)
	return NewServer(&k8s.Client{DynamicClient: dyn}, logging.New()), dyn
}

func getJSON(t *testing.T, srv *Server, path string) map[string]interface{} {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s: got %d %s", path, rec.Code, rec.Body.String())
	}
	var out map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func vmListCalls(dyn *dynamicfake.FakeDynamicClient) int {
	n := 0
	for _, a := range dyn.Actions() {
		if a.GetVerb() == "list" && a.GetResource() == testVMGVR {
			n++
		}
	}
	return n
}

// A cluster's VMs are those in its namespace with its cluster label: a VM of
// another cluster in the same namespace, or with the same label in another
// namespace, is not counted, nor is an unlabelled VM.
func TestSummarizeVMsCountsByState(t *testing.T) {
	vms := []unstructured.Unstructured{
		*testVM("a-ns", "a-master-0", "a", "Running"),
		*testVM("a-ns", "a-master-1", "a", "Migrating"),
		*testVM("a-ns", "a-master-2", "a", "Stopped"),
		*testVM("a-ns", "a-worker-0", "a", "Starting"),
		*testVM("a-ns", "a-worker-1", "a", "ErrorUnschedulable"),
		*testVM("a-ns", "a-bastion", "a", ""),
		*testVM("a-ns", "b-master-0", "b", "Running"),
		*testVM("other-ns", "a-master-0", "a", "Running"),
		*testVM("a-ns", "unlabelled", "", "Running"),
	}
	got := vmPowerFor(summarizeVMs(vms), vmOwner{namespace: "a-ns", cluster: "a"})
	want := &VMPower{Total: 6, Running: 2, States: map[string]int{
		"Running": 1, "Migrating": 1, "Stopped": 1, "Starting": 1, "ErrorUnschedulable": 1, "NoStatus": 1,
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}

	if got := vmPowerFor(summarizeVMs(vms), vmOwner{namespace: "a-ns", cluster: "none"}); got == nil || got.Total != 0 || got.States == nil {
		t.Errorf("a cluster without VMs is total 0 (known), got %+v", got)
	}
	if got := vmPowerFor(nil, vmOwner{namespace: "a-ns", cluster: "a"}); got != nil {
		t.Errorf("VMs that could not be read are unknown (nil), got %+v", got)
	}
}

// The cluster list reports each cluster's VM power with a single VM list call,
// whatever the number of clusters.
func TestListClustersReportsVMPower(t *testing.T) {
	objs := []runtime.Object{
		testCluster("off", "off-ns", "Ready"),
		testCluster("on", "on-ns", "Ready"),
		testCluster("empty", "empty-ns", "CreateNamespace"),
	}
	for _, n := range []string{"off-master-0", "off-master-1", "off-master-2", "off-bastion"} {
		objs = append(objs, testVM("off-ns", n, "off", "Stopped"))
	}
	for _, n := range []string{"on-master-0", "on-master-1", "on-master-2", "on-bastion"} {
		objs = append(objs, testVM("on-ns", n, "on", "Running"))
	}
	srv, dyn := vmPowerServer(objs...)

	body := getJSON(t, srv, "/api/v1/clusters")
	items, _ := body["items"].([]interface{})
	if len(items) != 3 {
		t.Fatalf("want 3 clusters, got %v", body)
	}
	want := map[string]map[string]interface{}{
		"off":   {"total": 4.0, "running": 0.0, "states": map[string]interface{}{"Stopped": 4.0}},
		"on":    {"total": 4.0, "running": 4.0, "states": map[string]interface{}{"Running": 4.0}},
		"empty": {"total": 0.0, "running": 0.0, "states": map[string]interface{}{}},
	}
	for _, it := range items {
		m := it.(map[string]interface{})
		name := m["name"].(string)
		if !reflect.DeepEqual(m["vms"], interface{}(want[name])) {
			t.Errorf("%s: vms = %v, want %v", name, m["vms"], want[name])
		}
		if m["clusterNamespace"] != name+"-ns" {
			t.Errorf("%s: clusterNamespace = %v, want %s-ns", name, m["clusterNamespace"], name)
		}
		if m["phase"] != map[string]string{"off": "Ready", "on": "Ready", "empty": "CreateNamespace"}[name] {
			t.Errorf("%s: phase changed to %v", name, m["phase"])
		}
	}
	if n := vmListCalls(dyn); n != 1 {
		t.Errorf("want one VM list call for all clusters, got %d", n)
	}
}

// GET /clusters/{name} adds "vms" at the top level, counting only that
// cluster's VMs, and keeps the object (phase included) as it is.
func TestGetClusterReportsVMPower(t *testing.T) {
	srv, dyn := vmPowerServer(
		testCluster("c1", "c1-ns", "Ready"),
		testVM("c1-ns", "c1-master-0", "c1", "Running"),
		testVM("c1-ns", "c1-master-1", "c1", "Running"),
		testVM("c1-ns", "c1-master-2", "c1", "Stopped"),
		testVM("c1-ns", "c1-bastion", "c1", "Stopped"),
		testVM("c1-ns", "c2-master-0", "c2", "Running"),
		testVM("elsewhere", "c1-master-0", "c1", "Running"),
	)
	body := getJSON(t, srv, "/api/v1/clusters/c1")
	want := map[string]interface{}{"total": 4.0, "running": 2.0, "states": map[string]interface{}{"Running": 2.0, "Stopped": 2.0}}
	if !reflect.DeepEqual(body["vms"], interface{}(want)) {
		t.Errorf("vms = %v, want %v", body["vms"], want)
	}
	if p, _, _ := unstructured.NestedString(body, "status", "phase"); p != "Ready" {
		t.Errorf("phase = %q, want Ready (the phase is not changed)", p)
	}
	if n := vmListCalls(dyn); n != 1 {
		t.Errorf("want one VM list call, got %d", n)
	}
}

// When the VMs cannot be read, both responses still succeed, without "vms"
// (unknown), so the Manage tab keeps working.
func TestVMPowerUnknownWhenListFails(t *testing.T) {
	srv, dyn := vmPowerServer(
		testCluster("c1", "c1-ns", "Ready"),
		testVM("c1-ns", "c1-master-0", "c1", "Stopped"),
	)
	dyn.PrependReactor("list", "virtualmachines", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("virtualmachines is forbidden")
	})

	list := getJSON(t, srv, "/api/v1/clusters")
	items, _ := list["items"].([]interface{})
	if len(items) != 1 {
		t.Fatalf("want the cluster listed, got %v", list)
	}
	if _, ok := items[0].(map[string]interface{})["vms"]; ok {
		t.Errorf("list: vms must be absent when unknown, got %v", items[0])
	}
	one := getJSON(t, srv, "/api/v1/clusters/c1")
	if _, ok := one["vms"]; ok {
		t.Errorf("get: vms must be absent when unknown, got %v", one["vms"])
	}
	if one["spec"] == nil {
		t.Errorf("get: the cluster object must still be returned, got %v", one)
	}
}

// The cluster label carries spec.clusterName, which differs from the
// NestedCluster's name on clusters created that way: the VMs are matched by
// spec.clusterName and spec.namespace, in the list and the detail.
func TestVMPowerMatchesSpecClusterName(t *testing.T) {
	nc := testCluster("display", "internal-ns", "Ready")
	_ = unstructured.SetNestedField(nc.Object, "internal", "spec", "clusterName")
	srv, _ := vmPowerServer(nc,
		testVM("internal-ns", "internal-master-0", "internal", "Stopped"),
		testVM("internal-ns", "internal-bastion", "internal", "Stopped"),
		testVM("internal-ns", "display-master-0", "display", "Running"),
	)
	want := map[string]interface{}{"total": 2.0, "running": 0.0, "states": map[string]interface{}{"Stopped": 2.0}}

	items, _ := getJSON(t, srv, "/api/v1/clusters")["items"].([]interface{})
	if len(items) != 1 {
		t.Fatalf("want one cluster, got %v", items)
	}
	if got := items[0].(map[string]interface{})["vms"]; !reflect.DeepEqual(got, interface{}(want)) {
		t.Errorf("list: vms = %v, want %v", got, want)
	}
	if got := getJSON(t, srv, "/api/v1/clusters/display")["vms"]; !reflect.DeepEqual(got, interface{}(want)) {
		t.Errorf("get: vms = %v, want %v", got, want)
	}
}

// Only Ready clusters show the power state: with none in the list, the VM
// list is not made (the Masters tab polls the cluster list).
func TestListClustersSkipsVMsWithoutReadyCluster(t *testing.T) {
	srv, dyn := vmPowerServer(
		testCluster("gold", "gold-ns", "Master"),
		testCluster("new", "new-ns", "CreateVMs"),
		testVM("gold-ns", "gold-master-0", "gold", "Stopped"),
	)
	items, _ := getJSON(t, srv, "/api/v1/clusters")["items"].([]interface{})
	if len(items) != 2 {
		t.Fatalf("want two clusters, got %v", items)
	}
	for _, it := range items {
		if v, ok := it.(map[string]interface{})["vms"]; ok {
			t.Errorf("vms must be absent without a Ready cluster, got %v", v)
		}
	}
	if n := vmListCalls(dyn); n != 0 {
		t.Errorf("want no VM list call, got %d", n)
	}
}

// A VM read that keeps failing warns at most once a minute.
func TestWarnThrottle(t *testing.T) {
	w := warnThrottle{interval: time.Minute}
	t0 := time.Unix(1000, 0)
	for _, c := range []struct {
		at   time.Duration
		want bool
	}{{0, true}, {15 * time.Second, false}, {59 * time.Second, false}, {61 * time.Second, true}, {90 * time.Second, false}} {
		if got := w.allow(t0.Add(c.at)); got != c.want {
			t.Errorf("allow at +%s = %v, want %v", c.at, got, c.want)
		}
	}
}
