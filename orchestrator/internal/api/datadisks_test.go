package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"

	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func postDataDisks(t *testing.T, nc *unstructured.Unstructured, body string) (*httptest.ResponseRecorder, *unstructured.Unstructured) {
	t.Helper()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"}, nc)
	kube := kubefake.NewSimpleClientset(&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "host-lvms"}})
	srv := NewServer(&k8s.Client{DynamicClient: dyn, Clientset: kube}, logging.New())
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/clusters/c1/data-disks", strings.NewReader(body)))
	after, err := dyn.Resource(nestedClusterGVR).Namespace(clusterNamespace).Get(context.Background(), "c1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return rec, after
}

func compactDay2Spec() map[string]interface{} {
	return map[string]interface{}{"storageClassName": "rbd", "masters": map[string]interface{}{"count": int64(3)}}
}

// A Ready cluster gets a new spec.dataDisks entry, roles written out, the
// restart mode and phase AddDataDisks.
func TestAddDataDisksAppendsAndStarts(t *testing.T) {
	spec := compactDay2Spec()
	spec["dataDisks"] = []interface{}{map[string]interface{}{"count": int64(1), "sizeGi": int64(50), "roles": []interface{}{"master"}}}
	rec, after := postDataDisks(t, day2Cluster("Ready", spec), `{"count": 2, "sizeGi": 100, "storageClassName": "host-lvms", "restartMode": "simultaneous"}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("got %d: %s", rec.Code, rec.Body.String())
	}
	dd, _, _ := unstructured.NestedSlice(after.Object, "spec", "dataDisks")
	if len(dd) != 2 {
		t.Fatalf("dataDisks: %v", dd)
	}
	added := dd[1].(map[string]interface{})
	roles, _, _ := unstructured.NestedStringSlice(added, "roles")
	if added["storageClassName"] != "host-lvms" || len(roles) != 1 || roles[0] != "master" {
		t.Fatalf("added entry: %v", added)
	}
	if p, _, _ := unstructured.NestedString(after.Object, "status", "phase"); p != "AddDataDisks" {
		t.Errorf("phase = %q", p)
	}
	if after.GetAnnotations()[crd.AnnotationRestartMode] != "simultaneous" {
		t.Errorf("annotations: %v", after.GetAnnotations())
	}
}

func TestAddDataDisksRefusals(t *testing.T) {
	cases := []struct {
		name, phase, body string
		code              int
	}{
		{"not ready", "WaitInstall", `{"count": 1, "sizeGi": 100}`, http.StatusConflict},
		{"no workers", "Ready", `{"count": 1, "sizeGi": 100, "roles": ["worker"]}`, http.StatusBadRequest},
		{"too small", "Ready", `{"count": 1, "sizeGi": 1}`, http.StatusBadRequest},
		{"unknown class", "Ready", `{"count": 1, "sizeGi": 100, "storageClassName": "nope"}`, http.StatusBadRequest},
		{"bad mode", "Ready", `{"count": 1, "sizeGi": 100, "restartMode": "fast"}`, http.StatusBadRequest},
		{"unknown field", "Ready", `{"count": 1, "sizeGi": 100, "bus": "scsi"}`, http.StatusBadRequest},
	}
	for _, c := range cases {
		rec, after := postDataDisks(t, day2Cluster(c.phase, compactDay2Spec()), c.body)
		if rec.Code != c.code {
			t.Errorf("%s: got %d (%s), want %d", c.name, rec.Code, rec.Body.String(), c.code)
		}
		if dd, _, _ := unstructured.NestedSlice(after.Object, "spec", "dataDisks"); len(dd) != 0 {
			t.Errorf("%s: spec changed: %v", c.name, dd)
		}
	}
}

// After a failed addition, a retry re-runs the attach without a new entry.
func TestAddDataDisksRetry(t *testing.T) {
	spec := compactDay2Spec()
	spec["dataDisks"] = []interface{}{map[string]interface{}{"count": int64(1), "sizeGi": int64(50), "roles": []interface{}{"master"}}}
	failed := map[string]interface{}{"type": "DataDisksReady", "status": "False", "reason": "AttachFailed", "message": "x", "lastTransitionTime": "2026-12-30T00:00:00Z"}
	rec, after := postDataDisks(t, day2Cluster("Ready", spec, failed), `{"retry": true}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("got %d: %s", rec.Code, rec.Body.String())
	}
	if dd, _, _ := unstructured.NestedSlice(after.Object, "spec", "dataDisks"); len(dd) != 1 {
		t.Fatalf("a retry adds no entry: %v", dd)
	}
	if p, _, _ := unstructured.NestedString(after.Object, "status", "phase"); p != "AddDataDisks" {
		t.Errorf("phase = %q", p)
	}
	// Refused: disks already attached, or a retry that also asks for disks.
	ok := ready("DataDisksReady")
	if rec, _ := postDataDisks(t, day2Cluster("Ready", spec, ok), `{"retry": true}`); rec.Code != http.StatusBadRequest {
		t.Errorf("retry with every disk attached: %d", rec.Code)
	}
	if rec, _ := postDataDisks(t, day2Cluster("Ready", spec, failed), `{"retry": true, "count": 1, "sizeGi": 10}`); rec.Code != http.StatusBadRequest {
		t.Errorf("retry with disks: %d", rec.Code)
	}
}
