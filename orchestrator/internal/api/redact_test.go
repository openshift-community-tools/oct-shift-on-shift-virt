package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// GET /clusters/{name} never returns the write-only secrets, even before the
// orchestrator has moved them into Secrets and cleared them from the object.
func TestGetClusterRedactsSecrets(t *testing.T) {
	nc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "octools.io/v1alpha1", "kind": "NestedCluster",
		"metadata": map[string]interface{}{"name": "c1", "namespace": clusterNamespace},
		"spec": map[string]interface{}{
			"clusterName": "c1", "pullSecret": "PULL", "sshPrivateKey": "PRIVATE", "sshKey": "ssh-ed25519 AAAA",
			"bastion": map[string]interface{}{"graphical": true, "username": "desk", "password": "PASSWORD"},
		},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList", testVMGVR: "VirtualMachineList"}, nc)
	srv := NewServer(&k8s.Client{DynamicClient: dyn}, logging.New())
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/clusters/c1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d %s", rec.Code, rec.Body.String())
	}
	for _, secret := range []string{"PULL", "PRIVATE", "PASSWORD"} {
		if strings.Contains(rec.Body.String(), secret) {
			t.Errorf("response contains %s: %s", secret, rec.Body.String())
		}
	}
	var got map[string]interface{}
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if u, _, _ := unstructured.NestedString(got, "spec", "bastion", "username"); u != "desk" {
		t.Errorf("non-secret fields must stay: bastion.username = %q", u)
	}
	if k, _, _ := unstructured.NestedString(got, "spec", "sshKey"); k == "" {
		t.Error("non-secret fields must stay: sshKey missing")
	}
	// The stored object is unchanged (redaction is a copy).
	if p, _, _ := unstructured.NestedString(nc.Object, "spec", "sshPrivateKey"); p != "PRIVATE" {
		t.Error("redaction modified the stored object")
	}
}

// A NestedCluster created with `oc apply` keeps its whole applied spec,
// secrets included, in the last-applied annotation. In audit mode GET
// /clusters/{name} is served to any logged-in user, so the E2E found all
// three secrets readable by a user with no roles. The annotation and
// managedFields are dropped from every cluster object the API returns.
func TestGetClusterRedactsLastApplied(t *testing.T) {
	applied := `{"apiVersion":"octools.io/v1alpha1","kind":"NestedCluster","spec":{"pullSecret":"PULL","sshPrivateKey":"PRIVATE","bastion":{"password":"PASSWORD"}}}`
	nc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "octools.io/v1alpha1", "kind": "NestedCluster",
		"metadata": map[string]interface{}{"name": "c1", "namespace": clusterNamespace,
			"annotations": map[string]interface{}{
				"kubectl.kubernetes.io/last-applied-configuration": applied,
				"sos.octools.io/bastion":                           "ssh core@bastion",
			},
			"managedFields": []interface{}{map[string]interface{}{"manager": "kubectl-client-side-apply", "operation": "Update"}},
		},
		"spec": map[string]interface{}{"clusterName": "c1", "pullSecret": "PULL", "sshPrivateKey": "PRIVATE",
			"bastion": map[string]interface{}{"password": "PASSWORD"}},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList", testVMGVR: "VirtualMachineList"}, nc)
	srv := NewServer(&k8s.Client{DynamicClient: dyn}, logging.New())
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/clusters/c1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, leak := range []string{"PULL", "PRIVATE", "PASSWORD", "last-applied-configuration", "managedFields"} {
		if strings.Contains(body, leak) {
			t.Errorf("response contains %s: %s", leak, body)
		}
	}
	if !strings.Contains(body, "sos.octools.io/bastion") {
		t.Errorf("other annotations must stay: %s", body)
	}
}
