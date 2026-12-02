package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

const quickTestKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGdWqeGJ8m8v3eWJbXrDqgXSz9wjxL3Kd0a9vmyxUAbC own@example"

// The quick-cluster endpoint takes the name, the SSH key override and the
// desktop choice, and nothing else.
func TestQuickClusterOverrides(t *testing.T) {
	pool := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "octools.io/v1alpha1", "kind": "IPPool",
		"metadata": map[string]interface{}{"name": "lab", "namespace": clusterNamespace},
		"spec": map[string]interface{}{"nadName": "default/vlan-a", "prefixLength": int64(24),
			"gateway": "192.0.2.1", "addresses": []interface{}{"192.0.2.10-192.0.2.20"}},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		nestedClusterGVR: "NestedClusterList", ipPoolGVR: "IPPoolList"}, pool)
	settings, _ := json.Marshal(crd.LabSettings{BaseDomain: "example.test", OCPVersion: "4.22", IPPool: "lab", BastionGraphical: true})
	kube := kubefake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: crd.LabDefaultsSecret, Namespace: clusterNamespace},
		Data: map[string][]byte{
			crd.LabDefaultsPullSecret:  []byte(`{"auths":{"example.invalid":{"auth":"eA=="}}}`),
			crd.LabDefaultsSettingsKey: settings,
		},
	})
	srv := NewServer(&k8s.Client{DynamicClient: dyn, Clientset: kube}, logging.New())

	// An existing namespace that this cluster did not create is refused (409).
	if _, err := kube.CoreV1().Namespaces().Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "quick-z-ns"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	rec0 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec0, httptest.NewRequest(http.MethodPost, "/api/v1/quick-clusters", strings.NewReader(`{"clusterName":"quick-z"}`)))
	if rec0.Code != http.StatusConflict || !strings.Contains(rec0.Body.String(), "already exists") {
		t.Fatalf("existing unowned namespace must be refused with 409, got %d %s", rec0.Code, rec0.Body.String())
	}

	body := `{"clusterName":"quick-a","graphical":false,"sshPublicKey":"` + quickTestKey + `","pullSecret":"smuggled","baseDomain":"evil.test"}`
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/quick-clusters", strings.NewReader(body)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("quick create returned %d: %s", rec.Code, rec.Body.String())
	}
	obj, err := dyn.Resource(nestedClusterGVR).Namespace(clusterNamespace).Get(context.Background(), "quick-a", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	spec := obj.Object["spec"].(map[string]interface{})
	bastion, _ := spec["bastion"].(map[string]interface{})
	if g, _ := bastion["graphical"].(bool); g {
		t.Error("graphical=false in the request must override the lab default (true)")
	}
	if spec["sshKey"] != quickTestKey {
		t.Errorf("sshPublicKey override not applied: %v", spec["sshKey"])
	}
	if spec["baseDomain"] != "example.test" || spec["pullSecret"] != nil {
		t.Errorf("smuggled fields must be ignored: baseDomain=%v pullSecret=%v", spec["baseDomain"], spec["pullSecret"])
	}

	// No overrides: the lab default desktop setting applies.
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/quick-clusters", strings.NewReader(`{"clusterName":"quick-b"}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("second quick create returned %d: %s", rec.Code, rec.Body.String())
	}
	obj, _ = dyn.Resource(nestedClusterGVR).Namespace(clusterNamespace).Get(context.Background(), "quick-b", metav1.GetOptions{})
	b2, _ := obj.Object["spec"].(map[string]interface{})["bastion"].(map[string]interface{})
	if g, _ := b2["graphical"].(bool); !g {
		t.Error("without an override the lab default desktop setting (true) must apply")
	}

	// A bad key is refused, nothing is created.
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/quick-clusters", strings.NewReader(`{"clusterName":"quick-c","sshPublicKey":"nope"}`)))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "SSH public key") {
		t.Fatalf("bad key must be refused with a reason, got %d %s", rec.Code, rec.Body.String())
	}
}

// The create API checked for an existing namespace but not for a network
// (ClusterUserDefinedNetwork, cluster-wide, named after the cluster) of the
// same name that isn't the cluster's; the install then failed at
// CreateNetwork. It is refused up front (409, same message) and the quick
// cluster preview lists it.
func TestCreateRefusesForeignCUDN(t *testing.T) {
	ctx := context.Background()
	cudn := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "k8s.ovn.org/v1", "kind": "ClusterUserDefinedNetwork",
		"metadata": map[string]interface{}{"name": "taken"},
	}}
	pool := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "octools.io/v1alpha1", "kind": "IPPool",
		"metadata": map[string]interface{}{"name": "lab", "namespace": clusterNamespace},
		"spec": map[string]interface{}{"nadName": "default/vlan-a", "prefixLength": int64(24),
			"gateway": "192.0.2.1", "addresses": []interface{}{"192.0.2.10-192.0.2.20"}},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		nestedClusterGVR: "NestedClusterList", ipPoolGVR: "IPPoolList"}, pool, cudn)
	settings, _ := json.Marshal(crd.LabSettings{BaseDomain: "example.test", OCPVersion: "4.22", IPPool: "lab"})
	kube := kubefake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: crd.LabDefaultsSecret, Namespace: clusterNamespace},
		Data: map[string][]byte{
			crd.LabDefaultsPullSecret:  []byte(`{"auths":{"example.invalid":{"auth":"eA=="}}}`),
			crd.LabDefaultsSettingsKey: settings,
		},
	})
	srv := NewServer(&k8s.Client{DynamicClient: dyn, Clientset: kube}, logging.New())
	const msg = "a network (ClusterUserDefinedNetwork) named taken already exists and isn't managed by Shift-on-Shift; choose another cluster name"

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/quick-clusters/preview?name=taken", nil))
	var plan quickPlan
	if err := json.Unmarshal(rec.Body.Bytes(), &plan); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("preview: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(strings.Join(plan.Problems, "\n"), msg) {
		t.Errorf("preview must list the network clash, problems: %v", plan.Problems)
	}

	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/quick-clusters", strings.NewReader(`{"clusterName":"taken"}`)))
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), msg) {
		t.Fatalf("want 409 naming the network, got %d %s", rec.Code, rec.Body.String())
	}
	if _, err := dyn.Resource(nestedClusterGVR).Namespace(clusterNamespace).Get(ctx, "taken", metav1.GetOptions{}); err == nil {
		t.Error("no NestedCluster may be created")
	}

	// Another name is fine, and the preview has no network problem for it.
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/quick-clusters/preview?name=free", nil))
	plan = quickPlan{}
	_ = json.Unmarshal(rec.Body.Bytes(), &plan)
	if strings.Contains(strings.Join(plan.Problems, "\n"), "ClusterUserDefinedNetwork") {
		t.Errorf("unexpected network problem: %v", plan.Problems)
	}
}

// Creating a cluster that already exists says so, instead of blaming that
// cluster's own network (and advising to delete it); the preview does not
// list the network either.
func TestCreateExistingClusterIsNotBlamedOnItsNetwork(t *testing.T) {
	ctx := context.Background()
	live := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": crd.Group + "/" + crd.Version, "kind": crd.Kind,
		"metadata": map[string]interface{}{"name": "live", "namespace": clusterNamespace},
		"spec":     map[string]interface{}{"clusterName": "live", "namespace": "old-ns"},
	}}
	cudn := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "k8s.ovn.org/v1", "kind": "ClusterUserDefinedNetwork",
		"metadata": map[string]interface{}{"name": "live", "labels": map[string]interface{}{k8s.NamespaceOwnerLabel: "live"}},
		"spec": map[string]interface{}{"namespaceSelector": map[string]interface{}{"matchExpressions": []interface{}{
			map[string]interface{}{"key": "kubernetes.io/metadata.name", "operator": "In", "values": []interface{}{"old-ns"}}}}},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		nestedClusterGVR: "NestedClusterList", ipPoolGVR: "IPPoolList"}, live, cudn)
	srv := NewServer(&k8s.Client{DynamicClient: dyn, Clientset: kubefake.NewSimpleClientset()}, logging.New())

	_, code, err := srv.createNestedCluster(ctx, crd.NestedClusterSpec{ClusterName: "live", Namespace: "live-ns"})
	if code != http.StatusConflict || err == nil || err.Error() != `a cluster named "live" already exists` {
		t.Fatalf("got %d %v", code, err)
	}

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/quick-clusters/preview?name=live", nil))
	if strings.Contains(rec.Body.String(), "ClusterUserDefinedNetwork") || !strings.Contains(rec.Body.String(), "a cluster named live already exists") {
		t.Errorf("preview: %s", rec.Body.String())
	}
}

// spec.sshKeyRef is refused (400) with a clear message; and a cluster that is
// still being deleted is reported as such, not as "already exists".
func TestCreateRefusesSSHKeyRefAndReportsDeleting(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	dying := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": crd.Group + "/" + crd.Version, "kind": crd.Kind,
		"metadata": map[string]interface{}{"name": "dying", "namespace": clusterNamespace,
			"deletionTimestamp": now.UTC().Format("2006-01-02T15:04:05Z"), "finalizers": []interface{}{"sos.octools.io/cleanup"}},
		"spec": map[string]interface{}{"clusterName": "dying", "namespace": "dying-ns"},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		nestedClusterGVR: "NestedClusterList", ipPoolGVR: "IPPoolList"}, dying)
	srv := NewServer(&k8s.Client{DynamicClient: dyn, Clientset: kubefake.NewSimpleClientset()}, logging.New())

	_, code, err := srv.createNestedCluster(ctx, crd.NestedClusterSpec{ClusterName: "new", Namespace: "new-ns", SSHKeyRef: crd.SecretRef{Name: "k"}})
	if code != http.StatusBadRequest || err == nil || !strings.Contains(err.Error(), "spec.sshKeyRef is not supported") {
		t.Errorf("sshKeyRef: got %d %v", code, err)
	}
	_, code, err = srv.createNestedCluster(ctx, crd.NestedClusterSpec{ClusterName: "dying", Namespace: "dying-ns"})
	if code != http.StatusConflict || err == nil || err.Error() != `a cluster named "dying" is still being deleted; wait until it is gone` {
		t.Errorf("deleting: got %d %v", code, err)
	}
}
