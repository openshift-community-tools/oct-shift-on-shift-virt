package api

import (
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
	"github.com/openshift-community-tools/oct-storefront/backend-security-kit/auth"
	"github.com/openshift-community-tools/oct-storefront/backend-security-kit/kubeclient"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	adminToken  = "admin-token"
	nobodyToken = "nobody-token"
	viewerToken = "viewer-token" // may do anything but read secrets
	saToken     = "orchestrator-sa-token"
)

// fakeAPIServer is a tiny API server with real RBAC semantics for the one
// thing that matters here: adminToken and the orchestrator's ServiceAccount
// may get secrets in "creds-ns", nobody else. Access reviews allow adminToken
// everything and viewerToken everything but secrets. It counts reads made with
// the orchestrator's own token, which must never be used for a credential.
func fakeAPIServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var saReads atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
			var review struct {
				Spec struct {
					ResourceAttributes struct{ Resource string } `json:"resourceAttributes"`
				} `json:"spec"`
			}
			_ = json.NewDecoder(r.Body).Decode(&review)
			allowed := tok == adminToken || (tok == viewerToken && review.Spec.ResourceAttributes.Resource != "secrets")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": map[string]any{"allowed": allowed}})
		case strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/creds-ns/secrets/"):
			if tok == saToken {
				saReads.Add(1)
			}
			if tok != adminToken && tok != saToken {
				w.WriteHeader(http.StatusForbidden)
				_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure",
					"reason": "Forbidden", "code": 403, "message": "secrets is forbidden"})
				return
			}
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/creds-ns/secrets/")
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Secret", "apiVersion": "v1",
				"metadata": map[string]any{"name": name, "namespace": "creds-ns"},
				"data":     map[string]any{"kubeconfig": "a3ViZWNvbmZpZw==", "password": "c2VjcmV0"}}) // "kubeconfig", "secret"
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &saReads
}

// credentialsHandler is the orchestrator's real handler chain (kit middleware
// plus API) in the given auth mode, against the fake API server.
func credentialsHandler(t *testing.T, mode auth.Mode) (http.Handler, *atomic.Int32) {
	t.Helper()
	srv, saReads := fakeAPIServer(t)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	nc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "octools.io/v1alpha1", "kind": "NestedCluster",
		"metadata": map[string]interface{}{"name": "c1", "namespace": clusterNamespace},
		"spec":     map[string]interface{}{"clusterName": "c1", "namespace": "creds-ns"},
		"status":   map[string]interface{}{"kubeconfigSecretRef": "c1-kubeconfig", "kubeadminSecretRef": "c1-kubeadmin"},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList", testVMGVR: "VirtualMachineList"}, nc)
	// The orchestrator's own clients use its ServiceAccount token, as in the pod.
	cfg := &rest.Config{Host: srv.URL, BearerToken: saToken, TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	client := &k8s.Client{DynamicClient: dyn, Clientset: cs, RestConfig: cfg}
	api := NewServer(client, logging.New())

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte(saToken), 0o600); err != nil {
		t.Fatal(err)
	}
	kc, err := kubeclient.New(srv.URL, ca, tokFile)
	if err != nil {
		t.Fatal(err)
	}
	table, err := api.AuthRoutes()
	if err != nil {
		t.Fatal(err)
	}
	authz, err := auth.New(auth.Options{Extension: "oct-shift-on-shift-virt", Mode: mode, Client: kc}, table)
	if err != nil {
		t.Fatal(err)
	}
	return authz.Handler(), saReads
}

func call(h http.Handler, path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// A user who may not read the nested cluster's Secrets gets no credentials in
// any auth mode: in audit and off the request reaches the handler, which reads
// the Secret as the caller, so the API server refuses it. Before, the handler
// read it with the orchestrator's ServiceAccount and returned it.
func TestCredentialsRefusedWithoutSecretAccessInEveryMode(t *testing.T) {
	for _, mode := range []auth.Mode{auth.Audit, auth.Enforce, auth.Off} {
		h, saReads := credentialsHandler(t, mode)
		for _, path := range []string{"/api/v1/clusters/c1/kubeconfig", "/api/v1/clusters/c1/kubeadmin"} {
			for _, tok := range []string{nobodyToken, viewerToken, ""} {
				rec := call(h, path, tok)
				if rec.Code != http.StatusForbidden && rec.Code != http.StatusUnauthorized {
					t.Errorf("mode %s, %s, token %q: got %d %s, want 403/401", mode, path, tok, rec.Code, rec.Body.String())
				}
				if b := rec.Body.String(); strings.Contains(b, `"kubeconfig":"kubeconfig"`) || strings.Contains(b, `"password":"secret"`) {
					t.Errorf("mode %s, %s: credential leaked: %s", mode, path, b)
				}
			}
		}
		if n := saReads.Load(); n != 0 {
			t.Errorf("mode %s: the orchestrator's ServiceAccount read a credential Secret %d time(s)", mode, n)
		}
	}
}

// The refusal says why, in "message" (what the console shows for a 403). The
// credential routes are Sensitive: in audit mode a user who may see (or
// create) the cluster but not read its Secrets is refused by the kit itself,
// before the handler (whose own refusal starts "you are not allowed").
func TestCredentialRefusalExplainsWhy(t *testing.T) {
	h, _ := credentialsHandler(t, auth.Audit)
	for _, path := range []string{"/api/v1/clusters/c1/kubeadmin", "/api/v1/clusters/c1/kubeconfig"} {
		rec := call(h, path, viewerToken)
		var body map[string]string
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		if m := body["message"]; rec.Code != http.StatusForbidden || !strings.Contains(m, "get secrets") || !strings.Contains(m, "namespace creds-ns") {
			t.Fatalf("%s: got %d %v", path, rec.Code, body)
		}
		if strings.HasPrefix(body["message"], "you are not allowed") {
			t.Errorf("%s: refused by the handler, not by the kit: %v", path, body)
		}
	}
	// Another read the viewer may make is served in audit mode as before.
	if rec := call(h, "/api/v1/clusters/c1", viewerToken); rec.Code != http.StatusOK {
		t.Errorf("cluster details: got %d %s", rec.Code, rec.Body.String())
	}
}

// Someone who can read the Secrets (an admin) gets the credentials as before,
// in every mode.
func TestCredentialsServedToSecretReaders(t *testing.T) {
	for _, mode := range []auth.Mode{auth.Audit, auth.Enforce, auth.Off} {
		h, saReads := credentialsHandler(t, mode)
		rec := call(h, "/api/v1/clusters/c1/kubeconfig", adminToken)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"kubeconfig":"kubeconfig"`) {
			t.Errorf("mode %s kubeconfig: got %d %s", mode, rec.Code, rec.Body.String())
		}
		rec = call(h, "/api/v1/clusters/c1/kubeadmin", adminToken)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"password":"secret"`) {
			t.Errorf("mode %s kubeadmin: got %d %s", mode, rec.Code, rec.Body.String())
		}
		if n := saReads.Load(); n != 0 {
			t.Errorf("mode %s: the orchestrator's ServiceAccount read a credential Secret %d time(s)", mode, n)
		}
	}
}
