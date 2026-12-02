package orchestrator

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"os"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
)

func TestParseCABundle(t *testing.T) {
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not-really-der")})
	good := base64.StdEncoding.EncodeToString(append(append([]byte{}, cert...), cert...))
	if parseCABundle("  "+good+"\n") != good {
		t.Fatal("two CERTIFICATE blocks must be accepted")
	}
	key := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: []byte("x")})
	for name, in := range map[string]string{
		"private key": base64.StdEncoding.EncodeToString(append(append([]byte{}, cert...), key...)),
		"not base64":  "!!!",
		"empty":       "",
		"trailing":    base64.StdEncoding.EncodeToString(append(append([]byte{}, cert...), []byte("junk")...)),
	} {
		if parseCABundle(in) != "" {
			t.Errorf("%s must be rejected", name)
		}
	}
}

func TestWithCABundle(t *testing.T) {
	kc := "apiVersion: v1\nclusters:\n- cluster:\n    certificate-authority-data: OLD\n    server: https://api.x:6443\n  name: x\n"
	out := withCABundle(kc, "NEW")
	if !strings.Contains(out, "    certificate-authority-data: NEW\n    server:") || strings.Contains(out, "OLD") {
		t.Fatalf("CA not replaced in place:\n%s", out)
	}
}

// The wait-install Job must never print credentials into its pod log.
func TestWaitInstallJobPrintsNoCredentials(t *testing.T) {
	src, err := os.ReadFile("steps.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"cat /tmp/work/config/auth/kubeconfig", "cat /tmp/work/config/auth/kubeadmin-password"} {
		if strings.Contains(string(src), bad) {
			t.Errorf("steps.go still contains %q", bad)
		}
	}
}

// The installer writes the kubeconfig WITHOUT apiVersion/kind (0.4.1 bug: a
// prefix check rejected it and PostInstall stored no credentials).
func TestValidKubeconfigInstallerFormat(t *testing.T) {
	installer := "clusters:\n- cluster:\n    certificate-authority-data: Zm9v\n    server: https://api.x:6443\n  name: x\ncontexts:\n- context:\n    cluster: x\n    user: admin\n  name: admin\ncurrent-context: admin\npreferences: {}\nusers:\n- name: admin\n  user:\n    client-certificate-data: Zm9v\n    client-key-data: Zm9v\n"
	if !validKubeconfig(installer) {
		t.Fatal("installer-format kubeconfig (no apiVersion) must be accepted")
	}
	if !validKubeconfig("apiVersion: v1\nkind: Config\n" + installer) {
		t.Fatal("kubeconfig with apiVersion must be accepted")
	}
	for _, bad := range []string{"", "not: [yaml", "clusters: []\nusers: []\n"} {
		if validKubeconfig(bad) {
			t.Errorf("%q must be rejected", bad)
		}
	}
}

// A PostInstall re-run after the wait-install pod is gone (no CA in its log)
// keeps the CA bundle of the stored kubeconfig, which holds the router CA,
// instead of writing the installer's kubeconfig with its API CAs only.
func TestKubeconfigCAKeepsTheStoredBundle(t *testing.T) {
	ctx := context.Background()
	routerCA := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("api-and-router")}))
	stored := "apiVersion: v1\nkind: Config\nclusters:\n- cluster:\n    certificate-authority-data: " + routerCA +
		"\n    server: https://api.x:6443\n  name: x\ncontexts:\n- context:\n    cluster: x\n    user: admin\n  name: admin\n" +
		"current-context: admin\nusers:\n- name: admin\n  user:\n    token: t\n"
	nc := labAt(crd.PhasePostInstall)
	s := NewStepExecutor(&k8s.Client{Clientset: fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "lab-kubeconfig", Namespace: labNs},
		Data:       map[string][]byte{"kubeconfig": []byte(stored)},
	})}, logging.New())
	if got := s.kubeconfigCA(ctx, nc); got != routerCA {
		t.Errorf("got %q, want the stored kubeconfig's CA bundle", got)
	}
	s = NewStepExecutor(&k8s.Client{Clientset: fake.NewSimpleClientset()}, logging.New())
	if got := s.kubeconfigCA(ctx, nc); got != "" {
		t.Errorf("no wait-install CA and no stored kubeconfig: got %q, want the installer's kept", got)
	}
}
