package orchestrator

import (
	"context"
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
	"k8s.io/client-go/kubernetes/fake"
)

// createSecretsWith runs CreateSecrets for a cluster with the given SSH keys
// (objs: extra objects, such as the lab defaults Secret) and returns the
// stored SSH key Secret's data and the stored CR spec.
func createSecretsWith(t *testing.T, sshKey, sshPrivateKey string, objs ...runtime.Object) (map[string][]byte, map[string]interface{}, *crd.NestedCluster) {
	return createSecretsSpec(t, crd.NestedClusterSpec{SSHKey: sshKey, SSHPrivateKey: sshPrivateKey}, objs...)
}

func createSecretsSpec(t *testing.T, spec crd.NestedClusterSpec, objs ...runtime.Object) (map[string][]byte, map[string]interface{}, *crd.NestedCluster) {
	t.Helper()
	const crNs = "oct-shift-on-shift-virt"
	spec.ClusterName, spec.Namespace, spec.PullSecret = "c1", "c1-ns", `{"auths":{}}`
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": crd.Group + "/" + crd.Version, "kind": crd.Kind,
		"metadata": map[string]interface{}{"name": "c1", "namespace": crNs},
		"spec": map[string]interface{}{"clusterName": "c1", "namespace": "c1-ns",
			"pullSecret": spec.PullSecret, "sshKey": spec.SSHKey, "sshPrivateKey": spec.SSHPrivateKey},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"}, obj)
	cs := fake.NewSimpleClientset(objs...)
	s := NewStepExecutor(&k8s.Client{Clientset: cs, DynamicClient: dyn}, logging.New())
	nc := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: crNs}, Spec: spec}
	ctx := context.Background()
	if err := s.createSecrets(ctx, nc); err != nil {
		t.Fatalf("createSecrets: %v", err)
	}
	sec, err := cs.CoreV1().Secrets("c1-ns").Get(ctx, "c1-ssh-key", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("SSH key Secret: %v", err)
	}
	stored, err := dyn.Resource(nestedClusterGVR).Namespace(crNs).Get(ctx, "c1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	storedSpec, _, _ := unstructured.NestedMap(stored.Object, "spec")
	return sec.Data, storedSpec, nc
}

// spec.sshPrivateKey is moved into the cluster's Secret and cleared from the
// NestedCluster, like the pull secret.
func TestSSHPrivateKeyClearedFromSpec(t *testing.T) {
	priv, pub, err := k8s.GenerateSSHKeyPair("")
	if err != nil {
		t.Fatal(err)
	}
	data, spec, nc := createSecretsWith(t, string(pub), string(priv))
	if string(data["ssh-privatekey"]) != string(priv) || string(data["ssh-publickey"]) != string(pub) {
		t.Fatalf("Secret data wrong: %v", data)
	}
	if _, ok := spec["sshPrivateKey"]; ok {
		t.Error("spec.sshPrivateKey still stored in the NestedCluster")
	}
	if _, ok := spec["pullSecret"]; ok {
		t.Error("spec.pullSecret still stored in the NestedCluster")
	}
	if nc.Spec.SSHPrivateKey != "" {
		t.Error("in-memory spec still holds the private key")
	}
}

// A private key without a public key used to fail: the private key was
// written into a Secret that only the public key path creates. The Secret is
// now created, with the matching public key so the nodes authorise it.
func TestSSHPrivateKeyWithoutPublicKey(t *testing.T) {
	priv, pub, err := k8s.GenerateSSHKeyPair("")
	if err != nil {
		t.Fatal(err)
	}
	data, spec, nc := createSecretsWith(t, "", string(priv))
	if string(data["ssh-privatekey"]) != string(priv) {
		t.Errorf("private key not stored")
	}
	if string(data["ssh-publickey"]) != string(pub) {
		t.Errorf("public key: got %q, want %q", data["ssh-publickey"], pub)
	}
	if nc.Spec.SSHKey != string(pub) {
		t.Errorf("in-memory key %q, want %q", nc.Spec.SSHKey, pub)
	}
	if _, ok := spec["sshPrivateKey"]; ok {
		t.Error("spec.sshPrivateKey still stored in the NestedCluster")
	}
}

// With an SSH key in the lab defaults, a private key sent alone (inline or by
// sshPrivateKeyRef) was stored next to the lab public key, which it does not
// match, so ConfigureNodes could not log in. Its own public half is stored.
func TestSSHPrivateKeyWithoutPublicKeyIgnoresLabKey(t *testing.T) {
	const crNs = "oct-shift-on-shift-virt"
	priv, pub, err := k8s.GenerateSSHKeyPair("")
	if err != nil {
		t.Fatal(err)
	}
	_, labPub, err := k8s.GenerateSSHKeyPair("lab")
	if err != nil {
		t.Fatal(err)
	}
	lab := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: crd.LabDefaultsSecret, Namespace: crNs},
		Data:       map[string][]byte{crd.LabDefaultsSSHKey: labPub},
	}
	ref := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "my-key", Namespace: crNs},
		Data:       map[string][]byte{"ssh-privatekey": priv},
	}
	for _, tc := range []struct {
		desc string
		spec crd.NestedClusterSpec
	}{
		{"inline", crd.NestedClusterSpec{SSHPrivateKey: string(priv)}},
		{"by reference", crd.NestedClusterSpec{SSHPrivateKeyRef: crd.SecretRef{Name: "my-key"}}},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			data, _, nc := createSecretsSpec(t, tc.spec, lab, ref)
			if string(data["ssh-privatekey"]) != string(priv) {
				t.Errorf("private key not stored")
			}
			if string(data["ssh-publickey"]) != string(pub) {
				t.Errorf("public key: got %q, want the private key's own %q", data["ssh-publickey"], pub)
			}
			if nc.Spec.SSHKey != string(pub) {
				t.Errorf("in-memory key %q, want %q", nc.Spec.SSHKey, pub)
			}
		})
	}

	// Without a private key the lab key is still used (and stays authorised
	// next to the generated automation key).
	data, _, _ := createSecretsWith(t, "", "", lab)
	if got := string(data["ssh-publickey"]); !strings.HasPrefix(got, strings.TrimSpace(string(labPub))) {
		t.Errorf("lab key not authorised without a private key: %q", got)
	}
}

// An existing CR written by hand with spec.sshKeyRef (not re-validated) plus a
// private key used to fail CreateSecrets: the ref skipped creating the SSH key
// Secret the private key is then written into. The ref is ignored now.
func TestSSHPrivateKeyWithLegacySSHKeyRef(t *testing.T) {
	priv, pub, err := k8s.GenerateSSHKeyPair("")
	if err != nil {
		t.Fatal(err)
	}
	data, _, _ := createSecretsSpec(t, crd.NestedClusterSpec{SSHKeyRef: crd.SecretRef{Name: "my-key"}, SSHPrivateKey: string(priv)})
	if string(data["ssh-privatekey"]) != string(priv) || string(data["ssh-publickey"]) != string(pub) {
		t.Errorf("Secret data wrong: %v", data)
	}
}
