package orchestrator

import (
	"context"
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

// runCreateSecrets runs CreateSecrets for c1 without a pull secret in the spec
// and returns the stored pull secret (nil when none was created) and the error.
func runCreateSecrets(t *testing.T, distribution string, objs ...runtime.Object) ([]byte, error) {
	t.Helper()
	const crNs = "oct-shift-on-shift-virt"
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": crd.Group + "/" + crd.Version, "kind": crd.Kind,
		"metadata": map[string]interface{}{"name": "c1", "namespace": crNs},
		"spec":     map[string]interface{}{"clusterName": "c1", "namespace": "c1-ns", "sshKey": "ssh-ed25519 AAAA test"},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"}, obj)
	cs := fake.NewSimpleClientset(objs...)
	s := NewStepExecutor(&k8s.Client{Clientset: cs, DynamicClient: dyn}, logging.New())
	nc := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: crNs},
		Spec: crd.NestedClusterSpec{ClusterName: "c1", Namespace: "c1-ns", SSHKey: "ssh-ed25519 AAAA test", Distribution: distribution}}
	err := s.createSecrets(context.Background(), nc)
	sec, gerr := cs.CoreV1().Secrets("c1-ns").Get(context.Background(), "c1-pull-secret", metav1.GetOptions{})
	if gerr != nil {
		return nil, err
	}
	return sec.Data[".dockerconfigjson"], err
}

func TestCreateSecretsOKDPlaceholder(t *testing.T) {
	got, err := runCreateSecrets(t, "OKD")
	if err != nil {
		t.Fatalf("OKD without any pull secret must not fail: %v", err)
	}
	if string(got) != crd.OKDPlaceholderPullSecret {
		t.Fatalf("pull secret = %q, want OKD's placeholder", got)
	}
}

func TestCreateSecretsOKDUsesLabPullSecret(t *testing.T) {
	lab := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: crd.LabDefaultsSecret, Namespace: "oct-shift-on-shift-virt"},
		Data: map[string][]byte{crd.LabDefaultsPullSecret: []byte(`{"auths":{"quay.io":{"auth":"eDp5"}}}`)}}
	got, err := runCreateSecrets(t, "OKD", lab)
	if err != nil || string(got) != `{"auths":{"quay.io":{"auth":"eDp5"}}}` {
		t.Fatalf("a real pull secret in the lab defaults wins over the placeholder: %q, %v", got, err)
	}
}

func TestCreateSecretsOpenShiftStillNeedsPullSecret(t *testing.T) {
	if _, err := runCreateSecrets(t, ""); err == nil {
		t.Fatal("OpenShift without any pull secret must still fail (no placeholder)")
	}
}
