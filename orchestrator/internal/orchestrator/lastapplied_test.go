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

// appliedCluster is a NestedCluster as `oc apply` stores it: the applied
// spec, secrets included, also sits in the last-applied annotation.
func appliedCluster(spec map[string]interface{}) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": crd.Group + "/" + crd.Version, "kind": crd.Kind,
		"metadata": map[string]interface{}{"name": "c1", "namespace": "oct-shift-on-shift-virt",
			"annotations": map[string]interface{}{
				crd.LastAppliedAnnotation: `{"spec":{"pullSecret":"PULL","sshPrivateKey":"PRIVATE","bastion":{"password":"PASSWORD"}}}`,
				"keep":                    "me",
			}},
		"spec": spec,
	}}
}

func storedAnnotations(t *testing.T, dyn *dynamicfake.FakeDynamicClient) map[string]string {
	t.Helper()
	got, err := dyn.Resource(nestedClusterGVR).Namespace("oct-shift-on-shift-virt").Get(context.Background(), "c1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return got.GetAnnotations()
}

// Clearing spec.pullSecret / spec.sshPrivateKey after copying them into
// Secrets also removes the last-applied annotation, so the stored object no
// longer holds the secrets anywhere.
func TestCreateSecretsClearsLastApplied(t *testing.T) {
	priv, _, err := k8s.GenerateSSHKeyPair("")
	if err != nil {
		t.Fatal(err)
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"},
		appliedCluster(map[string]interface{}{"clusterName": "c1", "namespace": "c1-ns", "pullSecret": "PULL", "sshPrivateKey": string(priv)}))
	s := NewStepExecutor(&k8s.Client{Clientset: fake.NewSimpleClientset(), DynamicClient: dyn}, logging.New())
	nc := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: "oct-shift-on-shift-virt"},
		Spec: crd.NestedClusterSpec{ClusterName: "c1", Namespace: "c1-ns", PullSecret: `{"auths":{}}`, SSHPrivateKey: string(priv)}}
	if err := s.createSecrets(context.Background(), nc); err != nil {
		t.Fatalf("createSecrets: %v", err)
	}
	ann := storedAnnotations(t, dyn)
	if _, ok := ann[crd.LastAppliedAnnotation]; ok || ann["keep"] != "me" {
		t.Errorf("annotations after clearing: %v", ann)
	}
}

// The same for the bastion desktop password, also when the orchestrator
// restarted after storing it (the Secret exists, the CR still has it).
func TestBastionPasswordClearsLastApplied(t *testing.T) {
	for _, restarted := range []bool{false, true} {
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"},
			appliedCluster(map[string]interface{}{"clusterName": "c1", "namespace": "c1-ns",
				"bastion": map[string]interface{}{"graphical": true, "password": "PASSWORD"}}))
		cs := fake.NewSimpleClientset()
		if restarted {
			_, _ = cs.CoreV1().Secrets("c1-ns").Create(context.Background(), &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "c1-bastion-password", Namespace: "c1-ns"},
				Data:       map[string][]byte{"password": []byte("PASSWORD")},
			}, metav1.CreateOptions{})
		}
		s := NewStepExecutor(&k8s.Client{Clientset: cs, DynamicClient: dyn}, logging.New())
		nc := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: "oct-shift-on-shift-virt"},
			Spec: crd.NestedClusterSpec{ClusterName: "c1", Namespace: "c1-ns",
				Bastion: crd.BastionConfig{Graphical: true, Password: "PASSWORD"}}}
		if _, err := s.bastionDesktopCreds(context.Background(), nc); err != nil {
			t.Fatalf("restarted=%v: %v", restarted, err)
		}
		got, _ := dyn.Resource(nestedClusterGVR).Namespace("oct-shift-on-shift-virt").Get(context.Background(), "c1", metav1.GetOptions{})
		if pw, _, _ := unstructured.NestedString(got.Object, "spec", "bastion", "password"); pw != "" {
			t.Errorf("restarted=%v: spec.bastion.password still %q", restarted, pw)
		}
		ann := storedAnnotations(t, dyn)
		if v, ok := ann[crd.LastAppliedAnnotation]; ok || strings.Contains(v, "PASSWORD") || ann["keep"] != "me" {
			t.Errorf("restarted=%v: annotations after clearing: %v", restarted, ann)
		}
	}
}
