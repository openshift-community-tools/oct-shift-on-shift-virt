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

const appliedSecrets = `{"spec":{"pullSecret":"PULL","sshPrivateKey":"PRIVATE","bastion":{"password":"PASSWORD"}}}`

// scrubFixture is an installed cluster c1 as stored, with the given spec
// secrets and annotations, and the Secrets CreateSecrets and the bastion
// wrote when withSecrets.
func scrubFixture(t *testing.T, phase crd.ClusterPhase, spec map[string]interface{}, annotations map[string]interface{}, withSecrets bool) (*Engine, *dynamicfake.FakeDynamicClient, *fake.Clientset, *crd.NestedCluster) {
	t.Helper()
	spec["clusterName"], spec["namespace"] = "c1", "c1-ns"
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": crd.Group + "/" + crd.Version, "kind": crd.Kind,
		"metadata": map[string]interface{}{"name": "c1", "namespace": "oct-shift-on-shift-virt", "annotations": annotations},
		"spec":     spec,
		"status":   map[string]interface{}{"phase": string(phase)},
	}}
	nc, err := unstructuredToNestedCluster(obj)
	if err != nil {
		t.Fatal(err)
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"}, obj)
	cs := fake.NewSimpleClientset()
	if withSecrets {
		for name, data := range map[string]map[string][]byte{
			"c1-pull-secret":      {".dockerconfigjson": []byte(`{"auths":{}}`)},
			"c1-ssh-key":          {"ssh-publickey": []byte("ssh-ed25519 AAAA"), "ssh-privatekey": []byte("PRIVATE")},
			"c1-bastion-password": {"password": []byte("PASSWORD")},
		} {
			if _, err := cs.CoreV1().Secrets("c1-ns").Create(context.Background(), &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "c1-ns"}, Data: data}, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		cs.ClearActions()
	}
	e := &Engine{client: &k8s.Client{Clientset: cs, DynamicClient: dyn}, logger: logging.New(),
		running: map[string]*reconcileRun{}, deleting: map[string]bool{}}
	return e, dyn, cs, nc
}

func patches(dyn *dynamicfake.FakeDynamicClient) int {
	n := 0
	for _, a := range dyn.Actions() {
		if a.GetVerb() == "patch" {
			n++
		}
	}
	return n
}

func storedC1(t *testing.T, dyn *dynamicfake.FakeDynamicClient) *unstructured.Unstructured {
	t.Helper()
	got, err := dyn.Resource(nestedClusterGVR).Namespace("oct-shift-on-shift-virt").Get(context.Background(), "c1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// (A) created with oc apply before the clear patches removed the annotation:
// the spec is clean but the annotation still holds the secrets. (B) oc apply
// run again on an installed cluster: spec fields and annotation are back.
// Both are cleared in one patch once the Secrets exist; other annotations
// stay.
func TestScrubStoredSecrets(t *testing.T) {
	for _, tc := range []struct {
		desc string
		spec map[string]interface{}
	}{
		{"annotation only (applied before the fix)", map[string]interface{}{}},
		{"spec and annotation (applied again)", map[string]interface{}{"pullSecret": "PULL", "sshPrivateKey": "PRIVATE",
			"bastion": map[string]interface{}{"graphical": true, "password": "PASSWORD"}}},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			e, dyn, _, nc := scrubFixture(t, crd.PhaseReady, tc.spec,
				map[string]interface{}{crd.LastAppliedAnnotation: appliedSecrets, "keep": "me"}, true)
			e.scrubStoredSecrets(context.Background(), nc)
			got := storedC1(t, dyn)
			if _, ok := got.GetAnnotations()[crd.LastAppliedAnnotation]; ok || got.GetAnnotations()["keep"] != "me" {
				t.Errorf("annotations: %v", got.GetAnnotations())
			}
			for _, f := range [][]string{{"spec", "pullSecret"}, {"spec", "sshPrivateKey"}, {"spec", "bastion", "password"}} {
				if v, _, _ := unstructured.NestedString(got.Object, f...); v != "" {
					t.Errorf("%v still %q", f, v)
				}
			}
			if patches(dyn) != 1 {
				t.Errorf("want one patch, got %d", patches(dyn))
			}
		})
	}
}

// Nothing is cleared while a secret found is not in its Secret yet, or before
// CreateSecrets ran; and with nothing to clear no request is made at all.
func TestScrubStoredSecretsKeepsDataAndIsCheap(t *testing.T) {
	ann := map[string]interface{}{crd.LastAppliedAnnotation: appliedSecrets}

	e, dyn, _, nc := scrubFixture(t, crd.PhaseReady, map[string]interface{}{"pullSecret": "PULL"}, ann, false)
	e.scrubStoredSecrets(context.Background(), nc)
	if patches(dyn) != 0 {
		t.Error("cleared although the Secrets do not exist")
	}

	e, dyn, _, nc = scrubFixture(t, crd.PhaseCreateNamespace, map[string]interface{}{"pullSecret": "PULL"}, ann, true)
	e.scrubStoredSecrets(context.Background(), nc)
	if patches(dyn) != 0 {
		t.Error("cleared before CreateSecrets ran (a Secret left by an earlier cluster is not this one's)")
	}

	e, dyn, cs, nc := scrubFixture(t, crd.PhaseReady, map[string]interface{}{"sshKey": "ssh-ed25519 AAAA"},
		map[string]interface{}{crd.LastAppliedAnnotation: `{"spec":{"pullSecretRef":{"name":"team"}}}`}, true)
	dyn.ClearActions()
	e.scrubStoredSecrets(context.Background(), nc)
	if len(dyn.Actions()) != 0 || len(cs.Actions()) != 0 {
		t.Errorf("nothing to clear must cost no request: %v %v", dyn.Actions(), cs.Actions())
	}
	if _, ok := storedC1(t, dyn).GetAnnotations()[crd.LastAppliedAnnotation]; !ok {
		t.Error("an annotation without secrets is left alone")
	}
}

// The scrub runs on every live event: a Failed cluster whose CreateSecrets
// completed is cleaned up too.
func TestClusterEventScrubsStoredSecrets(t *testing.T) {
	e, dyn, _, nc := scrubFixture(t, crd.PhaseFailed, map[string]interface{}{},
		map[string]interface{}{crd.LastAppliedAnnotation: appliedSecrets}, true)
	nc.Status.PhaseHistory = []crd.PhaseTransition{{Phase: crd.PhaseCreateSecrets, Success: true}}
	e.handleClusterEvent(context.Background(), nc)
	if _, ok := storedC1(t, dyn).GetAnnotations()[crd.LastAppliedAnnotation]; ok {
		t.Error("annotation with secrets not removed")
	}
}
