package k8s

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func testCUDN(name string, labels map[string]interface{}) *unstructured.Unstructured {
	meta := map[string]interface{}{"name": name}
	if labels != nil {
		meta["labels"] = labels
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "k8s.ovn.org/v1",
		"kind":       "ClusterUserDefinedNetwork",
		"metadata":   meta,
		"spec":       map[string]interface{}{"network": map[string]interface{}{"topology": "Layer3"}},
	}}
}

func cudnClient(objs ...runtime.Object) *Client {
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{cudnGVR: "ClusterUserDefinedNetworkList"}, objs...)
	return &Client{DynamicClient: dyn}
}

// A nested cluster named like an existing network that isn't ours (an
// admin's own CUDN, or another cluster's) must neither adopt nor delete it.
func TestCUDNNotOursIsNeitherAdoptedNorDeleted(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		desc   string
		labels map[string]interface{}
	}{
		{"unlabelled admin network", nil},
		{"other labels only", map[string]interface{}{"team": "net"}},
		{"another cluster's network", map[string]interface{}{NamespaceOwnerLabel: "other"}},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			c := cudnClient(testCUDN("lab", tc.labels))

			err := c.CreateCUDN(ctx, "lab", "lab-ns", "10.100.0.0/16", "10.100.0.10", "10.100.0.11")
			if err == nil || !strings.Contains(err.Error(), "named lab already exists and") || !strings.Contains(err.Error(), "; choose another cluster name") {
				t.Fatalf("create must refuse the existing network, got %v", err)
			}
			if owner, ok := tc.labels[NamespaceOwnerLabel]; ok && !strings.Contains(err.Error(), "belongs to nested cluster "+owner.(string)) {
				t.Errorf("the refusal must name the owning cluster: %v", err)
			}
			if err := c.DeleteCUDN(ctx, "lab"); err == nil || !strings.Contains(err.Error(), "leaving it in place") {
				t.Fatalf("delete must refuse the existing network, got %v", err)
			}

			got, err := c.DynamicClient.Resource(cudnGVR).Get(ctx, "lab", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("the existing network must still exist: %v", err)
			}
			topology, _, _ := unstructured.NestedString(got.Object, "spec", "network", "topology")
			if topology != "Layer3" || NamespaceOwnedBy(got.GetLabels(), "lab") {
				t.Fatalf("the existing network must be untouched: %v", got.Object)
			}
		})
	}
}

// Our own CUDN: created labelled, reused on resume, deleted on teardown.
func TestCUDNOwnLifecycle(t *testing.T) {
	ctx := context.Background()
	c := cudnClient()

	if err := c.CreateCUDN(ctx, "lab", "lab-ns", "10.100.0.0/16", "10.100.0.10", "10.100.0.11"); err != nil {
		t.Fatalf("create: %v", err)
	}
	got, err := c.DynamicClient.Resource(cudnGVR).Get(ctx, "lab", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !NamespaceOwnedBy(got.GetLabels(), "lab") {
		t.Fatalf("a new CUDN must carry the cluster label: %v", got.GetLabels())
	}
	if err := c.CreateCUDN(ctx, "lab", "lab-ns", "10.100.0.0/16", "10.100.0.10", "10.100.0.11"); err != nil {
		t.Fatalf("resume must reuse our own CUDN: %v", err)
	}

	if err := c.DeleteCUDN(ctx, "lab"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := c.DynamicClient.Resource(cudnGVR).Get(ctx, "lab", metav1.GetOptions{}); !errors.IsNotFound(err) {
		t.Fatalf("our CUDN must be deleted, got %v", err)
	}
	if err := c.DeleteCUDN(ctx, "lab"); err != nil {
		t.Fatalf("deleting a CUDN that is already gone must succeed: %v", err)
	}
}

// Our label alone is not enough to reuse a CUDN: a terminating one would
// vanish under the new cluster, and one for another namespace gives the
// cluster's VMs no primary network. Both are refused with a clear reason.
func TestCUDNOwnButUnusableIsRefused(t *testing.T) {
	ctx := context.Background()

	c := cudnClient()
	if err := c.CreateCUDN(ctx, "lab", "old-ns", "10.100.0.0/16", "", ""); err != nil {
		t.Fatal(err)
	}
	err := c.CreateCUDN(ctx, "lab", "lab-ns", "10.100.0.0/16", "", "")
	if err == nil || !strings.Contains(err.Error(), "of an earlier nested cluster lab is for namespace old-ns, not lab-ns") {
		t.Fatalf("a CUDN for another namespace must be refused, got %v", err)
	}

	c = cudnClient()
	if err := c.CreateCUDN(ctx, "lab", "lab-ns", "10.100.0.0/16", "", ""); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetCUDN(ctx, "lab")
	if err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	got.SetDeletionTimestamp(&now)
	got.SetFinalizers([]string{"k8s.ovn.org/user-defined-network-protection"})
	if _, err := c.DynamicClient.Resource(cudnGVR).Update(ctx, got, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	err = c.CreateCUDN(ctx, "lab", "lab-ns", "10.100.0.0/16", "", "")
	if err == nil || !strings.Contains(err.Error(), "is still being deleted") {
		t.Fatalf("a terminating CUDN must be refused, got %v", err)
	}
}
