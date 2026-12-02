package orchestrator

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
)

var testCUDNGVR = schema.GroupVersionResource{Group: "k8s.ovn.org", Version: "v1", Resource: "clusteruserdefinednetworks"}

// Tearing down nested cluster "lab" must not delete an unrelated
// ClusterUserDefinedNetwork that happens to be named "lab", and must still
// delete its own.
func TestDeleteClusterKeepsForeignCUDN(t *testing.T) {
	for _, tc := range []struct {
		desc     string
		labels   map[string]interface{}
		wantKept bool
	}{
		{"unlabelled admin network", nil, true},
		{"own network", map[string]interface{}{k8s.NamespaceOwnerLabel: "lab"}, false},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			meta := map[string]interface{}{"name": "lab"}
			if tc.labels != nil {
				meta["labels"] = tc.labels
			}
			cudn := &unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": "k8s.ovn.org/v1", "kind": "ClusterUserDefinedNetwork", "metadata": meta,
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{
					testCUDNGVR:  "ClusterUserDefinedNetworkList",
					hostRouteGVR: "RouteList",
					testVSCGVR:   "VolumeSnapshotContentList",
				}, cudn)
			s := &StepExecutor{
				client: &k8s.Client{Clientset: kubefake.NewSimpleClientset(), DynamicClient: dyn},
				logger: logging.New(),
			}
			nc := &crd.NestedCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "lab", Namespace: "oct-shift-on-shift-virt"},
				Spec:       crd.NestedClusterSpec{ClusterName: "lab", Namespace: "lab-ns"},
			}

			if err := s.DeleteCluster(context.Background(), nc); err != nil {
				t.Fatalf("DeleteCluster: %v", err)
			}
			_, err := dyn.Resource(testCUDNGVR).Get(context.Background(), "lab", metav1.GetOptions{})
			if kept := err == nil; kept != tc.wantKept {
				t.Fatalf("CUDN kept=%v, want %v (err %v)", kept, tc.wantKept, err)
			}
		})
	}
}
