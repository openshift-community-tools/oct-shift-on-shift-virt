package k8s

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var cudnGVR = schema.GroupVersionResource{
	Group:    "k8s.ovn.org",
	Version:  "v1",
	Resource: "clusteruserdefinednetworks",
}

// CreateCUDN creates the cluster's primary Layer2 network, named after the
// cluster and labelled NamespaceOwnerLabel=<name>. An existing CUDN with that
// name is reused only if it is the cluster's own (a resume after a restart,
// see CUDNProblem); anything else is refused, because teardown deletes the
// cluster's CUDN.
func (c *Client) CreateCUDN(ctx context.Context, name, namespace, subnet, apiVIP, ingressVIP string) error {
	// Exclude VIP IPs from IPAM so DHCP doesn't assign them to node pods
	excludeSubnets := []interface{}{}
	if apiVIP != "" {
		excludeSubnets = append(excludeSubnets, apiVIP+"/32")
	}
	if ingressVIP != "" {
		excludeSubnets = append(excludeSubnets, ingressVIP+"/32")
	}

	layer2Spec := map[string]interface{}{
		"role": "Primary",
		"ipam": map[string]interface{}{
			"lifecycle": "Persistent",
		},
		"subnets": []interface{}{subnet},
	}
	if len(excludeSubnets) > 0 {
		layer2Spec["excludeSubnets"] = excludeSubnets
	}

	cudn := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "k8s.ovn.org/v1",
			"kind":       "ClusterUserDefinedNetwork",
			"metadata": map[string]interface{}{
				"name": name,
				"labels": map[string]interface{}{
					NamespaceOwnerLabel: name,
				},
			},
			"spec": map[string]interface{}{
				"namespaceSelector": map[string]interface{}{
					"matchExpressions": []interface{}{
						map[string]interface{}{
							"key":      "kubernetes.io/metadata.name",
							"operator": "In",
							"values":   []interface{}{namespace},
						},
					},
				},
				"network": map[string]interface{}{
					"topology": "Layer2",
					"layer2":   layer2Spec,
				},
			},
		},
	}

	_, err := c.DynamicClient.Resource(cudnGVR).Create(ctx, cudn, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		existing, gerr := c.GetCUDN(ctx, name)
		if gerr != nil {
			return fmt.Errorf("checking existing CUDN %s: %w", name, gerr)
		}
		return CUDNProblem(existing, name, namespace)
	}
	if err != nil {
		return fmt.Errorf("creating CUDN %s: %w", name, err)
	}
	return nil
}

// GetCUDN returns the ClusterUserDefinedNetwork with that name.
func (c *Client) GetCUDN(ctx context.Context, name string) (*unstructured.Unstructured, error) {
	return c.DynamicClient.Resource(cudnGVR).Get(ctx, name, metav1.GetOptions{})
}

// CUDNProblem says why an existing ClusterUserDefinedNetwork named like the
// cluster cannot be the network of the cluster in namespace, or returns nil
// when it is (a resume after a restart). It must carry the cluster's label,
// not be terminating (it would vanish under the new cluster), and select the
// namespace (otherwise the cluster's VMs get no primary network).
func CUDNProblem(existing *unstructured.Unstructured, name, namespace string) error {
	owner := existing.GetLabels()[NamespaceOwnerLabel]
	switch {
	case owner == "":
		return fmt.Errorf("a network (ClusterUserDefinedNetwork) named %s already exists and isn't managed by Shift-on-Shift; choose another cluster name", name)
	case owner != name:
		return fmt.Errorf("a network (ClusterUserDefinedNetwork) named %s already exists and belongs to nested cluster %s; choose another cluster name", name, owner)
	case existing.GetDeletionTimestamp() != nil:
		return fmt.Errorf("the network (ClusterUserDefinedNetwork) %s of an earlier nested cluster %s is still being deleted; wait until it is gone or choose another cluster name", name, owner)
	case !cudnSelects(existing, namespace):
		return fmt.Errorf("the network (ClusterUserDefinedNetwork) %s of an earlier nested cluster %s is for namespace %s, not %s; delete it if that cluster is gone, or choose another cluster name",
			name, owner, cudnNamespaces(existing), namespace)
	}
	return nil
}

// cudnNamespaces names the namespaces a CUDN made by CreateCUDN selects.
func cudnNamespaces(cudn *unstructured.Unstructured) string {
	exprs, _, _ := unstructured.NestedSlice(cudn.Object, "spec", "namespaceSelector", "matchExpressions")
	var names []string
	for _, e := range exprs {
		m, _ := e.(map[string]interface{})
		if m["key"] != "kubernetes.io/metadata.name" {
			continue
		}
		values, _ := m["values"].([]interface{})
		for _, v := range values {
			if s, ok := v.(string); ok {
				names = append(names, s)
			}
		}
	}
	if len(names) == 0 {
		return "(another selector)"
	}
	return strings.Join(names, ",")
}

// cudnSelects reports whether the CUDN's namespaceSelector selects namespace
// (by its kubernetes.io/metadata.name label, which is what CreateCUDN uses).
func cudnSelects(cudn *unstructured.Unstructured, namespace string) bool {
	raw, found, err := unstructured.NestedMap(cudn.Object, "spec", "namespaceSelector")
	if err != nil || !found {
		return false
	}
	var ls metav1.LabelSelector
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &ls); err != nil {
		return false
	}
	sel, err := metav1.LabelSelectorAsSelector(&ls)
	if err != nil {
		return false
	}
	return sel.Matches(labels.Set{"kubernetes.io/metadata.name": namespace})
}

var nadGVR = schema.GroupVersionResource{
	Group:    "k8s.cni.cncf.io",
	Version:  "v1",
	Resource: "network-attachment-definitions",
}

func (c *Client) CopyNAD(ctx context.Context, srcNamespace, srcName, dstNamespace string) error {
	src, err := c.DynamicClient.Resource(nadGVR).Namespace(srcNamespace).Get(ctx, srcName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("getting NAD %s/%s: %w", srcNamespace, srcName, err)
	}

	dst := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "k8s.cni.cncf.io/v1",
			"kind":       "NetworkAttachmentDefinition",
			"metadata": map[string]interface{}{
				"name":      srcName,
				"namespace": dstNamespace,
			},
		},
	}
	if spec, found, _ := unstructured.NestedMap(src.Object, "spec"); found {
		// Rewrite netAttachDefName in the CNI config to reference the
		// destination namespace. OVN-Kubernetes uses this field to locate
		// the NAD; leaving the source namespace causes "failed to find NAD
		// key" errors on pods in the target namespace.
		if configStr, ok := spec["config"].(string); ok {
			oldRef := srcNamespace + "/" + srcName
			newRef := dstNamespace + "/" + srcName
			if strings.Contains(configStr, oldRef) {
				spec["config"] = strings.Replace(configStr, oldRef, newRef, 1)
			}
		}
		unstructured.SetNestedField(dst.Object, spec, "spec")
	}

	_, err = c.DynamicClient.Resource(nadGVR).Namespace(dstNamespace).Create(ctx, dst, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("creating NAD copy in %s: %w", dstNamespace, err)
	}
	return nil
}

// DeleteCUDN deletes the cluster's CUDN, but only if it carries the cluster's
// label (CreateCUDN never adopts one that does not). A CUDN with the same name
// that is not ours is left in place and reported as an error.
func (c *Client) DeleteCUDN(ctx context.Context, name string) error {
	existing, err := c.DynamicClient.Resource(cudnGVR).Get(ctx, name, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("checking CUDN %s before deletion: %w", name, err)
	}
	if !NamespaceOwnedBy(existing.GetLabels(), name) {
		return fmt.Errorf("ClusterUserDefinedNetwork %s isn't managed by Shift-on-Shift (no %s=%s label); leaving it in place", name, NamespaceOwnerLabel, name)
	}
	uid := existing.GetUID()
	err = c.DynamicClient.Resource(cudnGVR).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("deleting CUDN %s: %w", name, err)
	}
	return nil
}

// WaitForDeploymentCUDNIP waits for a Deployment's pod to become Ready and
// returns its Primary UDN (cUDN) IP. Looks up the Deployment's label selector
// to find the correct pods.
func (c *Client) WaitForDeploymentCUDNIP(ctx context.Context, namespace, deployName string, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)

	deployGVR := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	deploy, err := c.DynamicClient.Resource(deployGVR).Namespace(namespace).Get(ctx, deployName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("getting deployment %s: %w", deployName, err)
	}
	matchLabels, _, _ := unstructured.NestedStringMap(deploy.Object, "spec", "selector", "matchLabels")
	var parts []string
	for k, v := range matchLabels {
		parts = append(parts, k+"="+v)
	}
	selector := strings.Join(parts, ",")

	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return "", err
		}

		pods, err := c.Clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: selector,
		})
		if err != nil {
			time.Sleep(5 * time.Second)
			continue
		}

		for _, pod := range pods.Items {
			if pod.Status.Phase != "Running" {
				continue
			}
			ready := false
			for _, cond := range pod.Status.Conditions {
				if cond.Type == "Ready" && cond.Status == "True" {
					ready = true
				}
			}
			if !ready {
				continue
			}

			// Parse the cUDN IP from the OVN network-status annotation.
			// The Primary UDN interface is marked with "default": true.
			netStatus, ok := pod.Annotations["k8s.v1.cni.cncf.io/network-status"]
			if !ok {
				continue
			}
			ip := parseCUDNIP(netStatus)
			if ip != "" {
				return ip, nil
			}
		}

		time.Sleep(5 * time.Second)
	}
	return "", fmt.Errorf("timeout waiting for deployment %s cUDN IP", deployName)
}

// parseCUDNIP extracts the Primary UDN IP from the Multus network-status
// annotation JSON. The Primary UDN interface has "default": true.
func parseCUDNIP(netStatusJSON string) string {
	var entries []struct {
		Name      string   `json:"name"`
		Interface string   `json:"interface"`
		IPs       []string `json:"ips"`
		Default   bool     `json:"default"`
	}
	if err := json.Unmarshal([]byte(netStatusJSON), &entries); err != nil {
		return ""
	}
	for _, e := range entries {
		if e.Default && len(e.IPs) > 0 {
			return e.IPs[0]
		}
	}
	// Fallback: look for ovn-udn1 interface
	for _, e := range entries {
		if e.Interface == "ovn-udn1" && len(e.IPs) > 0 {
			return e.IPs[0]
		}
	}
	return ""
}
