package k8s

import (
	"context"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

// Per-cluster bindings are named after the cluster, not the install. One left
// by an earlier cluster with the same name in another namespace was reused as
// it was: the new cluster's ServiceAccount lacked anyuid, and the old
// namespace's kept it. It is replaced now; a binding that already binds the
// right ServiceAccount is kept.
func TestClusterRoleBindingLeftByEarlierCluster(t *testing.T) {
	ctx := context.Background()
	stale := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "sos-dns-anyuid-lab", UID: types.UID("stale")},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "system:openshift:scc:anyuid"},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "lab-dns", Namespace: "old-ns"}},
	}
	c := &Client{Clientset: fake.NewSimpleClientset(stale)}
	labels := map[string]string{NamespaceOwnerLabel: "lab"}

	if err := c.CreateClusterRoleBinding(ctx, "sos-dns-anyuid-lab", "system:openshift:scc:anyuid", "lab-dns", "lab-ns", labels); err != nil {
		t.Fatalf("create: %v", err)
	}
	got, err := c.Clientset.RbacV1().ClusterRoleBindings().Get(ctx, "sos-dns-anyuid-lab", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Subjects) != 1 || got.Subjects[0].Namespace != "lab-ns" || got.Labels[NamespaceOwnerLabel] != "lab" {
		t.Fatalf("stale binding not replaced: %+v %v", got.Subjects, got.Labels)
	}

	// Again (a resume): the binding is right and stays as it is.
	got.UID = "current"
	if _, err := c.Clientset.RbacV1().ClusterRoleBindings().Update(ctx, got, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateClusterRoleBinding(ctx, "sos-dns-anyuid-lab", "system:openshift:scc:anyuid", "lab-dns", "lab-ns", labels); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if again, _ := c.Clientset.RbacV1().ClusterRoleBindings().Get(ctx, "sos-dns-anyuid-lab", metav1.GetOptions{}); again.UID != "current" {
		t.Errorf("a correct binding must be kept, it was recreated")
	}
}
