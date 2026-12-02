package k8s

import (
	"context"
	"os"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

// legacySupplementalRules is what sos-orchestrator-supplemental-v2 granted
// (v1 was the same without ipamclaims). The orchestrator still needs all of
// it: VM start/stop/restart (ISO mount and eject), pods/exec, endpoint
// exposure, IPAMClaims.
var legacySupplementalRules = []rbacv1.PolicyRule{
	{APIGroups: []string{"subresources.kubevirt.io"}, Resources: []string{"virtualmachines/start", "virtualmachines/stop", "virtualmachines/restart"}, Verbs: []string{"update"}},
	{APIGroups: []string{""}, Resources: []string{"pods/exec"}, Verbs: []string{"create"}},
	{APIGroups: []string{""}, Resources: []string{"services", "endpoints"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}},
	{APIGroups: []string{"route.openshift.io"}, Resources: []string{"routes"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch", "delete"}},
	{APIGroups: []string{"k8s.cni.cncf.io"}, Resources: []string{"ipamclaims", "ipamclaims/status"}, Verbs: []string{"get", "list", "watch", "create", "update", "patch"}},
}

func shippedClusterRole(t *testing.T, name string) rbacv1.ClusterRole {
	t.Helper()
	b, err := os.ReadFile("../../../deploy/install.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, doc := range strings.Split(string(b), "\n---\n") {
		var cr rbacv1.ClusterRole
		if err := yaml.Unmarshal([]byte(doc), &cr); err != nil {
			t.Fatal(err)
		}
		if cr.Kind == "ClusterRole" && cr.Name == name {
			return cr
		}
	}
	t.Fatalf("ClusterRole %s not found in deploy/install.yaml", name)
	return rbacv1.ClusterRole{}
}

func has(list []string, v string) bool {
	for _, s := range list {
		if s == v || s == "*" {
			return true
		}
	}
	return false
}

// The supplemental role is no longer created, so the shipped ClusterRole must
// keep granting everything it did.
func TestBaseRoleCoversLegacySupplementalRules(t *testing.T) {
	base := shippedClusterRole(t, "oct-shift-on-shift-virt-orchestrator")
	for _, want := range legacySupplementalRules {
		for _, group := range want.APIGroups {
			for _, res := range want.Resources {
				for _, verb := range want.Verbs {
					covered := false
					for _, r := range base.Rules {
						if len(r.ResourceNames) == 0 && has(r.APIGroups, group) && has(r.Resources, res) && has(r.Verbs, verb) {
							covered = true
							break
						}
					}
					if !covered {
						t.Errorf("deploy/install.yaml base ClusterRole lacks %s %q/%s", verb, group, res)
					}
				}
			}
		}
	}
	// Removing the legacy objects at start needs delete on both kinds.
	for _, res := range []string{"clusterroles", "clusterrolebindings"} {
		ok := false
		for _, r := range base.Rules {
			if len(r.ResourceNames) == 0 && has(r.APIGroups, "rbac.authorization.k8s.io") && has(r.Resources, res) && has(r.Verbs, "delete") {
				ok = true
			}
		}
		if !ok {
			t.Errorf("base ClusterRole lacks delete on %s", res)
		}
	}
}

func rbacObjects(names ...string) []runtime.Object {
	var objs []runtime.Object
	for _, n := range names {
		objs = append(objs,
			&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: n}},
			&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: n}},
		)
	}
	return objs
}

func TestRemoveLegacySupplementalRBAC(t *testing.T) {
	ctx := context.Background()
	kube := kubefake.NewSimpleClientset(rbacObjects(
		"sos-orchestrator-supplemental-v1", "sos-orchestrator-supplemental-v2",
		"oct-shift-on-shift-virt-orchestrator", "sos-orchestrator-supplemental-v3")...)
	c := &Client{Clientset: kube}

	if err := RemoveLegacySupplementalRBAC(ctx, c); err != nil {
		t.Fatal(err)
	}
	for _, n := range LegacySupplementalRBAC {
		if _, err := kube.RbacV1().ClusterRoles().Get(ctx, n, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("ClusterRole %s must be deleted, got %v", n, err)
		}
		if _, err := kube.RbacV1().ClusterRoleBindings().Get(ctx, n, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("ClusterRoleBinding %s must be deleted, got %v", n, err)
		}
	}
	// Exact names only: nothing else is touched.
	for _, n := range []string{"oct-shift-on-shift-virt-orchestrator", "sos-orchestrator-supplemental-v3"} {
		if _, err := kube.RbacV1().ClusterRoles().Get(ctx, n, metav1.GetOptions{}); err != nil {
			t.Errorf("ClusterRole %s must be kept: %v", n, err)
		}
		if _, err := kube.RbacV1().ClusterRoleBindings().Get(ctx, n, metav1.GetOptions{}); err != nil {
			t.Errorf("ClusterRoleBinding %s must be kept: %v", n, err)
		}
	}
	// Already gone (every later start): no error.
	if err := RemoveLegacySupplementalRBAC(ctx, c); err != nil {
		t.Fatalf("second run: %v", err)
	}
}

// Without delete permission on bindings, the roles are still removed and the
// error names what is left.
func TestRemoveLegacySupplementalRBACForbidden(t *testing.T) {
	ctx := context.Background()
	kube := kubefake.NewSimpleClientset(rbacObjects(LegacySupplementalRBAC...)...)
	kube.PrependReactor("delete", "clusterrolebindings", func(a k8stesting.Action) (bool, runtime.Object, error) {
		name := a.(k8stesting.DeleteAction).GetName()
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "clusterrolebindings"}, name, nil)
	})
	err := RemoveLegacySupplementalRBAC(ctx, &Client{Clientset: kube})
	if err == nil || !strings.Contains(err.Error(), "sos-orchestrator-supplemental-v1") || !strings.Contains(err.Error(), "sos-orchestrator-supplemental-v2") {
		t.Fatalf("want an error naming both bindings, got %v", err)
	}
	for _, n := range LegacySupplementalRBAC {
		if _, err := kube.RbacV1().ClusterRoles().Get(ctx, n, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("ClusterRole %s must still be deleted, got %v", n, err)
		}
	}
}

// The orchestrator sets the kit's IdentifyUsers (cmd/main.go): the auth log
// lines name the caller through a TokenReview made with the ServiceAccount,
// which needs tokenreviews create. Without it every request would try and
// fail one, and the lines would stay anonymous.
func TestBaseRoleAllowsTokenReviews(t *testing.T) {
	base := shippedClusterRole(t, "oct-shift-on-shift-virt-orchestrator")
	for _, r := range base.Rules {
		if has(r.APIGroups, "authentication.k8s.io") && has(r.Resources, "tokenreviews") && has(r.Verbs, "create") {
			return
		}
	}
	t.Error("deploy/install.yaml base ClusterRole lacks create authentication.k8s.io/tokenreviews")
}
