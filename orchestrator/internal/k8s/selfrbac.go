package k8s

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// LegacySupplementalRBAC names the ClusterRole + ClusterRoleBinding pairs that
// older orchestrators created for themselves at every start (v1, then v2).
// Every rule they granted is in the shipped ClusterRole
// oct-shift-on-shift-virt-orchestrator (deploy/install.yaml;
// TestBaseRoleCoversLegacySupplementalRules), so they only added an
// undeclared cluster-scoped binding that outlived an uninstall.
var LegacySupplementalRBAC = []string{
	"sos-orchestrator-supplemental-v1",
	"sos-orchestrator-supplemental-v2",
}

// RemoveLegacySupplementalRBAC deletes those objects by exact name, the
// binding before its role. Missing objects are fine. It tries every object
// and returns the errors joined (for example Forbidden, when the base role
// lacks delete on clusterroles/clusterrolebindings); nothing depends on them.
func RemoveLegacySupplementalRBAC(ctx context.Context, c *Client) error {
	var errs []error
	for _, name := range LegacySupplementalRBAC {
		if err := c.Clientset.RbacV1().ClusterRoleBindings().Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("deleting ClusterRoleBinding %s: %w", name, err))
		}
		if err := c.Clientset.RbacV1().ClusterRoles().Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("deleting ClusterRole %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}
