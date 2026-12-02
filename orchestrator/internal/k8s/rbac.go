package k8s

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (c *Client) CreateServiceAccount(ctx context.Context, namespace, name string, labels map[string]string) error {
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    labels,
		},
	}
	_, err := c.Clientset.CoreV1().ServiceAccounts(namespace).Create(ctx, sa, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("creating service account %s/%s: %w", namespace, name, err)
	}
	return nil
}

func (c *Client) CreateClusterRole(ctx context.Context, name string, labels map[string]string, rules []rbacv1.PolicyRule) error {
	cr := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
		Rules: rules,
	}
	_, err := c.Clientset.RbacV1().ClusterRoles().Create(ctx, cr, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("creating cluster role %s: %w", name, err)
	}
	return nil
}

func (c *Client) CreateClusterRoleBinding(ctx context.Context, name, clusterRoleName, saName, saNamespace string, labels map[string]string) error {
	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     clusterRoleName,
		},
		Subjects: []rbacv1.Subject{
			{
				Kind:      "ServiceAccount",
				Name:      saName,
				Namespace: saNamespace,
			},
		},
	}
	_, err := c.Clientset.RbacV1().ClusterRoleBindings().Create(ctx, crb, metav1.CreateOptions{})
	if errors.IsAlreadyExists(err) {
		// The names are per cluster name, not per install: a binding left by
		// an earlier cluster with the same name can bind another namespace's
		// ServiceAccount. Keep it only if it binds exactly this one, otherwise
		// replace it (delete and create: the role has no update on bindings).
		existing, gerr := c.Clientset.RbacV1().ClusterRoleBindings().Get(ctx, name, metav1.GetOptions{})
		if gerr != nil {
			return fmt.Errorf("checking existing cluster role binding %s: %w", name, gerr)
		}
		if existing.RoleRef == crb.RoleRef && slices.Equal(existing.Subjects, crb.Subjects) {
			return nil
		}
		uid := existing.UID
		if derr := c.Clientset.RbacV1().ClusterRoleBindings().Delete(ctx, name,
			metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); derr != nil && !errors.IsNotFound(derr) {
			return fmt.Errorf("replacing stale cluster role binding %s: %w", name, derr)
		}
		_, err = c.Clientset.RbacV1().ClusterRoleBindings().Create(ctx, crb, metav1.CreateOptions{})
	}
	if err != nil {
		return fmt.Errorf("creating cluster role binding %s: %w", name, err)
	}
	return nil
}

func (c *Client) DeleteClusterRole(ctx context.Context, name string) error {
	err := c.Clientset.RbacV1().ClusterRoles().Delete(ctx, name, metav1.DeleteOptions{})
	if errors.IsNotFound(err) {
		return nil
	}
	return err
}

func (c *Client) DeleteClusterRoleBinding(ctx context.Context, name string) error {
	err := c.Clientset.RbacV1().ClusterRoleBindings().Delete(ctx, name, metav1.DeleteOptions{})
	if errors.IsNotFound(err) {
		return nil
	}
	return err
}
