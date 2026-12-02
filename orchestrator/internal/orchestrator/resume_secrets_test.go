package orchestrator

import (
	"context"
	"testing"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// CreateSecrets sets spec.sshKeyRef, spec.sshKey and spec.pullSecretRef only
// in memory. After an orchestrator restart before GenerateISO the CR has the
// spec as the user sent it: GenerateISO then left the SSH key out of the
// install-config (so ConfigureNodes could not log in with the generated
// automation key) and, with a pullSecretRef, looked for the source Secret's
// name in the cluster namespace. Both are read by their fixed names now.
func TestInstallSecretsAfterRestart(t *testing.T) {
	const crNs = "oct-shift-on-shift-virt"
	ctx := context.Background()
	cs := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "team-pull-secret", Namespace: crNs},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       map[string][]byte{".dockerconfigjson": []byte(`{"auths":{"team":{}}}`)},
	})
	s := NewStepExecutor(&k8s.Client{Clientset: cs}, logging.New())
	sent := crd.NestedClusterSpec{ClusterName: "c1", Namespace: "c1-ns", PullSecretRef: crd.SecretRef{Name: "team-pull-secret"}}

	before := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: crNs}, Spec: sent}
	if err := s.createSecrets(ctx, before); err != nil {
		t.Fatalf("createSecrets: %v", err)
	}
	sshSecret, err := cs.CoreV1().Secrets("c1-ns").Get(ctx, "c1-ssh-key", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// The restart: the next phases get the CR as stored, including an
	// sshKeyRef the user sent (it names no Secret in the cluster namespace).
	sent.SSHKeyRef = crd.SecretRef{Name: "user-key"}
	after := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: crNs}, Spec: sent}
	pull, ssh, err := s.installSecrets(ctx, after)
	if err != nil {
		t.Fatalf("installSecrets: %v", err)
	}
	if string(pull) != `{"auths":{"team":{}}}` {
		t.Errorf("pull secret: %q", pull)
	}
	if len(ssh) == 0 || string(ssh) != string(sshSecret.Data["ssh-publickey"]) {
		t.Errorf("SSH key lost on resume: got %q, want %q", ssh, sshSecret.Data["ssh-publickey"])
	}
	if _, _, secrets := waitForImage(&crd.NestedCluster{Spec: sent, Status: crd.NestedClusterStatus{InstallerImage: "x@sha256:1"}}); secrets[0].Name != "c1-pull-secret" {
		t.Errorf("wait-for Jobs pull with %q, want the cluster's own c1-pull-secret", secrets[0].Name)
	}

	// No SSH key Secret: an error, not an ISO without the automation key.
	if err := cs.CoreV1().Secrets("c1-ns").Delete(ctx, "c1-ssh-key", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.installSecrets(ctx, after); err == nil {
		t.Error("a missing SSH key Secret must fail GenerateISO")
	}
}

// ConfigureNodes, node-guard and the bastion DNS Job mount the SSH key Secret
// by sshSecretNameFor. After a restart with a user spec.sshKeyRef they looked
// for that name in the cluster namespace, where it never exists, and the
// install stopped at ConfigureNodes ("ssh private key not mounted"). They use
// the Secret CreateSecrets wrote, with its private key.
func TestSSHKeySecretAfterRestartWithSSHKeyRef(t *testing.T) {
	const crNs = "oct-shift-on-shift-virt"
	ctx := context.Background()
	cs := fake.NewSimpleClientset()
	s := NewStepExecutor(&k8s.Client{Clientset: cs}, logging.New())
	sent := crd.NestedClusterSpec{ClusterName: "c1", Namespace: "c1-ns", SSHKeyRef: crd.SecretRef{Name: "user-key"}}

	before := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: crNs}, Spec: sent}
	if _, err := cs.CoreV1().Secrets(crNs).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "pull-secret", Namespace: crNs},
		Data:       map[string][]byte{".dockerconfigjson": []byte(`{"auths":{}}`)},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.createSecrets(ctx, before); err != nil {
		t.Fatalf("createSecrets: %v", err)
	}

	// c1-ssh-key: the name the bastion's cloud-init and Express read directly.
	after := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: crNs}, Spec: sent}
	if name := sshSecretNameFor(after); name != "c1-ssh-key" {
		t.Fatalf("after a restart the SSH key Secret is looked up as %q, want c1-ssh-key", name)
	}
	if priv, err := s.client.GetSecretData(ctx, "c1-ns", "c1-ssh-key", "ssh-privatekey"); err != nil || len(priv) == 0 {
		t.Fatalf("c1-ssh-key has no private key: %v", err)
	}
}
