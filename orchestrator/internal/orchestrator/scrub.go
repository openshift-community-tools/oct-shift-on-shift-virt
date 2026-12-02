package orchestrator

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// storedSecrets reports which write-only secrets the stored NestedCluster
// still holds, in its spec or in the last-applied annotation `oc apply` keeps.
func storedSecrets(nc *crd.NestedCluster) (pull, priv, password, annotation bool) {
	pull, priv, password = nc.Spec.PullSecret != "", nc.Spec.SSHPrivateKey != "", nc.Spec.Bastion.Password != ""
	raw, ok := nc.Annotations[crd.LastAppliedAnnotation]
	if !ok {
		return pull, priv, password, false
	}
	var applied struct {
		Spec struct {
			PullSecret    string `json:"pullSecret"`
			SSHPrivateKey string `json:"sshPrivateKey"`
			Bastion       struct {
				Password string `json:"password"`
			} `json:"bastion"`
		} `json:"spec"`
	}
	if err := json.Unmarshal([]byte(raw), &applied); err != nil {
		// Unreadable: go by the field names.
		a := strings.Contains(raw, `"pullSecret"`) || strings.Contains(raw, `"sshPrivateKey"`) || strings.Contains(raw, `"password"`)
		return pull || strings.Contains(raw, `"pullSecret"`), priv || strings.Contains(raw, `"sshPrivateKey"`),
			password || strings.Contains(raw, `"password"`), a
	}
	s := applied.Spec
	annotation = s.PullSecret != "" || s.SSHPrivateKey != "" || s.Bastion.Password != ""
	return pull || s.PullSecret != "", priv || s.SSHPrivateKey != "", password || s.Bastion.Password != "", annotation
}

// secretsCreated: CreateSecrets has run for this cluster (it completed, or the
// cluster is installed).
func secretsCreated(nc *crd.NestedCluster) bool {
	if nc.Status.Phase == crd.PhaseReady || nc.Status.Phase == crd.PhaseMaster {
		return true
	}
	for _, t := range nc.Status.PhaseHistory {
		if t.Phase == crd.PhaseCreateSecrets && t.Success {
			return true
		}
	}
	return false
}

// scrubStoredSecrets removes the write-only secrets still in the stored
// NestedCluster: spec.pullSecret, spec.sshPrivateKey, spec.bastion.password
// and the last-applied annotation that holds them. CreateSecrets and the
// bastion clear them as they copy them, but a cluster created with `oc apply`
// before those patches also removed the annotation still has it, and `oc
// apply` run again on an installed cluster puts everything back (CreateSecrets
// never runs again). Only after CreateSecrets, and only when every secret
// found is already in its Secret, so nothing is lost. Nothing to clear: no
// request at all.
func (e *Engine) scrubStoredSecrets(ctx context.Context, nc *crd.NestedCluster) {
	pull, priv, password, annotation := storedSecrets(nc)
	if !pull && !priv && !password {
		return
	}
	if !secretsCreated(nc) {
		return
	}
	ns := nc.Spec.Namespace
	stored := func(name, key string) bool {
		v, err := e.client.GetSecretData(ctx, ns, name, key)
		return err == nil && len(v) > 0
	}
	if pull && !stored(pullSecretNameFor(nc), ".dockerconfigjson") {
		return
	}
	if priv && !stored(sshSecretNameFor(nc), "ssh-privatekey") {
		return
	}
	// Without a desktop the password is never used, so nothing is lost.
	if password && nc.Spec.Bastion.Graphical && !stored(nc.Spec.ClusterName+"-bastion-password", "password") {
		return
	}
	spec := map[string]interface{}{}
	if nc.Spec.PullSecret != "" {
		spec["pullSecret"] = nil
	}
	if nc.Spec.SSHPrivateKey != "" {
		spec["sshPrivateKey"] = nil
	}
	if nc.Spec.Bastion.Password != "" {
		spec["bastion"] = map[string]interface{}{"password": ""}
	}
	log := e.logger.WithCluster(nc.Spec.ClusterName)
	if _, err := e.client.DynamicClient.Resource(nestedClusterGVR).Namespace(nc.Namespace).
		Patch(ctx, nc.Name, types.MergePatchType, clearSpecPatch(spec), metav1.PatchOptions{}); err != nil {
		log.Info("could not remove secrets left in the NestedCluster (they are in Secrets; retried on the next event)", "error", err.Error())
		return
	}
	log.Info("removed secrets left in the NestedCluster (they are already in Secrets)",
		"spec_fields", len(spec), "last_applied_annotation", annotation)
}
