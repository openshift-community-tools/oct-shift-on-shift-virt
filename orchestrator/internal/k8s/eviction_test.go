package k8s

import (
	"context"
	"reflect"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// The agent ISO cdrom is RWX Block like the root disks, so a node VM can live
// migrate during the install: an eviction (host drain, descheduler) migrates
// it instead of restarting it mid-install (issue #42).
func TestISOPVCFromSnapshotIsRWXBlock(t *testing.T) {
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	c := &Client{DynamicClient: dyn}
	if err := c.CreatePVCFromSnapshot(context.Background(), "c1-ns", "c1-master-0-iso", "c1-iso", "rbd", "5Gi",
		map[string]string{"sos.octools.io/iso-generation": "h1"}); err != nil {
		t.Fatal(err)
	}
	got, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}).
		Namespace("c1-ns").Get(context.Background(), "c1-master-0-iso", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	modes, _, _ := unstructured.NestedStringSlice(got.Object, "spec", "accessModes")
	mode, _, _ := unstructured.NestedString(got.Object, "spec", "volumeMode")
	if !reflect.DeepEqual(modes, []string{"ReadWriteMany"}) || mode != "Block" {
		t.Fatalf("ISO PVC: accessModes %v, volumeMode %q; want [ReadWriteMany] Block", modes, mode)
	}
}

func TestRetryEvictedPods(t *testing.T) {
	p := RetryEvictedPods()
	if len(p.Rules) != 1 {
		t.Fatalf("rules: %+v", p.Rules)
	}
	r := p.Rules[0]
	if r.Action != batchv1.PodFailurePolicyActionIgnore || r.OnExitCodes != nil || len(r.OnPodConditions) != 1 ||
		r.OnPodConditions[0].Type != corev1.DisruptionTarget || r.OnPodConditions[0].Status != corev1.ConditionTrue {
		t.Fatalf("want one Ignore rule on DisruptionTarget=True, got %+v", r)
	}
}

func TestJobOutcome(t *testing.T) {
	job := func(st batchv1.JobStatus) *batchv1.Job { return &batchv1.Job{Status: st} }
	cond := func(typ batchv1.JobConditionType, s corev1.ConditionStatus) batchv1.JobCondition {
		return batchv1.JobCondition{Type: typ, Status: s}
	}
	cases := []struct {
		name             string
		st               batchv1.JobStatus
		complete, failed bool
	}{
		{"running after an evicted pod", batchv1.JobStatus{Active: 1, Failed: 1}, false, false},
		{"complete after a retry", batchv1.JobStatus{Succeeded: 1, Failed: 1,
			Conditions: []batchv1.JobCondition{cond(batchv1.JobComplete, corev1.ConditionTrue)}}, true, false},
		{"failed", batchv1.JobStatus{Failed: 2,
			Conditions: []batchv1.JobCondition{cond(batchv1.JobFailed, corev1.ConditionTrue)}}, false, true},
		{"condition not true", batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{cond(batchv1.JobFailed, corev1.ConditionFalse)}}, false, false},
	}
	for _, c := range cases {
		if complete, failed := JobOutcome(job(c.st)); complete != c.complete || failed != c.failed {
			t.Errorf("%s: got complete=%v failed=%v", c.name, complete, failed)
		}
	}
}
