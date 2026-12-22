package orchestrator

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
)

// Every Job the orchestrator creates sets PodFailurePolicy: k8s.RetryEvictedPods(),
// so an eviction (node drain, Kube Descheduler) restarts its pod instead of
// failing the Job (issue #42). The check reads the source: a new Job spec
// without it fails here.
func TestEveryJobRetriesEvictedPods(t *testing.T) {
	found := 0
	err := filepath.WalkDir("..", func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		fset := token.NewFileSet()
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			return perr
		}
		ast.Inspect(f, func(n ast.Node) bool {
			lit, ok := n.(*ast.CompositeLit)
			if !ok {
				return true
			}
			sel, ok := lit.Type.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "JobSpec" {
				return true
			}
			if x, ok := sel.X.(*ast.Ident); !ok || x.Name != "batchv1" {
				return true
			}
			found++
			for _, el := range lit.Elts {
				kv, ok := el.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "PodFailurePolicy" {
					if call, ok := kv.Value.(*ast.CallExpr); ok {
						if fn, ok := call.Fun.(*ast.SelectorExpr); ok && fn.Sel.Name == "RetryEvictedPods" {
							return true
						}
					}
				}
			}
			t.Errorf("%s: batchv1.JobSpec without PodFailurePolicy: k8s.RetryEvictedPods()", fset.Position(lit.Pos()))
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found < 11 {
		t.Fatalf("found only %d Job specs; the scan is not reading the sources", found)
	}
}

// A clone's isolation Job that lost a pod to an eviction is still running: the
// Isolated condition must wait for the Job's verdict, not read a failed-pod
// count as failure.
func TestCheckIsolationWaitsForTheJobVerdict(t *testing.T) {
	clone := func() *crd.NestedCluster {
		nc := &crd.NestedCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: "oct-shift-on-shift-virt"},
			Spec: crd.NestedClusterSpec{ClusterName: "c1", Namespace: "c1-ns", Source: &crd.ClusterSource{Master: "m1"}}}
		setCondition(nc, conditionIsolated, metav1.ConditionFalse, "Isolating", "isolating")
		return nc
	}
	run := func(st batchv1.JobStatus) *crd.NestedCluster {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: expressJobName("c1", "isolate"), Namespace: "c1-ns"}, Status: st}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"})
		s := NewStepExecutor(&k8s.Client{Clientset: fake.NewSimpleClientset(job), DynamicClient: dyn}, logging.New())
		nc := clone()
		s.CheckIsolation(context.Background(), nc)
		return nc
	}
	reason := func(nc *crd.NestedCluster) string {
		for _, c := range nc.Status.Conditions {
			if c.Type == conditionIsolated {
				return c.Reason
			}
		}
		return ""
	}
	if r := reason(run(batchv1.JobStatus{Active: 1, Failed: 1})); r != "Isolating" {
		t.Errorf("evicted pod, Job still running: reason %q, want Isolating", r)
	}
	failed := batchv1.JobStatus{Failed: 2, Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}}
	if r := reason(run(failed)); r != "IsolationIncomplete" {
		t.Errorf("failed Job: reason %q, want IsolationIncomplete", r)
	}
}
