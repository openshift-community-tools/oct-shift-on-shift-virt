package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/k8s"
	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/logging"
)

// fakeRuns records reconciles: installs block until cancelled, teardowns
// return at once.
type fakeRuns struct {
	mu        sync.Mutex
	teardowns int
	cancelled int
}

func (f *fakeRuns) reconcile(ctx context.Context, nc *crd.NestedCluster) {
	if isTeardown(nc) {
		f.mu.Lock()
		f.teardowns++
		f.mu.Unlock()
		return
	}
	<-ctx.Done()
	f.mu.Lock()
	f.cancelled++
	f.mu.Unlock()
}

func (f *fakeRuns) counts() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.teardowns, f.cancelled
}

func newTestEngine(f *fakeRuns) *Engine {
	return &Engine{
		running:     map[string]*reconcileRun{},
		deleting:    map[string]bool{},
		reconcileFn: f.reconcile,
	}
}

func cluster(phase crd.ClusterPhase, deleted bool) *crd.NestedCluster {
	nc := &crd.NestedCluster{}
	nc.Namespace = "oct-shift-on-shift-virt"
	nc.Name = "demo"
	nc.Status.Phase = phase
	if deleted {
		now := metav1.Now()
		nc.DeletionTimestamp = &now
	}
	return nc
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (e *Engine) idle(key string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, busy := e.running[key]
	return !busy && !e.deleting[key]
}

// Delete, re-create with the same name, delete again: the second delete must
// cancel the running install and start a teardown.
func TestDeleteRecreateDeleteSameName(t *testing.T) {
	f := &fakeRuns{}
	e := newTestEngine(f)
	ctx := context.Background()
	key := "oct-shift-on-shift-virt/demo"

	// First cluster installs, then the API marks it Deleting (no
	// deletionTimestamp yet): the teardown must clear the deleting mark.
	e.handleClusterEvent(ctx, cluster(crd.PhaseCreateNamespace, false))
	e.handleClusterEvent(ctx, cluster(crd.PhaseDeleting, false))
	waitFor(t, "first teardown", func() bool { td, c := f.counts(); return td == 1 && c == 1 })
	waitFor(t, "engine idle after first delete", func() bool { return e.idle(key) })

	// Re-created with the same name: a new install runs.
	e.handleClusterEvent(ctx, cluster(crd.PhaseCreateNamespace, false))
	waitFor(t, "second install running", func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		run, ok := e.running[key]
		return ok && !run.teardown
	})

	// Deleted again: the install is cancelled and a teardown runs.
	e.handleClusterEvent(ctx, cluster(crd.PhaseDeleting, true))
	waitFor(t, "second teardown", func() bool { td, c := f.counts(); return td == 2 && c == 2 })
	waitFor(t, "engine idle after second delete", func() bool { return e.idle(key) })
}

// A stale deleting mark (left by an older engine version or a lost event)
// must not swallow the delete of a live, re-created cluster.
func TestStaleDeletingMarkIsClearedByLiveCluster(t *testing.T) {
	f := &fakeRuns{}
	e := newTestEngine(f)
	ctx := context.Background()
	key := "oct-shift-on-shift-virt/demo"
	e.deleting[key] = true

	e.handleClusterEvent(ctx, cluster(crd.PhaseCreateNamespace, false))
	e.handleClusterEvent(ctx, cluster(crd.PhaseDeleting, true))
	waitFor(t, "teardown despite stale mark", func() bool { td, c := f.counts(); return td == 1 && c == 1 })
}

// cancelReconcile must only stop the exact cluster, not one whose name ends
// the same way.
func TestCancelReconcileExactKey(t *testing.T) {
	e := newTestEngine(&fakeRuns{})
	stopped := false
	e.running["ns/xdemo"] = &reconcileRun{cancel: func() { stopped = true }}
	e.cancelReconcile("ns/demo")
	e.cancelReconcile("a-much-longer-namespace/and-a-long-name")
	if stopped {
		t.Fatal("cancelReconcile(ns/demo) cancelled ns/xdemo")
	}
	if _, ok := e.running["ns/xdemo"]; !ok {
		t.Fatal("ns/xdemo was removed")
	}
}

// A successful delete used to log "ERROR removing cleanup finalizer failed
// ... context canceled": the other reconcile of the same deletion released
// the finalizer first, and the object's Deleted event cancelled this one.
// Such errors are checked with a fresh read: gone (or no finalizer) is the
// normal end; still holding it (a shutdown) is reported as possibly released.
func TestFinalizerReleaseRace(t *testing.T) {
	live := context.Background()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	notFound := apierrors.NewNotFound(schema.GroupResource{Group: crd.Group, Resource: crd.Resource}, "lab")
	for _, tc := range []struct {
		desc string
		ctx  context.Context
		err  error
		want bool
	}{
		{"object gone", live, notFound, true},
		{"reconcile cancelled", cancelled, fmt.Errorf("patch: %w", context.Canceled), true},
		{"a real failure", live, apierrors.NewForbidden(schema.GroupResource{Resource: "nestedclusters"}, "lab", fmt.Errorf("no")), false},
	} {
		if got := releaseRace(tc.ctx, tc.err); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.desc, got, tc.want)
		}
	}

	nc := cluster(crd.PhaseDeleting, true)
	for _, tc := range []struct {
		desc       string
		finalizers []interface{}
		present    bool
		want       bool
	}{
		{"gone", nil, false, true},
		{"finalizer released", []interface{}{"other"}, true, true},
		{"still held (shutting down)", []interface{}{cleanupFinalizer}, true, false},
	} {
		var objs []runtime.Object
		if tc.present {
			objs = append(objs, &unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": crd.Group + "/" + crd.Version, "kind": crd.Kind,
				"metadata": map[string]interface{}{"name": nc.Name, "namespace": nc.Namespace, "finalizers": tc.finalizers},
			}})
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{nestedClusterGVR: "NestedClusterList"}, objs...)
		e := &Engine{client: &k8s.Client{DynamicClient: dyn}}
		// The reconcile's own context is cancelled: the read must still happen.
		if got := e.finalizerGone(cancelled, nc); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.desc, got, tc.want)
		}
	}
}

// The 2-minute resync re-drives a deletion only when it is stranded. While
// its teardown runs in this process it is left alone: it used to log
// "re-driving a stranded deletion" every two minutes of a normal teardown.
func TestResyncLeavesRunningTeardownAlone(t *testing.T) {
	f := &fakeRuns{}
	e := newTestEngine(f)
	e.logger = logging.New()
	ctx := context.Background()
	key := "oct-shift-on-shift-virt/demo"

	e.running[key] = &reconcileRun{cancel: func() {}, teardown: true}
	e.deleting[key] = true
	if e.redriveDeletion(ctx, cluster(crd.PhaseDeleting, true)) {
		t.Error("a running teardown was re-driven")
	}
	if td, _ := f.counts(); td != 0 || !e.deleting[key] {
		t.Errorf("teardowns %d, deleting mark %v; want 0 and kept", td, e.deleting[key])
	}

	// Stranded: nothing runs it (and a stale mark is left). Re-driven.
	delete(e.running, key)
	if !e.redriveDeletion(ctx, cluster(crd.PhaseDeleting, true)) {
		t.Error("a stranded deletion was not re-driven")
	}
	waitFor(t, "teardown of the stranded deletion", func() bool { td, _ := f.counts(); return td == 1 })

	// An install still running on a deleted object is stranded too: it is
	// cancelled and the teardown starts.
	e.handleClusterEvent(ctx, cluster(crd.PhaseCreateNamespace, false))
	waitFor(t, "install running", func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		run, ok := e.running[key]
		return ok && !run.teardown
	})
	if !e.redriveDeletion(ctx, cluster(crd.PhaseDeleting, true)) {
		t.Error("a deletion with only an install running was not re-driven")
	}
	waitFor(t, "install cancelled, teardown run", func() bool { td, c := f.counts(); return td == 2 && c == 1 })
}

// A cancelled teardown that ends late must not clear the deleting mark of a
// newer teardown of the same key: the next deletion event would then start a
// second one.
func TestLateTeardownKeepsNewerTeardownMark(t *testing.T) {
	release := map[int]chan struct{}{1: make(chan struct{}), 2: make(chan struct{})}
	var mu sync.Mutex
	calls, ended := 0, 0
	e := &Engine{running: map[string]*reconcileRun{}, deleting: map[string]bool{}}
	e.reconcileFn = func(ctx context.Context, nc *crd.NestedCluster) {
		mu.Lock()
		calls++
		ch := release[calls]
		mu.Unlock()
		<-ch
		mu.Lock()
		ended++
		mu.Unlock()
	}
	ctx := context.Background()
	key := "oct-shift-on-shift-virt/demo"

	e.deleting[key] = true
	e.startReconcile(ctx, cluster(crd.PhaseDeleting, true)) // first teardown
	waitFor(t, "first teardown running", func() bool { mu.Lock(); defer mu.Unlock(); return calls == 1 })
	e.cancelReconcile(key) // its object went away
	if !e.startReconcile(ctx, cluster(crd.PhaseDeleting, true)) {
		t.Fatal("the newer teardown did not start")
	}
	close(release[1]) // the cancelled one ends late
	waitFor(t, "first teardown to end", func() bool { mu.Lock(); defer mu.Unlock(); return ended == 1 })
	e.mu.Lock()
	marked := e.deleting[key]
	e.mu.Unlock()
	if !marked {
		t.Error("the late teardown cleared the newer teardown's deleting mark")
	}
	close(release[2])
	waitFor(t, "engine idle", func() bool { return e.idle(key) })
}
