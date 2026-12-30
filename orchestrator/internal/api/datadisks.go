package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/OOsemka/oct-shift-on-shift-virt/orchestrator/internal/crd"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/retry"
)

// addDataDisks: POST /api/v1/clusters/{name}/data-disks. Adds data disks to
// a Ready cluster: one new spec.dataDisks entry, then phase AddDataDisks puts
// them into the node VMs and restarts the nodes that get disks (rolling unless
// asked otherwise), and the cluster returns to Ready with DataDisksReady.
// Same request discipline as enableStorage: spec first, then the phase, with
// the day-2 pending marker against two concurrent requests.
func (s *Server) addDataDisks(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req crd.AddDataDisksRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	obj, err := s.findCluster(r, name)
	if err != nil {
		s.writeError(w, http.StatusNotFound, "cluster not found")
		return
	}
	nc, err := toNestedCluster(obj)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if why := nc.AddDataDisksRefusal(req); why != "" {
		code := http.StatusBadRequest
		if nc.Status.Phase != crd.PhaseReady {
			code = http.StatusConflict
		}
		s.writeError(w, code, why)
		return
	}
	if nc.Day2Pending(time.Now()) {
		s.writeError(w, http.StatusConflict, errDay2Busy.Error())
		return
	}
	if sc := req.StorageClassName; sc != "" && !req.Retry {
		if _, err := s.client.Clientset.StorageV1().StorageClasses().Get(r.Context(), sc, metav1.GetOptions{}); err != nil {
			if apierrors.IsNotFound(err) {
				s.writeError(w, http.StatusBadRequest, fmt.Sprintf("host StorageClass %q does not exist", sc))
				return
			}
			s.writeError(w, http.StatusInternalServerError, "checking the host StorageClass: "+err.Error())
			return
		}
	}

	ns := obj.GetNamespace()
	res := s.client.DynamicClient.Resource(nestedClusterGVR).Namespace(ns)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur, gerr := res.Get(r.Context(), name, metav1.GetOptions{})
		if gerr != nil {
			return gerr
		}
		c, cerr := toNestedCluster(cur)
		if cerr != nil {
			return cerr
		}
		if c.Status.Phase != crd.PhaseReady || c.Day2Pending(time.Now()) {
			return errDay2Busy
		}
		if why := c.AddDataDisksRefusal(req); why != "" {
			return errors.New(why)
		}
		c.ApplyAddDataDisks(req)
		specMap, merr := toMap(c.Spec)
		if merr != nil {
			return merr
		}
		cur.Object["spec"] = specMap
		ann := cur.GetAnnotations()
		if ann == nil {
			ann = map[string]string{}
		}
		mode := crd.RestartRolling
		if req.RestartMode == crd.RestartSimultaneous {
			mode = crd.RestartSimultaneous
		}
		ann[crd.AnnotationRestartMode] = mode
		ann[crd.AnnotationDay2Pending] = time.Now().UTC().Format(time.RFC3339)
		cur.SetAnnotations(ann)
		_, uerr := res.Update(r.Context(), cur, metav1.UpdateOptions{})
		return uerr
	}); errors.Is(err, errDay2Busy) {
		s.writeError(w, http.StatusConflict, err.Error())
		return
	} else if err != nil {
		s.writeError(w, http.StatusBadRequest, "could not update the cluster spec: "+err.Error())
		return
	}
	roles := nc.Spec.RolesOf(req.Set())
	msg := fmt.Sprintf("Adding data disks: %d x %d GiB on the %s nodes", req.Count, req.SizeGi, strings.Join(roles, ", "))
	if req.Retry {
		msg = "Attaching the data disks again (the nodes still without them restart)"
	}
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur, gerr := res.Get(r.Context(), name, metav1.GetOptions{})
		if gerr != nil {
			return gerr
		}
		if p, _, _ := unstructured.NestedString(cur.Object, "status", "phase"); p != string(crd.PhaseReady) {
			return errDay2Busy
		}
		_ = unstructured.SetNestedField(cur.Object, string(crd.PhaseAddDataDisks), "status", "phase")
		_ = unstructured.SetNestedField(cur.Object, msg, "status", "message")
		_, uerr := res.UpdateStatus(r.Context(), cur, metav1.UpdateOptions{})
		return uerr
	}); errors.Is(err, errDay2Busy) {
		s.writeError(w, http.StatusConflict, err.Error())
		return
	} else if err != nil {
		s.writeError(w, http.StatusInternalServerError, "could not start: "+err.Error())
		return
	}
	s.logger.Info("data disks requested", "cluster", name, "count", req.Count, "sizeGi", req.SizeGi, "roles", strings.Join(roles, ","))
	s.writeJSON(w, http.StatusAccepted, map[string]string{"status": msg})
}

// enableODF: POST /api/v1/clusters/{name}/enable-odf. Installs OpenShift Data
// Foundation on the existing data disks of a Ready cluster: spec.odf.enabled,
// then phase EnableODF (the ConfigureODF step), back to Ready with ODFReady.
func (s *Server) enableODF(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	obj, err := s.findCluster(r, name)
	if err != nil {
		s.writeError(w, http.StatusNotFound, "cluster not found")
		return
	}
	nc, err := toNestedCluster(obj)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if why := nc.EnableODFRefusal(); why != "" {
		code := http.StatusBadRequest
		if nc.Status.Phase != crd.PhaseReady {
			code = http.StatusConflict
		}
		s.writeError(w, code, why)
		return
	}
	if nc.Day2Pending(time.Now()) {
		s.writeError(w, http.StatusConflict, errDay2Busy.Error())
		return
	}
	res := s.client.DynamicClient.Resource(nestedClusterGVR).Namespace(obj.GetNamespace())
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur, gerr := res.Get(r.Context(), name, metav1.GetOptions{})
		if gerr != nil {
			return gerr
		}
		c, cerr := toNestedCluster(cur)
		if cerr != nil {
			return cerr
		}
		if c.Status.Phase != crd.PhaseReady || c.Day2Pending(time.Now()) {
			return errDay2Busy
		}
		if err := unstructured.SetNestedField(cur.Object, true, "spec", "odf", "enabled"); err != nil {
			return err
		}
		ann := cur.GetAnnotations()
		if ann == nil {
			ann = map[string]string{}
		}
		ann[crd.AnnotationDay2Pending] = time.Now().UTC().Format(time.RFC3339)
		cur.SetAnnotations(ann)
		_, uerr := res.Update(r.Context(), cur, metav1.UpdateOptions{})
		return uerr
	}); errors.Is(err, errDay2Busy) {
		s.writeError(w, http.StatusConflict, err.Error())
		return
	} else if err != nil {
		s.writeError(w, http.StatusInternalServerError, "could not update the cluster spec: "+err.Error())
		return
	}
	msg := fmt.Sprintf("Installing OpenShift Data Foundation on the data disks of %d nodes", nc.Spec.ODFNodeCount())
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur, gerr := res.Get(r.Context(), name, metav1.GetOptions{})
		if gerr != nil {
			return gerr
		}
		if p, _, _ := unstructured.NestedString(cur.Object, "status", "phase"); p != string(crd.PhaseReady) {
			return errDay2Busy
		}
		_ = unstructured.SetNestedField(cur.Object, string(crd.PhaseEnableODF), "status", "phase")
		_ = unstructured.SetNestedField(cur.Object, msg, "status", "message")
		_, uerr := res.UpdateStatus(r.Context(), cur, metav1.UpdateOptions{})
		return uerr
	}); errors.Is(err, errDay2Busy) {
		s.writeError(w, http.StatusConflict, err.Error())
		return
	} else if err != nil {
		s.writeError(w, http.StatusInternalServerError, "could not start: "+err.Error())
		return
	}
	s.logger.Info("ODF requested", "cluster", name)
	s.writeJSON(w, http.StatusAccepted, map[string]string{"status": msg})
}
