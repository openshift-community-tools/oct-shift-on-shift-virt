#!/usr/bin/env bash
# Uninstall Shift-on-Shift Virt from the current oc context (cluster-admin).
#
#   hack/uninstall.sh                 show what would be deleted; changes nothing
#   hack/uninstall.sh --yes           delete it
#   hack/uninstall.sh --yes --timeout 3600
#                                     wait up to 3600 s (default 1800) for the
#                                     nested clusters to be torn down
#
# The order matters (docs/uninstall.md):
#  1. Disable the console plugin, so nobody creates a nested cluster from the
#     console while the others are torn down.
#  2. Delete every NestedCluster and wait until the orchestrator has torn each
#     one down (finalizer sos.octools.io/cleanup), repeating the delete on
#     every check (a cluster created meanwhile is deleted too), then stop the
#     orchestrator.
#  3. Delete the CRDs.
#  4. Delete the cluster-scoped RBAC, bindings first.
#  5. Delete the ConsolePlugin.
#  6. Delete the namespace.
# Deleting the namespace first leaves the nested clusters' VMs, namespaces and
# bindings behind, and leaves cluster-wide bindings to a ServiceAccount that
# anyone allowed to create the namespace again would inherit.
#
# Objects are selected by exact name or by the per-cluster label, never by a
# name prefix. Re-running is safe: whatever is already gone is skipped.
set -euo pipefail

OC=${OC:-oc}
NS=oct-shift-on-shift-virt
PLUGIN=oct-shift-on-shift-virt
ORCHESTRATOR=sos-orchestrator
FINALIZER=sos.octools.io/cleanup
# Every per-cluster object the orchestrator creates carries this label
# (k8s.NamespaceOwnerLabel): anyuid and CSI pv-reader bindings, the cUDN, the
# cluster namespace.
CLUSTER_LABEL=oct-shift-on-shift-virt/cluster
CRDS="nestedclusters.octools.io ippools.octools.io"
# deploy/install.yaml, and the supplemental pair older orchestrators created.
BINDINGS="oct-shift-on-shift-virt-orchestrator sos-orchestrator-supplemental-v1 sos-orchestrator-supplemental-v2"
# The same three, plus the ClusterRole shared by the nested-storage bindings.
ROLES="oct-shift-on-shift-virt-orchestrator sos-orchestrator-supplemental-v1 sos-orchestrator-supplemental-v2 oct-sos-kubevirt-csi-pv-reader"
TIMEOUT=1800
POLL=${SOS_UNINSTALL_POLL:-15}
YES=0

usage() { sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'; }
die() { echo "error: $*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --yes) YES=1 ;;
    --timeout) [ $# -ge 2 ] || die "--timeout needs a number of seconds"; TIMEOUT=$2; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; die "unknown argument: $1" ;;
  esac
  shift
done
case "$TIMEOUT" in ''|*[!0-9]*) die "--timeout needs a number of seconds" ;; esac

step() { echo; echo "== $*"; }
# act CMD...: run a change, or only print it without --yes.
act() {
  if [ "$YES" = 1 ]; then
    echo "+ $OC $*"
    "$OC" "$@"
  else
    echo "would run: $OC $*"
  fi
}
# del KIND NAME...: delete the cluster-scoped objects that exist, by exact name.
del() {
  local kind=$1 name obj
  shift
  for name in "$@"; do
    obj=$("$OC" get "$kind" "$name" --ignore-not-found -o name)
    if [ -n "$obj" ]; then act delete "$obj"; else echo "  $kind/$name: not found"; fi
  done
}

"$OC" auth can-i '*' '*' --all-namespaces >/dev/null 2>&1 || die "needs a logged-in cluster-admin"
[ "$YES" = 1 ] || echo "Dry run: nothing is changed. Re-run with --yes to uninstall."

# Read-only first: the nested clusters, and whether the orchestrator that
# tears them down is running. Without it nothing is changed.
list_clusters() {
  "$OC" get nestedclusters.octools.io -A \
    -o jsonpath='{range .items[*]}{.metadata.namespace}{"/"}{.metadata.name}{" "}{.spec.namespace}{" "}{.spec.clusterName}{"\n"}{end}'
}
need_orchestrator() {
  local ready msg
  ready=$("$OC" -n "$NS" get deployment "$ORCHESTRATOR" --ignore-not-found -o jsonpath='{.status.readyReplicas}')
  if [ "${ready:-0}" -lt 1 ]; then
    msg="the $ORCHESTRATOR Deployment in $NS is not running, so the NestedClusters' cleanup would never finish. Start it ($OC -n $NS rollout status deployment/$ORCHESTRATOR) and re-run."
    [ "$YES" = 1 ] && die "$msg"
    echo "  note: $msg"
  fi
}
have_crd=""
list=""
if [ -n "$("$OC" get crd nestedclusters.octools.io --ignore-not-found -o name)" ]; then
  have_crd=1
  list=$(list_clusters)
  [ -z "$list" ] || need_orchestrator
fi

step "1/6 Disable the console plugin (no new nested clusters from the console)"
index_of() {
  local want=$1 i=0 p
  shift
  for p in "$@"; do
    [ "$p" = "$want" ] && { echo "$i"; return; }
    i=$((i + 1))
  done
}
plugins=$("$OC" get consoles.operator.openshift.io cluster -o jsonpath='{.spec.plugins[*]}')
# shellcheck disable=SC2086
idx=$(index_of "$PLUGIN" $plugins)
if [ -z "$idx" ]; then
  echo "  $PLUGIN is not enabled"
elif [ "$YES" = 1 ]; then
  # JSON patch with a test: fails instead of removing the wrong entry if
  # spec.plugins changed in between (re-run in that case).
  while [ -n "$idx" ]; do
    act patch consoles.operator.openshift.io cluster --type=json \
      -p "[{\"op\":\"test\",\"path\":\"/spec/plugins/$idx\",\"value\":\"$PLUGIN\"},{\"op\":\"remove\",\"path\":\"/spec/plugins/$idx\"}]"
    plugins=$("$OC" get consoles.operator.openshift.io cluster -o jsonpath='{.spec.plugins[*]}')
    # shellcheck disable=SC2086
    idx=$(index_of "$PLUGIN" $plugins)
  done
else
  echo "would remove $PLUGIN from consoles.operator.openshift.io/cluster spec.plugins (entry $idx)"
fi

step "2/6 NestedClusters (each is torn down by the orchestrator: finalizer $FINALIZER)"
cluster_namespaces=""
if [ -z "$have_crd" ]; then
  echo "  CRD nestedclusters.octools.io not found: nothing to tear down"
else
  # Again: one may have been created before the plugin was disabled.
  if [ "$YES" = 1 ]; then
    list=$(list_clusters)
    [ -z "$list" ] || need_orchestrator
  fi
  if [ -z "$list" ]; then
    echo "  no NestedClusters"
  else
    while read -r cr clusterns clustername; do
      # Teardown deletes the cluster namespace only if Shift-on-Shift created
      # it for this cluster (label $CLUSTER_LABEL=<spec.clusterName>).
      if ! ns_owner=$("$OC" get namespace "${clusterns:-?}" --ignore-not-found \
        -o jsonpath="{.metadata.name}{\" \"}{.metadata.labels.$CLUSTER_LABEL}"); then
        echo "  nestedcluster $cr (VMs in namespace ${clusterns:-?}; could not check the namespace)"
      elif [ -z "$ns_owner" ]; then
        echo "  nestedcluster $cr (namespace ${clusterns:-?} is already gone)"
      elif [ -n "$clustername" ] && [ "${ns_owner#* }" = "$clustername" ]; then
        echo "  nestedcluster $cr (VMs in namespace $clusterns, which is deleted with it)"
      else
        echo "  nestedcluster $cr (VMs in namespace $clusterns, which Shift-on-Shift did not create: the namespace is kept)"
      fi
      cluster_namespaces="$cluster_namespaces $clusterns"
    done <<<"$list"
    act delete nestedclusters.octools.io --all -A --wait=false
    if [ "$YES" = 1 ]; then
      start=$(date +%s)
      while :; do
        elapsed=$(( $(date +%s) - start ))
        if left=$("$OC" get nestedclusters.octools.io -A \
          -o jsonpath='{range .items[*]}{.metadata.namespace}{"/"}{.metadata.name}{"  phase="}{.status.phase}{"  "}{.status.message}{"\n"}{end}'); then
          [ -z "$left" ] && { echo "  all NestedClusters are gone"; break; }
        else
          left="(could not list NestedClusters; retrying)"
        fi
        if [ "$elapsed" -ge "$TIMEOUT" ]; then
          echo "$left" | sed 's/^/    /'
          die "NestedClusters still present after ${TIMEOUT}s. Check '$OC -n $NS logs deployment/$ORCHESTRATOR', then re-run (optionally with a longer --timeout). Do not remove the finalizer by hand: that leaves the nested cluster's VMs, namespace and cluster-wide bindings behind."
        fi
        echo "  ${elapsed}s, still tearing down:"
        echo "$left" | sed 's/^/    /'
        sleep "$POLL"
        # A NestedCluster created meanwhile (through the API or oc) would
        # otherwise keep the CRD from being deleted.
        act delete nestedclusters.octools.io --all -A --wait=false >/dev/null || true
      done
    else
      echo "  then wait up to ${TIMEOUT}s for them to be gone, deleting again on every check"
    fi
  fi
fi
# Nothing may recreate objects while the rest is removed.
if [ -n "$("$OC" -n "$NS" get deployment "$ORCHESTRATOR" --ignore-not-found -o name)" ]; then
  act -n "$NS" scale "deployment/$ORCHESTRATOR" --replicas=0
fi

step "3/6 CRDs"
# shellcheck disable=SC2086
del crd $CRDS

step "4/6 Cluster-scoped RBAC"
# Static and supplemental bindings first: this cuts the orchestrator off.
# shellcheck disable=SC2086
del clusterrolebinding $BINDINGS
# Per-cluster bindings (anyuid, CSI pv-reader) that a teardown left behind.
per_cluster=$("$OC" get clusterrolebindings -l "$CLUSTER_LABEL" -o name)
if [ -z "$per_cluster" ]; then
  echo "  no per-cluster bindings (label $CLUSTER_LABEL)"
else
  for obj in $per_cluster; do act delete "$obj"; done
fi
# shellcheck disable=SC2086
del clusterrole $ROLES

step "5/6 ConsolePlugin"
del consoleplugin "$PLUGIN"

step "6/6 Namespace"
del namespace "$NS"

if [ "$YES" != 1 ]; then
  echo
  echo "Dry run only. Re-run with --yes to uninstall."
  exit 0
fi

step "Left over (not deleted; see docs/uninstall.md)"
leftover=0
for kind in clusteruserdefinednetworks.k8s.ovn.org namespaces; do
  objs=$("$OC" get "$kind" -l "$CLUSTER_LABEL" -o name 2>/dev/null || true)
  for obj in $objs; do echo "  $obj"; leftover=1; done
done
vscs=$("$OC" get volumesnapshotcontents.snapshot.storage.k8s.io \
  -o jsonpath='{range .items[?(@.spec.deletionPolicy=="Retain")]}{.metadata.name}{" "}{.spec.volumeSnapshotRef.namespace}{"\n"}{end}' 2>/dev/null || true)
while read -r name ns; do
  [ -n "$name" ] || continue
  case " $NS $cluster_namespaces " in
    *" $ns "*) echo "  volumesnapshotcontent/$name (Retain; its snapshot was in $ns)"; leftover=1 ;;
  esac
done <<<"$vscs"
[ "$leftover" = 1 ] || echo "  nothing"
echo
echo "Shift-on-Shift Virt is uninstalled."
