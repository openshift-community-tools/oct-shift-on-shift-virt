#!/bin/bash
# Installs OpenShift Data Foundation inside the nested cluster on its data disks
# (spec.odf; see odf.go): the Local Storage Operator turns the disks into PVs
# (LocalVolumes on their by-id paths, rendered by the orchestrator), then ODF
# and a StorageCluster (lean profile, flexible scaling) on those PVs. Re-running
# applies new disks (more LocalVolume paths, a larger device set count).
# Env: VIP DOMAIN ODF_NODES (node names) ODF_PVS (data disks) ODF_STORAGE_CLASS
#      ODF_LOCALVOLUMES ODF_STORAGECLUSTER (YAML) ODF_DEFAULT_SC (yes|no).
# Mounts: /nested/kubeconfig, /m.
. /m/lib.sh

# subscribe NS GROUP PACKAGE: Namespace, an OwnNamespace OperatorGroup and a
# Subscription to the package's default channel in redhat-operators. An
# existing Subscription is kept as it is (an admin's channel or approval).
subscribe() {
  local ns=$1 group=$2 pkg=$3 ch
  if [ -n "$($N get subscription "$pkg" -n "$ns" --ignore-not-found -o name)" ]; then
    echo "OK $pkg subscription exists (kept)"
    return 0
  fi
  poll 600 $N get packagemanifest "$pkg" -n openshift-marketplace ||
    fatal "package $pkg not offered by the cluster's catalogs (redhat-operators needs the Red Hat pull secret)"
  ch=$($N get packagemanifest "$pkg" -n openshift-marketplace -o jsonpath='{.status.defaultChannel}')
  [ -n "$ch" ] || fatal "package $pkg has no default channel"
  cat <<YAML | $N apply -f - >/dev/null
apiVersion: v1
kind: Namespace
metadata:
  name: $ns
  labels: {openshift.io/cluster-monitoring: "true"}
---
apiVersion: operators.coreos.com/v1
kind: OperatorGroup
metadata: {name: $group, namespace: $ns}
spec: {targetNamespaces: [$ns]}
---
apiVersion: operators.coreos.com/v1alpha1
kind: Subscription
metadata: {name: $pkg, namespace: $ns}
spec: {channel: "$ch", name: $pkg, source: redhat-operators, sourceNamespace: openshift-marketplace, installPlanApproval: Automatic}
YAML
  echo "OK $pkg subscribed (channel $ch)"
}

# csv_ok NS SUBSCRIPTION: the subscription's CSV has Succeeded.
csv_ok() {
  local csv
  csv=$($N get subscription "$2" -n "$1" -o jsonpath='{.status.installedCSV}')
  [ -n "$csv" ] && [ "$($N get csv "$csv" -n "$1" -o jsonpath='{.status.phase}')" = Succeeded ]
}

# 1. Local Storage Operator and the storage nodes.
subscribe openshift-local-storage local-storage local-storage-operator
poll 1200 csv_ok openshift-local-storage local-storage-operator ||
  fatal "the Local Storage Operator did not install within 20 minutes"
echo "OK Local Storage Operator installed"
for n in $ODF_NODES; do
  $N label node "$n" cluster.ocs.openshift.io/openshift-storage="" --overwrite >/dev/null ||
    fatal "cannot label node $n for ODF"
done
echo "OK storage nodes labelled: $ODF_NODES"

# 2. The LocalVolumes, then the ODF operator (its CRDs) and the StorageCluster.
printf '%s\n' "$ODF_LOCALVOLUMES" > /tmp/localvolumes.yaml
printf '%s\n' "$ODF_STORAGECLUSTER" > /tmp/storagecluster.yaml
poll 300 $N get crd localvolumes.local.storage.openshift.io || fatal "LocalVolume CRD missing"
$N apply -f /tmp/localvolumes.yaml >/dev/null || fatal "cannot apply the LocalVolumes"
pvs_ok() {
  local n
  n=$($N get pv -o jsonpath="{range .items[?(@.spec.storageClassName==\"$ODF_STORAGE_CLASS\")]}{.metadata.name}{\"\\n\"}{end}" | grep -c .)
  [ "$n" -ge "$ODF_PVS" ]
}
poll 900 pvs_ok || fatal "the data disks did not all become PVs in class $ODF_STORAGE_CLASS within 15 minutes (expected $ODF_PVS; check the LocalVolumes in openshift-local-storage)"
echo "OK $ODF_PVS data disks are PVs ($ODF_STORAGE_CLASS)"

subscribe openshift-storage openshift-storage-operatorgroup odf-operator
poll 1800 csv_ok openshift-storage odf-operator || fatal "the ODF operator did not install within 30 minutes"
echo "OK ODF operator installed"
poll 600 $N get crd storageclusters.ocs.openshift.io || fatal "StorageCluster CRD missing"

# The ODF console pages (plugin odf-console), when the operator made the plugin.
if $N get consoleplugin odf-console >/dev/null 2>&1; then
  plugins=$($N get console.operator cluster -o jsonpath='{.spec.plugins}')
  case "$plugins" in
    *'"odf-console"'*) ;;
    ''|'[]') $N patch console.operator cluster --type=merge -p '{"spec":{"plugins":["odf-console"]}}' >/dev/null ;;
    *) $N patch console.operator cluster --type=json -p '[{"op":"add","path":"/spec/plugins/-","value":"odf-console"}]' >/dev/null ;;
  esac
  echo "OK ODF console plugin enabled"
fi

$N apply -f /tmp/storagecluster.yaml >/dev/null || fatal "cannot apply the StorageCluster"
# A StorageSystem makes the cluster show up in the ODF console (older ODF
# versions only list StorageClusters through one).
if $N get crd storagesystems.odf.openshift.io >/dev/null 2>&1 &&
  [ -z "$($N get storagesystem -n openshift-storage -o name 2>/dev/null)" ]; then
  cat <<YAML | $N apply -f - >/dev/null || true
apiVersion: odf.openshift.io/v1alpha1
kind: StorageSystem
metadata: {name: ocs-storagecluster-storagesystem, namespace: openshift-storage}
spec: {kind: storagecluster.ocs.openshift.io/v1, name: ocs-storagecluster, namespace: openshift-storage}
YAML
fi
sc_ready() { [ "$($N get storagecluster ocs-storagecluster -n openshift-storage -o jsonpath='{.status.phase}')" = Ready ]; }
poll 2700 sc_ready || fatal "the StorageCluster did not become Ready within 45 minutes (phase $($N get storagecluster ocs-storagecluster -n openshift-storage -o jsonpath='{.status.phase}'); check the openshift-storage pods)"
echo "OK StorageCluster Ready"

# 3. Without the KubeVirt CSI driver there is no default class: use ODF's RBD.
if [ "${ODF_DEFAULT_SC:-no}" = yes ] &&
  [ -z "$($N get sc -o jsonpath='{range .items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")]}{.metadata.name}{end}')" ]; then
  poll 300 $N get sc ocs-storagecluster-ceph-rbd && \
    $N annotate sc ocs-storagecluster-ceph-rbd storageclass.kubernetes.io/is-default-class=true --overwrite >/dev/null &&
    echo "OK ocs-storagecluster-ceph-rbd is the default StorageClass"
fi
echo "OK ODF ready on $ODF_PVS disks"
