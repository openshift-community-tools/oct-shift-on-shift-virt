#!/bin/bash
# Installs OpenShift Virtualization inside the nested cluster and makes the
# kubevirt-csi class usable by CDI (findings F21/F23 in the storage plan).
# Env: VIP DOMAIN INFRA_VSC(optional) NESTED_CPS(JSON claimPropertySets). Mounts: /nested/kubeconfig, /m.
. /m/lib.sh

# Created once, with the defaults (channel stable, Automatic approval). A
# re-run keeps an existing Subscription as it is: `oc apply` reset its channel
# and installPlanApproval, so an admin's Manual approval was undone and a
# held-back upgrade installed.
sub=$($N get subscription kubevirt-hyperconverged -n openshift-cnv --ignore-not-found -o name) ||
  fatal "cannot read the OpenShift Virtualization subscription"
if [ -n "$sub" ]; then
  echo "OK OpenShift Virtualization subscription exists (channel and approval kept)"
else
  $N apply -f /m/cnv.yaml >/dev/null
  echo "OK OpenShift Virtualization subscription created"
fi

csv_ok() {
  local csv
  csv=$($N get subscription kubevirt-hyperconverged -n openshift-cnv -o jsonpath='{.status.installedCSV}')
  [ -n "$csv" ] && [ "$($N get csv "$csv" -n openshift-cnv -o jsonpath='{.status.phase}')" = Succeeded ]
}
poll 1800 csv_ok || fatal "the OpenShift Virtualization operator did not install within 30 minutes (check Subscription kubevirt-hyperconverged in openshift-cnv)"
echo "OK operator installed"

poll 300 $N get crd hyperconvergeds.hco.kubevirt.io || fatal "HyperConverged CRD missing"
cat <<YAML | $N apply -f - >/dev/null
apiVersion: hco.kubevirt.io/v1beta1
kind: HyperConverged
metadata: {name: kubevirt-hyperconverged, namespace: openshift-cnv}
spec: {}
YAML
hco_ok() { [ "$($N get hyperconverged kubevirt-hyperconverged -n openshift-cnv -o jsonpath='{.status.conditions[?(@.type=="Available")].status}')" = True ]; }
poll 1800 hco_ok || fatal "HyperConverged did not become Available within 30 minutes"
echo "OK HyperConverged available"

# CDI ships no profile defaults for csi.kubevirt.io (upstream CDI#4323).
poll 300 $N get storageprofile kubevirt-csi || fatal "StorageProfile kubevirt-csi never appeared"
# NESTED_CPS comes from the host profile of the infra class (finding F25):
# RWX Block only when the host class supports it, RWO always. Set once: a
# re-run keeps claimPropertySets that are there (an admin may have changed
# them), and likewise the default virtualization class annotation (an admin
# may have set it to false to make another class the default).
cps=$($N get storageprofile kubevirt-csi -o jsonpath='{.spec.claimPropertySets}') || fatal "cannot read StorageProfile kubevirt-csi"
if [ -z "$cps" ]; then
  patch=$(python3 -c 'import json,os
spec={"claimPropertySets": json.loads(os.environ["NESTED_CPS"])}
if not os.environ.get("INFRA_VSC"): spec["cloneStrategy"]="copy"
print(json.dumps({"spec": spec}))')
  $N patch storageprofile kubevirt-csi --type=merge -p "$patch" >/dev/null
  echo "OK StorageProfile kubevirt-csi set to $NESTED_CPS"
else
  echo "OK StorageProfile kubevirt-csi keeps its claimPropertySets"
fi
virt=$($N get storageclass kubevirt-csi -o jsonpath='{.metadata.annotations.storageclass\.kubevirt\.io/is-default-virt-class}') ||
  fatal "cannot read StorageClass kubevirt-csi"
if [ -z "$virt" ]; then
  $N annotate storageclass kubevirt-csi storageclass.kubevirt.io/is-default-virt-class=true >/dev/null
  echo "OK kubevirt-csi is the default virtualization class"
fi
# OpenShift Virtualization installs without hardware virtualization but its VMs
# cannot start, so VirtualizationReady waits for /dev/kvm on a nested node
# (virt-handler advertises devices.kubevirt.io/kvm once it runs). Without it
# the host did not pass svm/vmx through: clusters created before the VM spec
# asked for them, or a host with nested virtualization off in kvm_amd/kvm_intel.
kvm_nodes() { $N get nodes -o jsonpath='{range .items[*]}{.status.allocatable.devices\.kubevirt\.io/kvm}{"\n"}{end}' | grep -c -v -E '^0?$'; }
kvm_ok() { [ "$(kvm_nodes)" -gt 0 ]; }
poll 600 kvm_ok || fatal "OpenShift Virtualization is installed but no nested node offers /dev/kvm, so VMs cannot start. The nested VMs need the host CPU's svm/vmx flag (spec.domain.cpu.features) and nested virtualization enabled on the host's KVM module"
echo "OK /dev/kvm on $(kvm_nodes) nested node(s)"
echo "VIRT_OK"
