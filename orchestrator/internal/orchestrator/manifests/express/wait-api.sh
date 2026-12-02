#!/bin/bash
# Express: wait until a cloned cluster's API and operators are healthy.
# Runs with the master's admin kubeconfig (the clone's is created by Sanitize).
# lib.sh exits if the API is not up yet, so poll /readyz first with the same
# kubeconfig setup (cUDN address of the bastion, TLS verified as api.<domain>).
export HOME=/tmp
K=/tmp/wait.kubeconfig; install -m 600 /nested/kubeconfig "$K"
CL=$(oc --kubeconfig "$K" config view -o jsonpath='{.clusters[0].name}')
oc --kubeconfig "$K" config set-cluster "$CL" --server="https://${VIP}:6443" >/dev/null
oc --kubeconfig "$K" config set "clusters.${CL}.tls-server-name" "api.${DOMAIN}" >/dev/null
end=$((SECONDS + 900))
until oc --kubeconfig "$K" get --raw /readyz >/dev/null 2>&1; do
  [ $SECONDS -ge $end ] && { echo "FATAL: the cloned API did not answer within 15 minutes"; exit 1; }
  sleep 5
done
echo "OK cloned API answering"
source /m/lib.sh

source /m/csr.sh
NODES=$($N get nodes -o jsonpath='{.items[*].metadata.name}')
settled() {
  approve_csrs
  local bad total
  total=$($N get co --no-headers 2>/dev/null | wc -l)
  bad=$($N get co --no-headers 2>/dev/null | awk '$3!="True"||$5!="False"' | wc -l)
  [ "$total" -gt 20 ] && [ "$bad" -eq 0 ]
}
poll 1200 settled || fatal "cluster operators of the clone did not become available within 20 minutes"
# The nodes keep asking for certificates for a few minutes after boot; wait
# until the API server can reach every kubelet (client and serving
# certificates in place) before anything else changes the cluster.
# 30 minutes: on a clone of an older master the API server rejects every
# kubelet's serving certificate ("certificate signed by unknown authority")
# with no request left to approve, until the cluster has caught up by itself.
# With a 9-day-old master that took about 17 minutes, past the 15 allowed
# before.
kubelets_ok() {
  approve_csrs
  local n
  for n in $NODES; do [ "$($N get --raw "/api/v1/nodes/$n/proxy/healthz" 2>/dev/null)" = ok ] || return 1; done
}
poll 1800 kubelets_ok || fatal "the kubelets of the clone did not get working certificates within 30 minutes"
echo "OK all kubelets reachable"
# Refresh master: keep approving for a while so the certificate rotations
# that follow the first ones finish before the snapshots are taken.
if [ "${SETTLE_SECONDS:-0}" -gt 0 ]; then
  end=$((SECONDS + SETTLE_SECONDS))
  while [ $SECONDS -lt $end ]; do approve_csrs; sleep 15; done
  poll 600 kubelets_ok || fatal "kubelets unhealthy after settling"
  poll 600 settled || fatal "operators unhealthy after settling"
  echo "OK settled"
fi
$N get nodes --no-headers | awk '{print "node", $1, $2}'
echo CLONE_API_READY
