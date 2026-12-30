#!/usr/bin/env bash
# Small steps for the throwaway cluster. Usage: cluster.sh <step> [arguments]
set -euo pipefail
K="kubectl -n agristack"
API=commons-services-master-data-api

hosts() { # cluster services reachable by name from the runner
  sudo ip route replace 10.96.0.0/16 via "$(docker inspect -f '{{.NetworkSettings.Networks.kind.IPAddress}}' kind-control-plane)"
  sudo sed -i '/ # check$/d' /etc/hosts
  $K get svc -o jsonpath='{range .items[*]}{.spec.clusterIP}{" "}{.metadata.name}{"\n"}{end}' | grep -v '^None' | sed 's/$/ # check/' | sudo tee -a /etc/hosts >/dev/null
}
api() { # api <image>: run this image and wait until it answers
  $K set image deployment/$API master-data-api="$1"
  $K scale deployment/$API --replicas=1
  $K rollout status deployment/$API --timeout=300s
  python3 check/stack.py ready
}
again() { $K rollout restart deployment/$API; $K rollout status deployment/$API --timeout=300s; python3 check/stack.py ready; }
stop() { $K scale deployment/$API --replicas=0; $K wait --for=delete pod -l app.kubernetes.io/component=master-data-api --timeout=120s || true; }
mode() { $K set env deployment/$API MASTER_DATA_API_CATALOGUE_APPROVAL_MODE="$1"; $K rollout status deployment/$API --timeout=300s; python3 check/stack.py ready; }
psql() { $K exec -i commons-postgresql-0 -- env PGPASSWORD="$PG_PASSWORD" psql -U postgres -v ON_ERROR_STOP=1 "$@"; }
load() { # the 1.2.0 loader with our pack
  PGHOST=commons-postgresql PGUSER=postgres PGPASSWORD="$PG_PASSWORD" python3 upstream/docker/db-seed/load_geo_pack.py \
    --pack data/packs/ETH-OAN --load "$1" --domains agriculture
}
"$@"
