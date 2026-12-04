#!/bin/sh

set -eu

repo_root=$(CDPATH='' cd -- "$(dirname "$0")/../.." && pwd)
data_dir="$repo_root/data"
compose_file="$repo_root/docker/docker-compose.yml"
qlever_compose_file="$repo_root/docker/docker-compose.qlever.yml"
template="$repo_root/docker/qlever/Qleverfile"
snapshot_path=${1:-}

# shellcheck source=ops/lib/snapshot.sh
. "$repo_root/ops/lib/snapshot.sh"

snapshot_dir=$(select_snapshot "$repo_root" "$data_dir" "$snapshot_path") || exit 1
validate_snapshot "$data_dir" "$snapshot_dir"
snapshot_name=$(basename "$snapshot_dir")
snapshot_id=$snapshot_name

case "$snapshot_dir/" in
    "$data_dir"/*) snapshot_relative=${snapshot_dir#"$data_dir"/} ;;
    *)
        echo "Snapshot must be stored below $data_dir" >&2
        exit 1
        ;;
esac

temporary_dir=$(mktemp -d "${TMPDIR:-/tmp}/climatesense-qlever.XXXXXX")
trap 'rm -rf "$temporary_dir"' EXIT HUP INT TERM

container_snapshot_dir="../source/$snapshot_relative"

graph_base_uri="http://data.climatesense-project.eu/graph/"
snapshot_input_json=
for artifact in "$snapshot_dir"/*.nt.gz; do
    graph=$(basename "$artifact" .nt.gz)
    snapshot_input_json="$snapshot_input_json{ \"cmd\": \"gunzip -c {}\", \"format\": \"nt\", \"graph\": \"${graph_base_uri}${graph}\", \"for-each\": \"\${data:SNAPSHOT_DIRECTORY}/${graph}.nt.gz\", \"parallel\": \"true\" }, "
done

sed \
    -e "s|__SNAPSHOT_DIRECTORY__|$container_snapshot_dir|g" \
    -e "s|__SNAPSHOT_INPUT_JSON__|$snapshot_input_json|g" \
    "$template" >"$temporary_dir/Qleverfile"

compose() {
    docker compose -f "$compose_file" -f "$qlever_compose_file" "$@"
}

volume_admin() {
    compose run --rm --no-deps qlever-volume-admin sh -eu -c "$1"
}

wait_for_qlever() {
    attempts=0
    while [ "$attempts" -lt 30 ]; do
        if compose exec -T qlever curl -fsS -G \
            -H 'Accept: application/sparql-results+json' \
            --data-urlencode 'query=ASK { ?s ?p ?o }' \
            http://localhost:7019 >/dev/null 2>&1; then
            return 0
        fi
        attempts=$((attempts + 1))
        sleep 2
    done
    return 1
}

echo "Building QLever index from snapshot $snapshot_id"
QLEVER_FORCE_REBUILD=1 QLEVER_DEPLOY_QLEVERFILE="$temporary_dir/Qleverfile" \
    compose run --rm qlever-index
compose stop qlever >/dev/null 2>&1 || true

compose up -d --force-recreate qlever
if wait_for_qlever; then
    echo "QLever is serving snapshot $snapshot_id"
    exit 0
fi

echo "QLever did not become ready; restoring the previous index" >&2
compose logs --tail 100 qlever >&2 || true
compose stop qlever >/dev/null 2>&1 || true

if ! volume_admin '
    test -d /data/index-previous
    rm -rf /data/index-failed
    mv /data/index-current /data/index-failed
    mv /data/index-previous /data/index-current
    rm -rf /data/index-failed
'; then
    echo "No previous index is available for rollback." >&2
    exit 1
fi

compose up -d --force-recreate qlever
if wait_for_qlever; then
    echo "Previous QLever index restored." >&2
else
    echo "Rollback completed, but QLever still did not become ready." >&2
    compose logs --tail 100 qlever >&2 || true
fi
exit 1
