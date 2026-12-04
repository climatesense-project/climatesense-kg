# Shared RDF snapshot selection and validation for the triplestore deploy
# scripts (docker/virtuoso/deploy.sh, docker/qlever/deploy-index.sh).
# Source this file, then:
#
#   snapshot_dir=$(select_snapshot "$repo_root" "$data_dir" "$snapshot_arg") || exit 1
#   validate_snapshot "$data_dir" "$snapshot_dir"

# shellcheck shell=sh

# Resolve the snapshot run directory: an explicit argument (absolute or
# repo-root-relative) or the most recent completed run below "$data_dir/rdf".
# Prints the absolute snapshot directory.
select_snapshot() {
    repo_root=$1
    data_dir=$2
    snapshot_arg=${3:-}

    if [ -z "$snapshot_arg" ]; then
        snapshot_path=$(find "$data_dir/rdf" -mindepth 2 -maxdepth 2 -type f -name .complete -print | sort | tail -n 1)
        snapshot_path=${snapshot_path%/*}
    elif [ ! -d "$snapshot_arg" ] && [ -d "$repo_root/$snapshot_arg" ]; then
        snapshot_path="$repo_root/$snapshot_arg"
    else
        snapshot_path=$snapshot_arg
    fi

    if [ -z "$snapshot_path" ] || [ ! -d "$snapshot_path" ]; then
        echo "No completed RDF snapshot run directory found. Pass its path explicitly." >&2
        return 1
    fi

    CDPATH='' cd -- "$snapshot_path" && pwd
}

# Fail unless the snapshot run directory is complete and the data directory
# holds the catalogs and vocabularies both triplestores load into the KG.
validate_snapshot() {
    data_dir=$1
    snapshot_dir=$2

    snapshot_name=$(basename "$snapshot_dir")

    case "$snapshot_name" in
        [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]_[0-9][0-9][0-9][0-9][0-9][0-9]) ;;
        *)
            echo "Snapshot must be a run directory named YYYY-MM-DD_HHMMSS: $snapshot_dir" >&2
            return 1
            ;;
    esac

    if [ ! -f "$snapshot_dir/.complete" ]; then
        echo "Snapshot is not marked complete: $snapshot_dir/.complete" >&2
        return 1
    fi

    for artifact in "$snapshot_dir"/*.nt.gz; do
        if [ ! -s "$artifact" ]; then
            echo "Incomplete snapshot; empty file: $artifact" >&2
            return 1
        fi
    done

    for catalog in "$data_dir/organizations.ttl" "$data_dir/graphs.ttl"; do
        if [ ! -s "$catalog" ]; then
            echo "Missing or empty catalog: $catalog" >&2
            return 1
        fi
    done

    if ! find "$data_dir/vocabularies" -type f -name '*.ttl' -size +0c -print -quit | grep -q .; then
        echo "No non-empty Turtle vocabularies found in $data_dir/vocabularies" >&2
        return 1
    fi
}
