#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
work=$(mktemp -d "${TMPDIR:-/tmp}/whistle-modules.XXXXXXXX")
trap 'chmod -R u+w "$work" && rm -rf -- "$work"' EXIT

# Before a release the pinned pb and SDK tags may not exist yet. Feed the
# checkout to Go in an isolated cache. Existing tags always use normal Go
# resolution, including the public checksum database.
stage_dependency() {
    local dir=$1 module="github.com/anaregdesign/whistle/$1" version proxy
    version=$(awk -v name="$module" '$1 == name {print $2}' server/go.mod)
    [[ "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]
    if git show-ref --verify --quiet "refs/tags/$dir/$version"; then
        return
    fi
    if [[ $(git rev-parse --is-shallow-repository) == true ]]; then
        echo "Fetch all tags before checking $dir/$version." >&2
        exit 1
    fi
    echo "Staging $dir/$version from the checkout"
    proxy="$work/proxy/$module/@v"
    mkdir -p "$proxy"
    cp -R "$dir" "$work/proxy/$module@$version"
    cp "$dir/go.mod" "$proxy/$version.mod"
    printf '%s\n' "$version" > "$proxy/list"
    printf '{"Version":"%s","Time":"%s"}\n' "$version" "$(git log -1 --format=%cI)" > "$proxy/$version.info"
    # Go excludes the nested Direct module from the common SDK checksum.
    if [[ "$dir" == sdks/go ]]; then
        (cd "$work/proxy" && zip -qDr "$proxy/$version.zip" "$module@$version" -x "$module@$version/direct/*")
    else
        (cd "$work/proxy" && zip -qDr "$proxy/$version.zip" "$module@$version")
    fi
    export GOMODCACHE="$work/cache" GOFLAGS="-modcacherw"
    export GONOSUMDB="${GONOSUMDB:+$GONOSUMDB,}$module"
    export GOPROXY="file://$work/proxy,https://proxy.golang.org,direct"
}

check_packages() {
    go vet "$@"
    go test -race -count=1 "$@"
    go build "$@"
}

for dir in pb sdks/go sdks/go/direct server examples; do
    echo "Checking standalone $dir"
    (
        cd "$dir"
        export GOWORK=off
        go mod tidy -diff
        go mod verify
        if [[ $dir == sdks/go ]]; then
            go list -m -f '{{.Path}}' all > "$work/sdk.modules"
            if grep -E '^(github\.com/anaregdesign/(whistle($|/(server|examples|sdks/go/direct))|hitch/)|cloud\.google\.com/go/auth)' "$work/sdk.modules"; then
                echo 'Unexpected dependency in the Go SDK module graph.' >&2
                exit 1
            fi
        fi
        if [[ $dir == sdks/go/direct ]]; then
            go list -m -f '{{.Path}}' all > "$work/direct.modules"
            if grep -E '^github\.com/anaregdesign/whistle($|/(server|examples))' "$work/direct.modules"; then
                echo 'Unexpected Server or examples dependency in Direct.' >&2
                exit 1
            fi
        fi
        check_packages ./...
    )
    if [[ $dir == pb || $dir == sdks/go || $dir == sdks/go/direct ]]; then
        stage_dependency "$dir"
    fi
done

echo 'Checking workspace'
export GOWORK="$PWD/go.work"
check_packages ./pb/... ./sdks/go/... ./sdks/go/direct/... ./server/... ./examples/...
