#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 || $# > 3 )); then
    printf 'Usage: %s SSH_TARGET PUBLIC_HTTPS_URL [GIT_REVISION]\n' "$0" >&2
    exit 2
fi

ssh_target=$1
public_url=${2%/}
revision=${3:-HEAD}
ssh_port=${SENTRYBELL_DEPLOY_PORT:-22}
server_arch=${SENTRYBELL_DEPLOY_GOARCH:-amd64}

repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
release=$(git -C "$repo" rev-parse --verify --end-of-options "$revision^{commit}")
workspace=$(mktemp -d)
trap 'rm -rf -- "$workspace"' EXIT

mkdir "$workspace/source"
# Build the selected commit even if the caller has local changes.
git -C "$repo" archive "$release" | tar -xf - -C "$workspace/source"
(
    cd "$workspace/source"
    CGO_ENABLED=0 GOOS=linux GOARCH="$server_arch" \
        go build -trimpath -ldflags '-s -w' -o "$workspace/sentrybell" ./cmd/sentrybell
)
checksum=$(shasum -a 256 "$workspace/sentrybell" | awk '{print $1}')

ssh -C -o BatchMode=yes -o StrictHostKeyChecking=yes -p "$ssh_port" -- "$ssh_target" \
    "/usr/local/bin/sentrybell-release $release $checksum" < "$workspace/sentrybell"
curl --silent --show-error --fail --max-time 10 --proto '=https' "$public_url/healthz"
