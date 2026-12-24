#!/usr/bin/env bash
set -euo pipefail
scripts=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
git init -q
git -c user.name=test -c user.email=test@example.org commit -qm initial --allow-empty
git update-ref refs/remotes/origin/main HEAD
export GITHUB_SHA=$(git rev-parse HEAD)
export BETA_RUN='' PRODUCTION_QUALIFIED=false GITHUB_REPOSITORY=test/test
export PATH="$tmp:$PATH"
printf '#!/bin/bash\ncat run.json\n' > gh
chmod +x gh

plan() {
	git tag -f "$1" >/dev/null
	GITHUB_REF="refs/tags/$1" bash "$scripts/release-plan.sh"
}
reject() {
	if "$@" >/dev/null 2>&1; then
		echo "Unexpected success: $*" >&2
		exit 1
	fi
}

plan v1.0.0-alpha.1 | grep -qx stage=alpha
plan v1.0.0-beta.1 | grep -qx target=development
reject plan v1.0.0-rc.1
reject plan v1.0.0
cat > run.json <<JSON
{"path":".github/workflows/deploy.yml","event":"workflow_dispatch","head_sha":"$GITHUB_SHA","head_branch":"v1.0.0-beta.1","conclusion":"success"}
JSON
BETA_RUN=12
reject plan v1.0.0
PRODUCTION_QUALIFIED=true
plan v1.0.0 | grep -qx target=production
reject plan v1.0.1
sed 's/success/failure/' run.json > failed
mv failed run.json
reject plan v1.0.0
git update-ref -d refs/remotes/origin/main
reject plan v1.0.0-beta.2

# Exercise the forced command in a disposable directory without systemd.
sed 's|^cd /opt/sheaflive/releases$|cd releases|' "$scripts/receive-release.sh" > receive
if [[ $OSTYPE == darwin* ]]; then
	ln -s "$(command -v gmv)" mv
	ln -s /usr/bin/true flock
fi
mkdir -p releases/initial bin config/sources
ln -s initial releases/current
touch bin/sheaflive-{web,ingest} config/genres.yaml
chmod +x bin/*
tar -czf archive config bin
printf '#!/bin/bash\necho restart >> restarts\n' > sudo
printf '#!/bin/bash\necho "${HEALTH:-ok}"\n' > curl
printf '#!/bin/bash\nexit 0\n' > sleep
chmod +x sudo curl sleep
export SSH_ORIGINAL_COMMAND=$(sha256sum archive | cut -d' ' -f1)
reject bash receive < /dev/null
[[ $(readlink releases/current) == initial ]]
bash receive < archive
active=$(readlink releases/current)
[[ $active != initial && $(cat releases/current/sha256) == "$SSH_ORIGINAL_COMMAND" ]]
export HEALTH=failed
reject bash receive < archive
[[ $(readlink releases/current) == "$active" && $(wc -l < releases/restarts) -eq 3 ]]
