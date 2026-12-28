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
cat > sudo <<'EOF'
#!/bin/bash
readlink current >> restarts
EOF
cat > curl <<'EOF'
#!/bin/bash
if [[ -f delay ]]; then
	remaining=$(cat delay)
	if (( remaining > 0 )); then
		echo $((remaining - 1)) > delay
		exit 1
	fi
fi
if [[ -n ${GOOD:-} && $(readlink current) == "$GOOD" ]]; then
	echo ok
	exit 0
fi
[[ ${HEALTH:-ok} == ok ]] || exit 1
if [[ ${!#} == */readyz ]]; then
	echo "${BODY:-ok}"
	exit "${CURL_STATUS:-0}"
fi
echo ok
EOF
printf '#!/bin/bash\nexit 0\n' > sleep
chmod +x sudo curl sleep

# Run only the public probe loop with the same curl stub.
sed -n '/^          for path in healthz readyz; do$/,/^          done$/p' \
	"$scripts/../.github/workflows/deploy.yml" > public-probes
export SITE_URL=https://example.invalid
bash -e public-probes
BODY=unhealthy reject bash -e public-probes
CURL_STATUS=18 reject bash -e public-probes

package() {
	tar -czf archive config bin "$@"
	SSH_ORIGINAL_COMMAND=$(sha256sum archive | cut -d' ' -f1)
	export SSH_ORIGINAL_COMMAND
}
package
reject bash receive < /dev/null
[[ $(readlink releases/current) == initial ]]
echo 20 > releases/delay
sha256sum bin/sheaflive-web | cut -d' ' -f1 > migrations.sha256
package migrations.sha256
bash receive < archive
active=$(readlink releases/current)
[[ $active != initial && $(cat releases/current/sha256) == "$SSH_ORIGINAL_COMMAND" ]]
export GOOD="$active"
for result in BODY=unhealthy CURL_STATUS=18; do
	reject env "$result" bash receive < archive
	[[ $(readlink releases/current) == "$active" ]]
done
export HEALTH=failed
if bash receive < archive 2>log; then exit 1; fi
grep -q 'verified readiness' log
[[ $(readlink releases/current) == "$active" && $(wc -l < releases/restarts) -eq 7 ]]
unset GOOD
if bash receive < archive 2>log; then exit 1; fi
grep -q 'Rollback failed' log
for kind in changed missing; do
	if [[ $kind == changed ]]; then
		echo changed | sha256sum | cut -d' ' -f1 > migrations.sha256
		package migrations.sha256
	else
		package
	fi
	before=$(readlink releases/current)
	reject bash receive < archive
	[[ $(readlink releases/current) != "$before" ]]
done
