#!/usr/bin/env bash
set -euo pipefail

number='(0|[1-9][0-9]*)'
if [[ ! $GITHUB_REF =~ ^refs/tags/(v$number\.$number\.$number)(-(alpha|beta)\.$number)?$ ]]; then
	echo "Select a release tag such as v1.2.3-beta.1 or v1.2.3" >&2
	exit 1
fi
version=${BASH_REMATCH[1]}
stage=${BASH_REMATCH[6]}
[[ $(git rev-parse "$GITHUB_REF^{commit}") == "$GITHUB_SHA" ]]
git merge-base --is-ancestor "$GITHUB_SHA" origin/main

if [[ -n $stage ]]; then
	[[ -z $BETA_RUN ]]
	target=development
else
	[[ $PRODUCTION_QUALIFIED == true && $BETA_RUN =~ ^[1-9][0-9]*$ ]]
	run=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$BETA_RUN")
	jq -e --arg sha "$GITHUB_SHA" --arg prefix "$version-beta." '
		.path == ".github/workflows/deploy.yml" and .event == "workflow_dispatch" and
		.conclusion == "success" and .head_sha == $sha and (.head_branch | startswith($prefix))
	' <<<"$run" >/dev/null
	target=production
fi
echo "target=$target"
echo "version=$version"
echo "stage=$stage"
