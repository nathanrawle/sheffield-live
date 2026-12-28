#!/usr/bin/env bash
set -euo pipefail

cd /opt/sheaflive/releases
exec 9>.lock
flock -n 9
digest=${SSH_ORIGINAL_COMMAND:-}
[[ $digest =~ ^[0-9a-f]{64}$ ]]
previous=$(readlink current)
[[ -d $previous ]]
release=$(mktemp -d release.XXXXXXXX)
chmod 755 "$release"
cat > "$release/archive"
echo "$digest  $release/archive" | sha256sum -c -
tar -xzf "$release/archive" -C "$release" --no-same-owner
rm "$release/archive"
[[ -x $release/bin/sheaflive-web && -x $release/bin/sheaflive-ingest ]]
[[ -f $release/config/genres.yaml && -d $release/config/sources ]]
echo "$digest" > "$release/sha256"

activate() {
	ln -s "$1" "$release.next"
	mv -Tf "$release.next" current
}

healthy() {
	local path body
	for path in healthz readyz; do
		body=$(curl -fs --max-time 2 "http://127.0.0.1:8080/$path") || return 1
		[[ $body == ok ]] || return 1
	done
}

restart_and_wait() {
	local attempt deadline
	sudo -n /usr/bin/systemctl restart sheaflive-web.service || return 1
	deadline=$((SECONDS + 300))
	for attempt in {1..150}; do
		(( SECONDS < deadline )) || break
		if healthy; then
			return 0
		fi
		sleep 2
	done
	return 1
}

echo "Switching from $previous to $release"
activate "$release"
if restart_and_wait; then
	echo "Activated $release (previously $previous)"
	exit 0
fi

# A startup migration can commit before the first successful readiness check.
if ! grep -qxE '[0-9a-f]{64}' "$release/migrations.sha256" ||
	! cmp -s "$release/migrations.sha256" "$previous/migrations.sha256"; then
	echo "Startup failed. Migration history differs or is unknown. Leaving $release selected for recovery." >&2
	exit 1
fi

echo "Activation failed, restoring $previous" >&2
activate "$previous"
if restart_and_wait; then
	echo "Restored $previous and verified readiness" >&2
else
	echo "Rollback failed. Check the web service journal immediately." >&2
fi
exit 1
