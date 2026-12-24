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
	local path
	for path in healthz readyz; do
		[[ $(curl -fsS --max-time 2 "http://127.0.0.1:8080/$path") == ok ]] || return 1
	done
}

activate "$release"
if sudo -n /usr/bin/systemctl restart sheaflive-web.service; then
	for attempt in {1..15}; do
		if healthy; then
			echo "Activated $release (previously $previous)"
			exit 0
		fi
		sleep 1
	done
fi

echo "Activation failed, restoring $previous" >&2
activate "$previous"
sudo -n /usr/bin/systemctl restart sheaflive-web.service
exit 1
