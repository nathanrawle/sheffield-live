#!/usr/bin/env bash
set -euo pipefail

# Run once after bootstrap. Refuse to replace an existing account or release tree.
app=/opt/sheaflive
user=sheaflive-deploy
home=/var/lib/$user
[[ $EUID == 0 && $# == 1 && $(uname -m) == x86_64 ]]
[[ -x $app/bin/sheaflive-web && -x $app/bin/sheaflive-ingest && -d $app/config ]]
[[ ! -e $app/releases && ! -e $home && ! -e /etc/sudoers.d/$user ]]
key=$(cat "$1")
[[ $key == 'ssh-ed25519 '* && $key != *$'\n'* ]]
ssh-keygen -lf "$1"
for service in web ingest; do
	[[ ! -e /etc/systemd/system/sheaflive-$service.service.d/release.conf ]]
done

useradd --system --user-group --home-dir "$home" --no-create-home --shell /bin/bash "$user"
install -d -m 755 "$home" "$home/.ssh"
install -m 755 "$(dirname "$0")/receive-release.sh" /usr/local/bin/sheaflive-receive
printf 'restrict,command="/usr/local/bin/sheaflive-receive" %s\n' "$key" > "$home/.ssh/authorized_keys"
chmod 644 "$home/.ssh/authorized_keys"
rule=$(mktemp)
trap 'rm -f "$rule"' EXIT
echo "$user ALL=(root) NOPASSWD: /usr/bin/systemctl restart sheaflive-web.service" > "$rule"
visudo -cf "$rule"
install -m 440 "$rule" "/etc/sudoers.d/$user"

install -d -m 755 "$app/releases/initial"
cp -a "$app/bin" "$app/config" "$app/releases/initial/"
ln -s initial "$app/releases/current"
chown "$user:$user" "$app/releases"
for service in web ingest; do
	dir="/etc/systemd/system/sheaflive-$service.service.d"
	mkdir -p "$dir"
	cat > "$dir/release.conf" <<UNIT
[Service]
WorkingDirectory=$app/releases/current
ExecStart=
ExecStart=$app/releases/current/bin/sheaflive-$service
UNIT
done
systemctl daemon-reload
