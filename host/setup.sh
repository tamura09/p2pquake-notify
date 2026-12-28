#!/bin/bash
# Lightsail のサーバ (Debian 13) の設定とコンテナの入れ替え。デプロイのたびに
# Build workflow が Run Command で root として流す。何度流しても同じ結果になる。
#
#   setup.sh <image>
set -euo pipefail

image=$1
here=$(cd "$(dirname "$0")" && pwd)
registry=${image%%/*}
export HOME=/root DEBIAN_FRONTEND=noninteractive

# 作ったばかりのサーバでは、初回起動の apt がまだ動いていることがある。
cloud-init status --wait >/dev/null 2>&1 || true

# docker-cli は Debian 13 で docker.io から分かれ、推奨パッケージ扱いになった。
packages=(docker.io docker-cli amazon-ecr-credential-helper unattended-upgrades)
if ! dpkg --status "${packages[@]}" >/dev/null 2>&1; then
  apt-get -o DPkg::Lock::Timeout=300 update -q
  apt-get -o DPkg::Lock::Timeout=300 install -yq --no-install-recommends "${packages[@]}"
fi

# メモリは 512MB しかない。apt の更新が重なっても OOM にならないように。
if [ ! -e /swapfile ]; then
  fallocate -l 1G /swapfile.new
  chmod 600 /swapfile.new
  mkswap /swapfile.new >/dev/null
  mv /swapfile.new /swapfile
fi
grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
swapon --show=NAME --noheadings | grep -qx /swapfile || swapon /swapfile

# セキュリティ更新は毎日 JST 3:00 ごろに当て、再起動が要るときだけ 4:00 に行う。
# OS のパッケージは Renovate からは見えないので、ここで自動にしておく。
install -m 0644 "$here/apt-auto-upgrades.conf" /etc/apt/apt.conf.d/52p2pquake-notify
install -D -m 0644 "$here/apt-daily-upgrade.timer.conf" /etc/systemd/system/apt-daily-upgrade.timer.d/p2pquake-notify.conf
install -D -m 0644 "$here/journald.conf" /etc/systemd/journald.conf.d/p2pquake-notify.conf

install -d -m 0755 /etc/p2pquake-notify /root/.docker

# 新しい版が起動しなければ、いまの版に戻す。壊れた版のまま通知を止めないため。
unit=/etc/systemd/system/p2pquake-notify.service
previous=$(mktemp -d)
trap 'rm -rf "$previous"' EXIT
if [ -e /etc/p2pquake-notify/image.env ]; then
  cp -p /etc/p2pquake-notify/{image,app}.env "$unit" "$previous/"
fi

# 設定を読めずに落ちると Restart=always で繰り返すので、少し待って確かめる。
start_and_check() {
  systemctl daemon-reload
  systemctl reset-failed p2pquake-notify.service 2>/dev/null || true
  systemctl restart p2pquake-notify.service || return 1
  sleep 20
  [ "$(systemctl show -p NRestarts --value p2pquake-notify.service)" = 0 ] &&
    [ "$(docker inspect -f '{{.State.Running}}' p2pquake-notify 2>/dev/null)" = true ]
}

# 先に取っておき、止まっている時間をコンテナの入れ替えだけにする。取れなければ
# ここで終わり、設定はいまの版のまま残る。
printf '{"credHelpers":{"%s":"ecr-login"}}\n' "$registry" > /root/.docker/config.json
docker pull --quiet "$image"

install -m 0644 "$here/app.env" /etc/p2pquake-notify/app.env
install -m 0644 "$here/p2pquake-notify.service" "$unit"
printf 'IMAGE=%s\n' "$image" > /etc/p2pquake-notify/image.env

systemctl daemon-reload
systemctl restart systemd-journald apt-daily-upgrade.timer
systemctl enable --quiet p2pquake-notify.service

if [ ! -e /etc/p2pquake-notify/enabled ]; then
  echo "prepared $image, but /etc/p2pquake-notify/enabled is missing: not starting"
  exit 0
fi

if ! start_and_check; then
  journalctl -u p2pquake-notify.service -n 30 --no-pager -o cat
  echo "$image did not stay up" >&2
  if [ -e "$previous/image.env" ]; then
    cp -p "$previous"/{image,app}.env /etc/p2pquake-notify/
    cp -p "$previous/p2pquake-notify.service" "$unit"
    if start_and_check; then
      echo "went back to $(cat /etc/p2pquake-notify/image.env)" >&2
    else
      echo "the previous version did not stay up either" >&2
    fi
  fi
  exit 1
fi
docker image prune --all --force --filter until=168h >/dev/null
echo "running $image"
