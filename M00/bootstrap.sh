#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
source /etc/os-release
if [[ $EUID != 0 || $ID != ubuntu || ! $VERSION_ID =~ ^(22|24)\.04$ || $(uname -m) != x86_64 ]]; then
  echo 'Run as root on Ubuntu 22.04 or 24.04 x86_64.' >&2
  exit 1
fi

install -d /etc/mysql/mysql.conf.d
printf '[mysqld]\nbind-address=127.0.0.1\nport=13306\nmysqlx=OFF\n' > /etc/mysql/mysql.conf.d/zz-gomo.cnf
DEBIAN_FRONTEND=noninteractive dpkg --configure -a
apt-get -o Acquire::Retries=3 update
apt-get -o Acquire::Retries=3 -o DPkg::Lock::Timeout=120 install -y --no-install-recommends \
  ca-certificates curl gnupg openjdk-8-jdk-headless mysql-server python3 openssl procps \
  unzip libsnappy1v5 aria2 maven

id gomo >/dev/null 2>&1 || useradd --create-home --shell /bin/bash gomo
install -d -m 755 /opt/gomo /opt/gomo/dist /etc/gomo
install -d -o gomo -g gomo -m 750 /var/lib/gomo /var/log/gomo /var/lib/gomo/pids

if [[ $(cat /proc/1/comm) == systemd ]]; then
  systemctl enable --now mysql
else
  service mysql start
fi
mysql -N -e 'SELECT VERSION()'
/usr/lib/jvm/java-8-openjdk-amd64/bin/java -version

