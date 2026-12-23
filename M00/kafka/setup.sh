#!/usr/bin/env bash
# Ubuntu 22.04 amd64, after M00/bootstrap.sh
set -euo pipefail
[[ $EUID == 0 && $(uname -m) == x86_64 ]] || { echo "Run as root on GO-MO amd64." >&2; exit 1; }
id gomo >/dev/null
cd "$(dirname "$0")"
umask 022
exec 9>/opt/gomo/.kafka-setup.lock
flock 9

if [[ ! -x /usr/lib/jvm/java-17-openjdk-amd64/bin/java ]] || ! python3.10 -c 'import ensurepip' 2>/dev/null; then
  DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 -o DPkg::Lock::Timeout=120 \
    install -y --no-install-recommends openjdk-17-jre-headless python3.10-venv
fi

version=4.4.0
name=kafka_2.13-$version
digest=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb
archive=/opt/gomo/dist/$name.tgz
if [[ ! -d /opt/gomo/$name ]]; then
  if [[ -f ../runtime/kafka/$name.tgz ]]; then
    install -m 644 "../runtime/kafka/$name.tgz" "$archive"
  elif [[ ! -f $archive ]]; then
    curl -fSL --retry 3 "https://dlcdn.apache.org/kafka/$version/$name.tgz" -o "$archive.part" ||
      curl -fSL --retry 3 "https://archive.apache.org/dist/kafka/$version/$name.tgz" -o "$archive.part"
    mv "$archive.part" "$archive"
  fi
  echo "$digest  $archive" | sha512sum -c -
  staging=$(mktemp -d /opt/gomo/.kafka.XXXXXX)
  tar --no-same-owner -xzf "$archive" -C "$staging"
  mv "$staging/$name" /opt/gomo/
  rmdir "$staging"
fi
test -x "/opt/gomo/$name/bin/kafka-storage.sh"
ln -sfnT "/opt/gomo/$name" /opt/gomo/kafka

venv=/opt/gomo/kafka-python
if [[ ! -x $venv/bin/python ]]; then /usr/bin/python3.10 -m venv "$venv"; fi
"$venv/bin/python" -m pip --isolated --disable-pip-version-check install \
  --require-hashes --only-binary=:all: -r requirements.lock
runuser -u gomo -- "$venv/bin/python" -I -c 'import confluent_kafka as k; print("Kafka client", k.version())'
install -d -o gomo -g gomo -m 750 /var/lib/gomo/kafka /var/log/gomo/kafka
install -d -m 755 /etc/gomo/kafka
echo "Kafka $version ready. Next: bash M12/setup.sh"
