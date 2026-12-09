#!/usr/bin/env bash
set -euo pipefail
archive=https://archive.apache.org/dist
mirror=https://repo.huaweicloud.com/apache
base=/opt/gomo
install -d "$base/dist"

download() {
  curl --fail --silent --show-error --location --connect-timeout 10 \
    --max-time 1800 --retry 2 --retry-delay 2 "$@"
}

fetch_tar() {
  local app=$1 path=$2 check=$3 length=$4
  local file="$base/dist/${path##*/}" expected partial staging
  [[ -d $base/$app ]] && return 0
  expected=$(download "$archive/$path.$check" | sed 's/^.*: //' | tr -d ' \r\n' | grep -Eio "[0-9a-f]{$length}" | head -1)
  [[ ${#expected} == "$length" ]]
  if [[ ! -f $file ]] || ! printf '%s  %s\n' "$expected" "$file" | "${check}sum" --check --status; then
    partial="$file.part"
    if ! fetch_binary "$path" "$partial" ||
       ! printf '%s  %s\n' "$expected" "$partial" | "${check}sum" --check --status; then
      download "$archive/$path" -o "$partial"
      printf '%s  %s\n' "$expected" "$partial" | "${check}sum" --check
    fi
    mv -- "$partial" "$file"
  fi
  staging=$(mktemp -d "$base/$app.XXXXXX")
  tar -xzf "$file" -C "$staging" --strip-components=1
  chmod 755 "$staging"
  mv -T "$staging" "$base/$app"
  printf 'Installed %s from %s\n' "$app" "${path##*/}"
}

fetch_binary() {
  local path=$1 file=$2
  if command -v aria2c >/dev/null && aria2c --check-certificate=true --allow-overwrite=true \
      --file-allocation=none --max-connection-per-server=8 --split=8 --min-split-size=4M \
      --connect-timeout=10 --timeout=20 --max-tries=3 --summary-interval=30 \
      --dir="${file%/*}" --out="${file##*/}" "$mirror/$path"; then
    return 0
  fi
  download "$mirror/$path" -o "$file"
}

case "${1:-}" in
  hadoop) fetch_tar hadoop hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz sha512 128 ;;
  hive) fetch_tar hive hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz sha256 64 ;;
  tez) fetch_tar tez tez/0.10.2/apache-tez-0.10.2-bin.tar.gz sha512 128 ;;
  flume) fetch_tar flume flume/1.11.0/apache-flume-1.11.0-bin.tar.gz sha512 128 ;;
  sqoop) fetch_tar sqoop sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz md5 32 ;;
  pig) fetch_tar pig pig/pig-0.18.0/pig-0.18.0.tar.gz md5 32 ;;
  oozie-source) fetch_tar oozie-source oozie/5.2.1/oozie-5.2.1.tar.gz sha512 128 ;;
  *) printf 'Use one of hadoop hive tez flume sqoop pig oozie-source\n' >&2; exit 2 ;;
esac

