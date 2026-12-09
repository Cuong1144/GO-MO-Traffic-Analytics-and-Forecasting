#!/usr/bin/env bash
set -u
path=hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
for mirror in https://archive.apache.org/dist https://mirrors.huaweicloud.com/apache \
  https://mirrors.aliyun.com/apache https://mirrors.tuna.tsinghua.edu.cn/apache \
  https://repo.huaweicloud.com/apache https://dlcdn.apache.org \
  https://mirrors.huaweicloud.com/repository/apache; do
  (
    curl -LsS --connect-timeout 5 --max-time 12 --range 0-1048575 -o /dev/null \
      -w "$mirror %{http_code} %{size_download} bytes at %{speed_download} B/s\n" "$mirror/$path"
  ) &
done
wait

