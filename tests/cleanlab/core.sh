set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-R1-LAB && ! -e /mnt/d && $(ls /sys/class/net) == lo ]]
cd /root
install -d -o gomo -g gomo -m 750 /var/lib/gomo /var/lib/gomo/{pids,kafka,tmp,yarn} /var/log/gomo /var/log/gomo/{containers,kafka}
install -d -o mysql -g mysql -m 750 /var/lib/mysql
cat >/etc/systemd/system/mysql.service <<'END'
[Unit]
Description=Private R1 catalog
[Service]
User=mysql
Group=mysql
RuntimeDirectory=mysqld
ExecStart=/usr/sbin/mysqld --no-defaults --datadir=/var/lib/mysql --bind-address=127.0.0.1 --port=13306 --mysqlx=OFF --socket=/run/mysqld/mysqld.sock --skip-log-bin --innodb-buffer-pool-size=80M --secure-file-priv=NULL
[Install]
WantedBy=multi-user.target
END
for unit in mysql gomo-{kafka,namenode,datanode,resourcemanager,nodemanager,historyserver,metastore,hiveserver2}; do
 dir=/etc/systemd/system/$unit.service.d
 mkdir -p "$dir"
 cat >"$dir/lab.conf" <<'END'
[Unit]
Requires=labnet.service
After=labnet.service
[Service]
NetworkNamespacePath=/run/netns/r1isolated
Environment="JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=2 -XX:ParallelGCThreads=2"
Nice=12
CPUQuota=140%
MemoryMax=1150M
END
done
systemctl daemon-reload
if [[ ! -f /var/lib/mysql/auto.cnf ]]; then
 [[ -z $(ls -A /var/lib/mysql) ]]
 /usr/sbin/mysqld --no-defaults --initialize-insecure --user=mysql --datadir=/var/lib/mysql --skip-networking --mysqlx=OFF --secure-file-priv=NULL
fi
systemctl enable --now mysql
for i in {1..30}; do [[ -S /run/mysqld/mysqld.sock ]] && break; sleep 1; done
if [[ ! -e /root/.my.cnf ]]; then
 umask 077
 pass=$(openssl rand -hex 24)
 echo "ALTER USER 'root'@'localhost' IDENTIFIED BY '$pass';" | mysql --no-defaults --socket=/run/mysqld/mysqld.sock
 printf '[client]\nsocket=/run/mysqld/mysqld.sock\npassword=%s\n' "$pass" >/root/.my.cnf
 unset pass
 umask 022
fi
mysql -Nse 'SELECT VERSION()'
if [[ ! -f /var/lib/gomo/kafka/meta.properties ]]; then
 [[ -z $(ls -A /var/lib/gomo/kafka) ]]
 runuser -u gomo -- env JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 LOG_DIR=/var/log/gomo/kafka /opt/gomo/kafka/bin/kafka-storage.sh format --standalone -t "$(python3 -c 'import uuid,base64;print(base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("="))')" -c /etc/gomo/kafka/server.properties
fi
systemctl enable --now gomo-kafka
python3 -B hadoop_setup.py >/root/hadoop.log 2>&1 || { tail -15 /root/hadoop.log; exit 1; }
echo HADOOP_STARTED
set -a
source /etc/gomo/hadoop.env
set +a
bash /etc/gomo/wait-ready.sh hdfs
runuser -u gomo -- /opt/gomo/hadoop/bin/hdfs dfsadmin -report | head -14
echo HDFS_READY
