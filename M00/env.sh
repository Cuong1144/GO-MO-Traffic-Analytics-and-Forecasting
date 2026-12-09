set -a
source /etc/gomo/hadoop.env
export HIVE_HOME=/opt/gomo/hive PIG_HOME=/opt/gomo/pig SQOOP_HOME=/opt/gomo/sqoop
export HIVE_CONF_DIR=/etc/gomo/hive TEZ_CONF_DIR=/etc/gomo/hadoop
export OOZIE_URL=http://127.0.0.1:11000/oozie
export PIG_CLASSPATH="$HADOOP_CONF_DIR:/opt/gomo/tez/*:/opt/gomo/tez/lib/*"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PIG_HOME/bin:$SQOOP_HOME/bin:/opt/gomo/flume/bin:/opt/gomo/oozie-rpm/usr/share/oozie/bin:$PATH"
set +a
