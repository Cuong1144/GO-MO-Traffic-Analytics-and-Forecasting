from send import transfer,send
for n in ['hadoop_setup.py','hive_setup.py','wait-ready.sh']:
 send('M00/'+n,'/root/'+n)
transfer(['--exclude=logs','--exclude=*.jks','--exclude=*.pem','--exclude=*.key','--exclude=hive-site.xml','opt/gomo/hive','opt/gomo/dist/mysql-connector-j-8.4.0.jar','usr/bin/mysql','etc/gomo/kafka/server.properties','etc/systemd/system/gomo-kafka.service'])
