import subprocess as s,hashlib
from send import lab
v='1498155d39c8ec61cd0abe3e932ac68d7505a9f75711f915ee45cf8dd6256aaf'
p='/gomo/v2/p2/sensors/'+v
data=s.check_output(['wsl.exe','-d','GO-MO-P0','-u','gomo','--cd','/','--exec','curl','-sSfL','--max-time','25','http://127.0.0.1:19870/webhdfs/v1'+p+'/snapshot.json?op=OPEN&user.name=gomo'])
assert hashlib.sha256(data).hexdigest()==v
print('Reference',len(data),v)
s.run(lab[:-1]+['--exec','ip','netns','exec','r1isolated','bash','-ec','test "$WSL_DISTRO_NAME" = GO-MO-R1-LAB; set -a; source /etc/gomo/hadoop.env; export HADOOP_USER_NAME=gomo; h=/opt/gomo/hadoop/bin/hdfs; "$h" dfs -mkdir -p '+p+'; "$h" dfs -put - '+p+'/snapshot.json'],input=data,check=True)
