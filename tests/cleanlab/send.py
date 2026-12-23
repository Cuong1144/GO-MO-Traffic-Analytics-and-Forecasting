import subprocess as s,sys,pathlib,shutil,os
lab=['wsl.exe','-d','GO-MO-R1-LAB','-u','root','--cd','/','--']
def send(fname,dest):
 with open(fname,'rb') as f:s.run(lab+['bash','-ec','test "$WSL_DISTRO_NAME" = GO-MO-R1-LAB; cat > '+dest],stdin=f,check=True)
def transfer(args):
 with s.Popen(['wsl.exe','-d','GO-MO-P0','-u','root','--cd','/','--','nice','-n','15','tar','-cf','-',*args],stdout=s.PIPE) as p:
  s.run(lab+['bash','-ec','test "$WSL_DISTRO_NAME" = GO-MO-R1-LAB; tar --no-same-owner -xf - -C /'],stdin=p.stdout,check=True)
  assert p.wait()==0
if __name__=='__main__':
 if len(sys.argv)>1:
  for name in sys.argv[1:]:send('tests/cleanlab/'+name,'/root/'+name)
 else:
  s.run(lab+['bash','-ec','test "$WSL_DISTRO_NAME" = GO-MO-R1-LAB; test ! -e /mnt/d; test ! -e /opt/gomo; mkdir -p /opt/gomo /etc/gomo /var/lib/gomo; useradd -m gomo; useradd -r -s /usr/sbin/nologin mysql'],check=True)
  send('tests/runtime/lambda2_a18/p8-offline-1797794447991867225.tar.gz','/root/r1.tar.gz')
  send('lambda2/p8/resident/unpack.py','/root/unpack.py')
  transfer(['opt/gomo/recovery/current',*s.check_output(['wsl.exe','-d','GO-MO-P0','-u','root','--','readlink','-f','/opt/gomo/recovery/current'],text=True).strip().lstrip('/').split(),'opt/gomo/kafka-python','var/lib/gomo/m10-test-deps','usr/sbin/mysqld','usr/share/mysql','usr/lib/mysql'])
