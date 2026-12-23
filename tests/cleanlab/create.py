import tempfile,tarfile,io,gzip,shutil,subprocess,os
from pathlib import Path
src=Path('M00/runtime/ubuntu-jammy-wsl-amd64-wsl.rootfs.tar.gz')
name='GO-MO-R1-LAB'
dest=Path(os.environ['LOCALAPPDATA'])/name
assert not dest.exists()
with tempfile.TemporaryDirectory() as tmp:
 file=Path(tmp)/'ubuntu.tar'
 with gzip.open(src) as z,file.open('xb') as f:shutil.copyfileobj(z,f,1024**2)
 with tarfile.open(file,'a') as t:
  b=b'[boot]\nsystemd=true\n[automount]\nenabled=false\nmountFsTab=false\n[interop]\nenabled=false\nappendWindowsPath=false\n'
  a=tarfile.TarInfo('etc/wsl.conf');a.size=len(b);t.addfile(a,io.BytesIO(b))
  for u in ['ssh.service','ssh.socket','snapd.socket','snapd.service','apt-daily.timer','apt-daily-upgrade.timer','unattended-upgrades.service','systemd-timesyncd.service']:
   a=tarfile.TarInfo('etc/systemd/system/'+u);a.type=tarfile.SYMTYPE;a.linkname='/dev/null';t.addfile(a)
 subprocess.run(['wsl.exe','--import',name,str(dest),str(file),'--version','2'],check=True)
