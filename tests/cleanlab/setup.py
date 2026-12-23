from pathlib import Path
import os,subprocess as sp,hashlib,json
lab='GO-MO-R1-LAB'
assert os.getenv('WSL_DISTRO_NAME')==lab and not Path('/mnt/d').exists() and not Path('/mnt/c').exists()
os.chdir('/root')
root=Path('/opt/gomo-p8')
units=Path('/etc/systemd/system')
if not root.exists():
 src=Path('unpack.py').read_text().replace('GO-MO-P0',lab).replace('"/mnt/d"','"/var/lib"')
 src=src[:src.index('    if not test:\n        subprocess.run')]
 Path('lab_unpack.py').write_text(src)
 from lab_unpack import install
 install(Path('/root/r1.tar.gz'),'3c07271549a9337dd3686a9fc287799bdcfbc3ee68a3b8a6e9a1ffdc1fb27028',False)
(net:=units/'labnet.service').write_text("""[Unit]
Description=Lab loopback only
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/ip netns add r1isolated
ExecStart=/usr/sbin/ip -n r1isolated link set lo up
""")
changed=[]
for p in [*root.joinpath('lambda2').rglob('*.py'),*root.joinpath('lambda2').rglob('*.sh'),*units.glob('gomo-p8-*.service')]:
 b=p.read_bytes()
 v=b.replace(b'GO-MO-P0',lab.encode()).replace(b'"/mnt/d"',b'"/var/lib"')
 if p.name in ('gateway.py','agent.py','clock.py'):
  v=v.replace(b'["systemd-run","--',b'["systemd-run","-p","NetworkNamespacePath=/run/netns/r1isolated","--')
 if p.parent==units and b'NetworkNamespacePath' not in b:
  v+=b'\n[Unit]\nRequires=labnet.service\nAfter=labnet.service\n[Service]\nNetworkNamespacePath=/run/netns/r1isolated\n'
 if v!=b:
  changed.append([str(p),hashlib.sha256(b).hexdigest(),hashlib.sha256(v).hexdigest()])
  p.write_bytes(v)
print(json.dumps(changed),flush=True)
def ctl(*args):sp.run(['systemctl',*args],check=True)
ctl('daemon-reload')
ctl('start','labnet.service')
assert sp.check_output(['ip','-n','r1isolated','-o','link']).count(b'lo:')==1
ctl('enable','--now','gomo-p8-feed.service','gomo-p8-worker.service','gomo-p8-serve.service','gomo-p8-watch.timer')
