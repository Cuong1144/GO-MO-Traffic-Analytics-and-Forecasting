"""Scope transient reader units to one LAB process and launch attempt."""
from pathlib import Path
import os
import subprocess

GATEWAY = Path('/opt/gomo-p8/lambda2/p8/resident/gateway.py')


def patch(source):
    if 'GO-MO-R1-LAB' not in source or 'NetworkNamespacePath=/run/netns/r1isolated' not in source:
        raise RuntimeError("Refusing a non-LAB gateway")
    # Coupling the child to a restart transaction can resurrect an obsolete reader.
    for binding in ('"-p","PartOf=gomo-p8-serve.service",',
                    '"-p","BindsTo=gomo-p8-serve.service","-p","After=gomo-p8-serve.service",'):
        source = source.replace(binding, '"-p","Requires=labnet.service",')
    if 'Requires=labnet.service' not in source:
        raise RuntimeError("Expected LAB dependency")
    compile(source, str(GATEWAY), 'exec')
    if 'lab_slots = {}' in source:
        return source
    old = '    unit=f"gomo-p8-slot-{port}"\n    subprocess.run(["systemctl","stop",unit],stderr=subprocess.DEVNULL)'
    if source.count(old) != 1:
        raise RuntimeError("Unexpected gateway source")
    source = source.replace('def launch(port,run):', 'lab_slots = {}\n\n\ndef launch(port,run):')
    source = source.replace(old, '''    if port in lab_slots:
        subprocess.run(["systemctl","stop",lab_slots[port]],stderr=subprocess.DEVNULL)
    unit=f"gomo-p8-slot-{port}-{os.getpid()}-{time.monotonic_ns()}"
    lab_slots[port]=unit''')
    for key in ['port','old']:
        needle = 'f"gomo-p8-slot-{' + key + '}"'
        if source.count(needle) != 1:
            raise RuntimeError("Missing slot cleanup")
        source = source.replace(needle, 'lab_slots[' + key + ']')
    compile(source, str(GATEWAY), 'exec')
    return source


if __name__ == '__main__':
    if os.environ.get('WSL_DISTRO_NAME') != 'GO-MO-R1-LAB' or Path('/mnt/d').exists():
        raise RuntimeError('Wrong deployment')
    unit = 'gomo-p8-serve.service'
    check = subprocess.check_output(['systemctl','show',unit,'-p','NetworkNamespacePath','--value'], text=True)
    if check.strip() != '/run/netns/r1isolated':
        raise RuntimeError('Reader network is not isolated')
    original = GATEWAY.read_text()
    updated = patch(original)
    dropin = Path('/etc/systemd/system/gomo-p8-serve.service.d/slots.conf')
    policy = ("[Service]\n"
              "ExecStopPost=-/usr/bin/systemctl stop gomo-p8-slot-28881-*.service gomo-p8-slot-28882-*.service\n")
    if updated != original or not dropin.exists() or dropin.read_text() != policy:
        subprocess.run(['systemctl','stop',unit], check=True)
        dropin.parent.mkdir(exist_ok=True)
        dropin.write_text(policy)
        subprocess.run(['systemctl','daemon-reload'], check=True)
        temp = GATEWAY.with_suffix('.lab-new')
        with temp.open('x') as f:
            f.write(updated)
        temp.chmod(GATEWAY.stat().st_mode & 0o777)
        temp.replace(GATEWAY)
        subprocess.run(['systemctl','start',unit], check=True)
