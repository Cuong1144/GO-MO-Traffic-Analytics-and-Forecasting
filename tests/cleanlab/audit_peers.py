"""Aggregate Hive audit records and socket exposure without exporting identities."""
from collections import Counter
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess

if os.environ.get('WSL_DISTRO_NAME') != 'GO-MO-P0':
    raise RuntimeError('P0 observation only')


def scope(host):
    try:
        ip = ipaddress.ip_address(host.strip('[]/'))
    except ValueError:
        return 'unknown'
    return 'loopback' if (getattr(ip,'ipv4_mapped',None) or ip).is_loopback else 'other'


counts = Counter()
times = []
for line in Path('/tmp/gomo/hive.log').read_text(errors='replace').splitlines():
    if 'HiveMetaStore.audit:' in line:
        addr = re.search(r'\bip=(\S+)', line)
        counts[scope(addr[1]) if addr else 'unknown'] += 1
        times.append(line[:19])
ports = {'10000','10002','19083','9092','28880','19000','13306'}
listeners = {}
peers = Counter()
for mode in ('-Hlnt','-Hnt'):
    for line in subprocess.check_output(['ss',mode],text=True).splitlines():
        state,_,_,local,peer = line.split()[:5]
        host,port = local.rsplit(':',1)
        if port not in ports:
            continue
        if state=='LISTEN':
            listeners.setdefault(port,[]).append('wildcard' if host in ('*','0.0.0.0','[::]') else scope(host))
        elif state=='ESTAB':
            peers[port+' '+scope(peer.rsplit(':',1)[0])] += 1
print(json.dumps(dict(hive_audit=counts,first=times[:1],last=times[-1:],
                      listeners=listeners,peers=peers)))
