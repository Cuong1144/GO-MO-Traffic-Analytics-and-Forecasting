"""Read sealed receipts from the isolated LAB. Never submit a run."""
import json
from pathlib import Path
import re
import subprocess
import sys

def collect(run, dest):
    if not re.fullmatch(r'e2e[1-9][0-9]{0,3}', run):
        raise ValueError('invalid run id')
    lab = ['wsl.exe','-d','GO-MO-R1-LAB','-u','root','--cd','/opt/gomo-p8','--exec']
    base = 'tests/runtime/lambda2_a18/' + run
    dest.mkdir(parents=True, exist_ok=True)
    data = subprocess.check_output(lab + ['python3','-B','-c', """
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
print(json.dumps({f.name: f.read_text() for f in p.iterdir()
                  if f.suffix in ('.json','.jsonl') and not f.is_symlink()}))
""",base])
    for name, text in json.loads(data).items():
        if not re.fullmatch('[a-zA-Z0-9_-]+[.]jsonl?',name):
            raise ValueError(name)
        (dest/name).write_bytes(text.encode())
    status = subprocess.check_output(lab+['ip','netns','exec','r1isolated','python3','-B',
                                           'lambda2/p8/resident/inspect_service.py'])
    if json.loads(status)['run'] != run:
        raise ValueError('published run differs')
    (dest/'lab-reader.json').write_bytes(status)

if __name__ == '__main__':
    collect(sys.argv[1], Path('tests/runtime/lab')/sys.argv[1])
