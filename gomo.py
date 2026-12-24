"""Personal GO-MO entry point. Only the isolated Lambda V2 LAB is addressed."""
import argparse
from contextlib import ExitStack
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
from urllib.parse import parse_qsl, urlencode, urlsplit

from lambda2.p8.resident.capacity import budget, GIB

ASSETS = Path(__file__).resolve().parent / 'lambda2/p8/resident'
LAB = 'GO-MO-R1-LAB'
PORT = 28888
URL = f'http://127.0.0.1:{PORT}'
WSL = ['wsl.exe', '-d', LAB, '-u', 'root', '--cd', '/opt/gomo-p8', '--exec']
NET = ['ip', 'netns', 'exec', 'r1isolated']
KEYS = {'stream', 'sensor', 'forecast_stream', 'forecast_sensor', 'forecast_id'}


def target(value):
    path = urlsplit(value)
    if path.scheme or path.netloc or path.fragment or path.path not in ('/', '/api/runtime', '/api/status'):
        raise ValueError('Only the dashboard and read APIs are allowed')
    pairs = parse_qsl(path.query, strict_parsing=True, max_num_fields=5)
    if any(k not in KEYS or not re.fullmatch('[A-Za-z0-9_-]{1,96}', v) for k,v in pairs):
        raise ValueError('Invalid filters')
    return path.path + ('?' + urlencode(pairs) if path.path == '/api/status' and pairs else '')


def lab(*args, timeout=18):
    return subprocess.check_output(WSL + NET + list(args), timeout=timeout,
                                   stderr=subprocess.PIPE)


def get(path):
    return lab('curl','--noproxy','*','--fail','--silent','--max-time','12',
               'http://127.0.0.1:28880' + target(path))


def lab_volume():
    """Resolve the registered disk after a WSL move. Never infer it from cwd."""
    import winreg
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER,
                        r'Software\Microsoft\Windows\CurrentVersion\Lxss') as root:
        for index in range(winreg.QueryInfoKey(root)[0]):
            with winreg.OpenKey(root, winreg.EnumKey(root,index)) as key:
                try:
                    if winreg.QueryValueEx(key,'DistributionName')[0] != LAB:
                        continue
                    folder = os.path.expandvars(winreg.QueryValueEx(key,'BasePath')[0])
                except FileNotFoundError:
                    continue
                volume = Path(folder).anchor
                if volume:
                    return volume
    raise RuntimeError('Cannot find the registered GO-MO-R1-LAB disk')


def capacity():
    volume = lab_volume()
    system = Path(os.environ['LOCALAPPDATA']).anchor
    disk = budget(shutil.disk_usage(volume).free)
    system_free = disk['free_bytes'] if system == volume else shutil.disk_usage(system).free
    disk['ready'] = disk['ready'] and system_free >= 18*GIB
    return dict(volume=volume, system_free=system_free, **disk)


@lru_cache(maxsize=2)
def read_sample(run, sequence, phase):
    script = (ASSETS/'dashboard_snapshot.py').read_text(encoding='utf-8')
    return lab('python3','-B','-c',script,run)


def current():
    status = json.loads(get('/api/runtime'))
    run = status.get('running')
    if not run:
        match = re.search(r'_(e2e[1-9][0-9]{0,3})_', status['published'])
        if not match:
            raise ValueError('Unexpected stream')
        run = match[1]
    if not re.fullmatch(r'e2e[1-9][0-9]{0,3}',run):
        raise ValueError('Unexpected run')
    data = json.loads(read_sample(run,status.get('seq'),status['stage']))
    data.update(stage=status['stage'],published=status['published']==data['stream'],
                disk=capacity(),run=run)
    return json.dumps(data).encode()


class Dashboard(BaseHTTPRequestHandler):
    def handle(self):
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            # A browser may close the tab during a dashboard refresh.
            return

    def do_GET(self):
        if self.headers.get('Host') != f'127.0.0.1:{PORT}':
            self.send_error(403)
            return
        try:
            path = urlsplit(self.path).path
            if path == '/':
                payload = (ASSETS/'dashboard.html').read_bytes()
            elif path == '/data':
                payload = current()
            elif path == '/details':
                payload = get('/')
            else:
                payload = get(self.path)
        except ValueError:
            self.send_error(404)
            return
        except subprocess.SubprocessError:
            self.send_error(503, 'Waiting for the isolated V2 reader')
            return
        self.send_response(200)
        kind = 'text/html' if path in ('/', '/details') else 'application/json'
        self.send_header('Content-Type',kind+'; charset=utf-8')
        self.send_header('Cache-Control','no-store')
        self.send_header('Content-Length',str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self,*args):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--status',action='store_true',help='Show active and published runs, then exit')
    mode.add_argument('--replay',metavar='ID',help='Submit one simulated 180-minute job with a unique ID')
    args = parser.parse_args()
    if args.replay and not re.fullmatch('[A-Za-z0-9_-]{1,40}',args.replay):
        parser.error('Invalid job ID')
    space = capacity()
    print(f"Disk {space['volume']} {space['free_bytes']/GIB:.1f} GiB free",flush=True)
    if args.replay and not space['ready']:
        parser.error(f"Replay blocked before submission: {space['required_bytes']/GIB:.0f} GiB required on V2 disk and 18 GiB on system disk. Use python gomo.py to view.")
    with ExitStack() as stack:
        if not args.status:
            try:
                http = stack.enter_context(ThreadingHTTPServer(('127.0.0.1',PORT),Dashboard))
            except OSError as error:
                parser.error(f'{URL} unavailable ({error}). No replay submitted.')
        keep = stack.enter_context(subprocess.Popen(
            WSL+['cat'], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL))
        try:
            for attempt in range(90):
                try:
                    if [x['ifname'] for x in json.loads(lab('ip','-j','link'))] != ['lo']:
                        raise RuntimeError('LAB is not isolated')
                    status = json.loads(get('/api/runtime'))
                    break
                except subprocess.SubprocessError:
                    if attempt==89:
                        raise
                    time.sleep(2)
            print('Lambda V2 | GO-MO-R1-LAB',status,flush=True)
            if args.replay:
                if status.get('running') or not capacity()['ready']:
                    parser.error('Worker busy or insufficient disk space')
                print(lab('python3','-B','lambda2/p8/resident/agent.py','submit',
                          'personal-'+args.replay).decode(),flush=True)
            if not args.status:
                print(URL,flush=True)
                http.serve_forever()
        finally:
            keep.stdin.close()


if __name__=='__main__':
    try:
        main()
    except KeyboardInterrupt:
        pass
