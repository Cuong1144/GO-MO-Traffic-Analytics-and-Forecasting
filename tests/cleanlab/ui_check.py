import json, sys, subprocess, threading
from pathlib import Path
sys.path.insert(0,str(Path.cwd()))
import gomo
from urllib.request import urlopen
from urllib.error import HTTPError
with gomo.ThreadingHTTPServer(('127.0.0.1',gomo.PORT),gomo.Dashboard) as http:
    threading.Thread(target=http.serve_forever,daemon=True).start()
    try:
        try:
            urlopen(gomo.URL+'/admin',timeout=3)
            raise ValueError('unexpected admin response')
        except HTTPError as e:
            assert e.code==404
        with urlopen(gomo.URL+'/api/runtime',timeout=20) as r:
            status=json.load(r)
        assert status['published'].startswith('sim_'+sys.argv[1]+'_'),status
        subprocess.run(['node','tests/cleanlab/personal_browser.mjs',status['published']],check=True,timeout=70)
    finally:
        http.shutdown()
