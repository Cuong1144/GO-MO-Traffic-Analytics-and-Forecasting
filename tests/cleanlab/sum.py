from pathlib import Path
import json,sys
for arg in sys.argv[1:]:
 p=Path('tests/runtime/lab/trial'+arg+'.log')
 xs=[json.loads(r) for r in p.read_text(encoding='utf-8-sig').splitlines() if r.startswith('{')]
 for x in xs:
  if 'positions' in x:
   a=x['positions']; assert len(set((s,i) for s,i,*_ in a))==len(a)==45 and all(n>=0 and n+lag==end for _,_,n,end,lag in a)
   print(x['stage'],x['s'],sum(k[-1] for k in a),sum(k[-1]>0 for k in a),len(x['alerts']))
  elif x['stage']=='inference':print(x['last']['coverage'],x['last']['inference_ms'])
  elif x['stage'] in ('PASS','M11','grid','batch-start','batch-verified'):print(x)
