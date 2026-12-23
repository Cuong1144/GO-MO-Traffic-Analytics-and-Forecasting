import runpy
from .common import OUT,require
require(not (OUT/"finish").exists() and not (OUT/"watch.jsonl").exists(),"New observation folder required")
runpy.run_module("lambda2.p2.watch",run_name="__main__")
