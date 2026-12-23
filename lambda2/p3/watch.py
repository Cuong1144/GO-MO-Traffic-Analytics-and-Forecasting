from .common import OUT, require
import runpy

require(not any((OUT/n).exists() for n in ("finish","watch.jsonl")),"Use a new P3_RUN")
runpy.run_module("lambda2.p2.watch",run_name="__main__")
