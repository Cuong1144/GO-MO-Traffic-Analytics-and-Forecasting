"""Retry one sink from its persisted parts. No G05 run or new Kafka delivery."""
import sys
from .common import previous,require,base
from . import serving,archive

if __name__=="__main__":
    base.guard()
    previous("04-transfer")
    require(sys.argv[1:] in (["G06"],["G07"]),"Select G06 or G07")
    if sys.argv[1]=="G06":
        print(serving.publish())
    else:
        archive.stage()
        print(archive.register())
