"""Stop both isolated consumers at 26 of 27 parts before committing their offsets."""
import subprocess
import sys
from .common import OUT,owner,require,passed,previous,save
from . import wire


def run():
    previous("03-model")
    offsets = wire.publish()
    for branch in ("G06","G07"):
        gate = "partial-"+branch
        if not (OUT/(gate+".json")).exists():
            sub = subprocess.run([sys.executable,"-B","-m","lambda2.p4.transfer",branch],timeout=120)
            require(sub.returncode==92,"Fault not injected")
            partial = wire.partial(branch)
            committed = wire.admin.offsets(wire.admin.connect(),wire.route(branch))
            require(not any(committed.values()),"Premature Kafka commit")
            save(gate,dict(partial=partial,committed=committed))
        require(wire.receive(branch)==offsets,"Unexpected cut")
        print("Restored",branch)
    passed("04-transfer",offsets=offsets,parts=27,groups=["G06","G07"],weights_loaded=False)


if __name__=="__main__":
    if sys.argv[1:]:
        wire.receive(sys.argv[1],stop=True)
    else:
        with owner("transfer"):
            run()
