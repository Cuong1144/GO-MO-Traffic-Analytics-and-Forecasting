"""The origin labels the last W2 slot. It is distinct from its end and from publication."""
from datetime import datetime,timezone
from types import SimpleNamespace

from M09.common import SLOT,MADRID,irregular,slot,wall
from M15.window import Network
from M16.protocol import validate
from .common import owner,previous,require,passed,original


def grid(identity):
    validate(identity)
    anchor = slot(identity["forecast_origin"])
    require(not any(irregular(anchor+i*SLOT) for i in range(-11,13)),"Unsupported local labels")
    start = anchor.replace(tzinfo=MADRID)
    return dict(origin=start.isoformat(),origin_utc=start.astimezone(timezone.utc).isoformat(),
                w2_end=(start+SLOT).isoformat(),targets=[(start+i*SLOT).isoformat() for i in range(1,13)],
                clean_as_of=identity["clean_as_of"])


def run():
    proof = previous("01-resume")
    fid,identity = original()
    require(proof["forecast_id"]==fid,"Different release")
    times = grid(identity)
    require(times["origin"]=="2022-01-08T12:45:00+01:00" and times["w2_end"]=="2022-01-08T13:00:00+01:00"
            and times["targets"][0]==times["w2_end"] and times["targets"][-1]=="2022-01-08T15:45:00+01:00",
            "Horizon shifted")
    rejected = []
    for utc in ("2022-03-27T00:45+00:00","2022-03-27T01:15+00:00",
                "2022-10-30T00:45+00:00","2022-10-30T01:45+00:00"):
        at = datetime.fromisoformat(utc)
        info = {}
        require(Network.infer(SimpleNamespace(),info,[],int(at.timestamp())//900)==[]
                and info["state"]=="madrid","Expected DST skip")
        try:
            grid(dict(identity,forecast_origin=wall(at.astimezone(MADRID).replace(tzinfo=None))))
        except ValueError:
            rejected.append(utc)
    require(len(rejected)==4,"Accepted an ambiguous window")
    for label in ("2022-03-27 07:00:00","2022-10-30 07:00:00"):
        require(len(grid(dict(identity,forecast_origin=label))["targets"])==12,"No recovery after DST")
    passed("02-clock",**times,skipped=rejected,recovered=2)


if __name__=="__main__":
    with owner("clock"):
        run()
