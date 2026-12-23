"""Build a frozen shadow release from the verified P0 tree, in the clone only."""
import json
import os
from pathlib import Path
import re
import shutil
import sys

from restore import digest
from routing import BASE


def build(snapshot, dest):
    files = json.loads((snapshot / "cold.json").read_bytes())["files"]
    dest.mkdir(parents=True)
    for name, sha in files.items():
        if not re.match(r"^(M\d\d/|model_du_bao/best_model.pt$)", name):
            continue
        if not name.endswith((".py", ".pt", ".json", ".html", "M00/env.sh")):
            continue
        target = dest / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(snapshot / "v1" / name, target)
        if digest(target) != sha:
            raise ValueError(name)
    folder = dest/"lambda2"
    folder.mkdir()
    for name in ("routing.py","control.py","task.py","run.sh","keep-stack.sh"):
        shutil.copyfile(Path(__file__).with_name(name), folder/name)
    # The original workers hard-code their PID locks in __main__. Rewrite only the copy.
    for mod in ("M14","M15","M16"):
        path = dest/mod/"worker.py"
        code = path.read_text()
        if code.count("/var/lib/gomo/.m") != 1:
            raise RuntimeError("Review changed lock site in "+mod)
        path.write_text(code.replace("/var/lib/gomo/.m", str(BASE)+"/locks/.m"))
    clients = dest/"M12/clients.py"
    with clients.open("a") as fp:
        fp.write("\nimport sys\nfrom lambda2.routing import bind\nbind(sys.modules[__name__])\n")
    monitor = dest/"M17/monitor.py"
    monitor.write_text(monitor.read_text().replace("gomo-m17-readonly","gomo-v2-m17-readonly"))
    manifest = {str(f.relative_to(dest)): digest(f) for f in dest.rglob("*") if f.is_file()}
    (dest/"release.json").write_text(json.dumps(manifest, sort_keys=True, indent=2))
    print(dest, digest(dest/"release.json"))


if __name__ == "__main__":
    if os.getenv("WSL_DISTRO_NAME") != "GO-MO-P0" or os.geteuid() != 0:
        raise SystemExit("Only deploy on the restored GO-MO-P0")
    name = sys.argv[2]
    if not re.fullmatch("[a-z0-9_-]+", name):
        raise ValueError(name)
    build(Path(sys.argv[1]), Path("/opt/gomo-v2")/name)
    for sub in ("", "locks", "m13", "m17"):
        path = BASE/sub
        if path.resolve()!=path:
            raise ValueError(path)
        path.mkdir(exist_ok=True)
        shutil.chown(path, "gomo", "gomo")
        path.chmod(0o750)
