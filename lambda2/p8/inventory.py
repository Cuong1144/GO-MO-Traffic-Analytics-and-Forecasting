"""Reference index with verified code locations. Never copy source lines or credentials."""
from hashlib import sha256
from pathlib import Path
from .limits import require

# Match high-value entry points separately from a lexical search. A name is not a running job.
ANCHORS = {
    "Flume": [
        ("M02/ingest_traffic.py",'["flume-ng", "agent"',"launch"),
        ("M16/raw.py",'flume.HERE / "run.sh"',"handoff"),
        ("M00/stack.py","--flume-stream","config"),
        ("lambda2/p2/catalog.py","traffic-flume.csv","history")],
    "Sqoop": [
        ("M03/import_sensors.py",'["sqoop", "import"',"launch"),
        ("M07/workflow.xml","<sqoop ","launch"),
        ("M07/steps.py","Sqoop did not commit","validation"),
        ("lambda2/p2/catalog.py","sqoop_[","history"),
        ("lambda2/p7/common.py",'SNAP = "sqoop_',"history")],
    "Pig": [
        ("M06/pig/analytics.py",'["pig", "-x"',"launch"),
        ("M07/workflow.xml","<pig>","launch"),
        ("M08/analytics.py","pig == expected","validation"),
        ("lambda2/p5/reports.py",'archive+"/pig/"',"history")],
    "Oozie": [
        ("M00/stack.py","11000/oozie/","health"),
        ("M07/workflow.xml","<workflow-app","job"),
        ("M07/coordinator.xml","<coordinator-app","scheduler"),
        ("M08/sources.py","/gomo/oozie/","history"),
        ("M10/inputs.py","/gomo/oozie/","history"),
        ("M11/demo.sh","/gomo/oozie/","history"),
        ("lambda2/p5/audit.py","11000/oozie/","health")]
}
SOURCE = {".sh",".py",".xml",".ps1",".pig",".java",".properties",".hql",".sql",".service",".timer",".conf",".json"}


def inventory(base,files):
    code = {}
    v1 = base/"v1"
    for name,wanted in files.items():
        path = v1/name
        require(path.resolve().is_relative_to(v1.resolve()) and not path.is_symlink(),"unexpected path")
        data = path.read_bytes()
        require(sha256(data).hexdigest()==wanted,"clone differs "+name)
        if path.suffix in SOURCE:
            code[name] = data
    project = Path(__file__).resolve().parents[2]
    for path in (project/"lambda2").rglob("*"):
        rel = path.relative_to(project)
        if rel.parts[1]=="p8" or path.suffix not in SOURCE or not path.is_file():
            continue
        require(path.resolve()==path,"unexpected link")
        code[rel.as_posix()] = path.read_bytes()
    lines = {p:content.decode("utf-8-sig").splitlines() for p,content in code.items()}
    results = {}
    for tool,anchors in ANCHORS.items():
        matches = {}
        for path,body in lines.items():
            hits = [i for i,line in enumerate(body,1) if tool.lower() in line.lower()]
            if hits:
                matches[path] = hits
        confirmed = []
        for path,token,kind in anchors:
            numbers = [i for i,line in enumerate(lines[path],1) if token in line]
            require(numbers,"review missing anchor "+path)
            confirmed.append(dict(path=path,line=numbers[0],role=kind))
        results[tool] = dict(decision="KEEP",anchors=confirmed,references=matches)
    return dict(v1_verified=len(files),indexed=len(code),components=results,
                source_sha={path:sha256(data).hexdigest() for path,data in sorted(code.items())})
