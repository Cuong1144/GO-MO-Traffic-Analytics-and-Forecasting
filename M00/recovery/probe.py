"""Create a deterministic checkpoint, run a small recovery batch and time the launcher."""

import argparse
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
from pwd import getpwuid
import resource
import signal
import sys
from time import monotonic, sleep

SHAPE = (4, 2, 100, 16)
LAUNCHER = b"org.apache.oozie.action.hadoop.LauncherAM"
INTERVAL = 0.1


def file_sha(path):
    with path.open("rb") as stream:
        checksum = sha256()
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def write_json(path, data):
    path.write_text(json.dumps(data, sort_keys=True) + "\n", encoding="utf-8")


def fixture(path):
    import torch
    from graph_wavenet import GraphWaveNetImputer

    torch.manual_seed(87)
    model = GraphWaveNetImputer(num_sensors=SHAPE[2], num_metrics=SHAPE[1])
    torch.save(model.state_dict(), path)
    print(file_sha(path))


def infer(checkpoint, expected_sha, output):
    started = monotonic()
    import torch
    from graph_wavenet import GraphWaveNetImputer

    digest = file_sha(checkpoint)
    if digest != expected_sha:
        raise ValueError("HDFS checkpoint SHA-256 does not match")
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    model = GraphWaveNetImputer(num_sensors=SHAPE[2], num_metrics=SHAPE[1]).eval()
    model.load_state_dict(torch.load(checkpoint, map_location="cpu", weights_only=True), strict=True)
    values = torch.linspace(0, 1, SHAPE[0] * SHAPE[1] * SHAPE[2] * SHAPE[3]).reshape(SHAPE)
    mask = torch.ones(SHAPE, dtype=torch.bool)
    mask[..., 6:10] = False
    values.masked_fill_(~mask, float("nan"))
    predicting = monotonic()
    with torch.inference_mode():
        recovered = model(values, mask)
        if recovered.shape != SHAPE or not torch.isfinite(recovered).all():
            raise ValueError(f"Invalid model output with shape {tuple(recovered.shape)}")
    finished = monotonic()
    evidence = dict(
        container_id=os.environ["CONTAINER_ID"],
        linux_user=getpwuid(os.getuid()).pw_name,
        uid=os.getuid(),
        python=sys.version.split()[0],
        runtime_prefix=str(Path(sys.prefix).resolve()),
        torch=torch.__version__,
        numpy=version("numpy"),
        device=str(recovered.device),
        torch_threads=torch.get_num_threads(),
        checkpoint_sha256=digest,
        input_shape=SHAPE,
        output_shape=tuple(recovered.shape),
        masked_values=int((~mask).sum()),
        output_finite=True,
        python_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        inference_seconds=round(finished - predicting, 6),
        python_seconds=round(finished - started, 6),
    )
    write_json(output, evidence)
    print("M00_PROBE " + json.dumps(evidence), flush=True)


def launcher_pid(pid):
    while pid > 1:
        proc = Path("/proc") / str(pid)
        if LAUNCHER in (proc / "cmdline").read_bytes().split(b"\0"):
            return pid
        fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        pid = int(fields[1])
    raise RuntimeError("Oozie LauncherAM is missing from the process tree")


def tree_rss_kib(pid):
    total = 0
    pending = [pid]
    seen = set()
    while pending:
        child = pending.pop()
        if child in seen:
            continue
        seen.add(child)
        proc = Path("/proc") / str(child)
        try:
            for line in (proc / "status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    total += int(line.split()[1])
                    break
        except (FileNotFoundError, ProcessLookupError):
            continue
        # The Shell Action subprocess may be a child of any thread of the JVM.
        for children in (proc / "task").glob("*/children"):
            try:
                pending.extend(map(int, children.read_text().split()))
            except (FileNotFoundError, ProcessLookupError):
                pass
    return total


def sample(pid, output):
    root = launcher_pid(pid)
    stopped = False

    def stop(_signal, _frame):
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop)
    start = monotonic()
    peak = count = 0
    while not stopped:
        peak = max(peak, tree_rss_kib(root))
        count += 1
        sleep(INTERVAL)
    write_json(output, dict(launcher_pid=root, launcher_tree_sample_peak_rss_kib=peak,
                            sample_count=count, sample_interval_seconds=INTERVAL,
                            sampled_wall_seconds=round(monotonic() - start, 3)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="mode", required=True)
    commands.add_parser("fixture").add_argument("checkpoint", type=Path)
    predictor = commands.add_parser("infer")
    predictor.add_argument("checkpoint", type=Path)
    predictor.add_argument("expected_sha")
    predictor.add_argument("output", type=Path)
    sampler = commands.add_parser("sample")
    sampler.add_argument("pid", type=int)
    sampler.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.mode == "fixture":
        fixture(args.checkpoint)
    elif args.mode == "infer":
        infer(args.checkpoint, args.expected_sha, args.output)
    else:
        sample(args.pid, args.output)


if __name__ == "__main__":
    main()
