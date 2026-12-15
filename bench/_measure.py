import argparse
import gzip
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DATA = Path(os.environ.get("BENCH_DATA", HERE.parent / "target" / "bench-data" / "drafts-bench"))
SMALL = ("imu", "motion", "battery", "ticks", "joints", "tf", "camera_info")
GROUPS = "rows lists batch topics pandas sequence windows threads images extractor latency".split()
STAMP = datetime.now().strftime("%Y-%m-%d-%H%M%S")
ROWS_LINE = re.compile(r"(?P<label>.+?) (?P<rows>[\d,]+) rows: (?P<wall>[\d.]+) s, CPU (?P<cpu>[\d.]+) s")
VALUE_LINE = re.compile(r"(?P<label>.+): (?P<value>[\d.]+) (?P<unit>ms|MB)")

parser = argparse.ArgumentParser()
parser.add_argument("--old", type=Path, default=HERE.parent / "target" / "bench2" / "venv-old" / "bin" / "python")
parser.add_argument("--new", type=Path, default=HERE.parent / "target" / "bench2" / "venv-new" / "bin" / "python")
parser.add_argument("--sdks", default="old,new")
parser.add_argument("--host", default="localhost")
parser.add_argument("--port", type=int, default=6726)
parser.add_argument("--only", default=",".join(GROUPS))
parser.add_argument("--rows", default="100000")
parser.add_argument("--laser-rows", type=int, default=10_000)
parser.add_argument("--lidar-rows", type=int, default=1_000)
parser.add_argument("--frames", type=int, default=1_000)
parser.add_argument("--repeat", type=int, default=3)
parser.add_argument("--out", type=Path, default=ROOT / "notes" / "bench2" / STAMP)
parser.add_argument("--profile", choices=("python", "native"))
parser.add_argument("--dry-run", action="store_true")
args = parser.parse_args()
groups = set(args.only.split(","))
sizes = [int(rows) for rows in args.rows.split(",")]
sdks = [sdk for sdk in ("old", "new") if sdk in args.sdks.split(",")]
if not sdks or set(args.sdks.split(",")) - {"old", "new"}:
    parser.error("--sdks takes old, new or old,new")


def plan() -> list:
    runs = []

    def add(group: str, script: str, *options) -> None:
        if group in groups:
            runs.append((group, [script, *map(str, options)]))

    for rows in sizes:
        for kind in SMALL:
            add("rows", "write_rows.py", "--kind", kind, "--rows", rows)
            for mode in ("view", "object"):
                add("rows", "read_rows.py", "--kind", kind, "--rows", rows, "--mode", mode)
        if rows <= 1_000_000:
            for kind in ("imu", "ticks", "joints"):
                add("batch", "write_batch.py", "--kind", kind, "--rows", rows)
            for kind in ("imu", "joints", "camera_info"):
                add("pandas", "read_pandas.py", "--kind", kind, "--rows", rows)
        add("sequence", "read_sequence.py", "--rows", rows)
        add("windows", "read_windows.py", "--rows", rows)
        add("threads", "read_threads.py", "--rows", rows)
        add("extractor", "extractor.py", "--rows", rows)
    for kind, rows in (("laser", args.laser_rows), ("lidar", args.lidar_rows)):
        add("lists", "write_rows.py", "--kind", kind, "--rows", rows)
        for mode in ("view", "object"):
            add("lists", "read_rows.py", "--kind", kind, "--rows", rows, "--mode", mode)
    add("topics", "write_topics.py", "--topics", 100, "--rows", 10_000)
    for image_format in ("png", "jpeg"):
        add("images", "write_images.py", "--format", image_format, "--frames", args.frames)
        for cameras in (1, 4, 8):
            add("images", "read_images.py", "--format", image_format, "--frames", args.frames, "--cameras", cameras)
    add("latency", "latency.py", "--rows", sizes[0])
    return runs


def seeds() -> list:
    what = []
    if groups & {"rows", "pandas", "sequence", "windows", "extractor", "latency"}:
        what.append("small")
    if "threads" in groups:
        what.append("threads")
    if "lists" in groups:
        what += ["laser", "lidar"]
    if "images" in groups:
        what += ["png", "jpeg"]
    return what


def server_pid():
    command = ["lsof", "-nP", f"-iTCP:{args.port}", "-sTCP:LISTEN", "-t"]
    try:
        found = subprocess.run(command, capture_output=True, text=True)
    except FileNotFoundError:
        return None
    pids = found.stdout.split()
    return pids[0] if pids else None


def server_cpu(pid) -> float:
    if pid is None:
        return 0.0
    stat = Path(f"/proc/{pid}/stat")
    if stat.exists():
        fields = stat.read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    clock = subprocess.run(["ps", "-o", "time=", "-p", pid], capture_output=True, text=True, check=True).stdout.strip()
    days, _, clock = clock.rpartition("-")
    seconds = 0.0
    for part in clock.split(":"):
        seconds = seconds * 60 + float(part)
    return seconds + 86_400 * int(days or 0)


def wait_idle(pid) -> None:
    if pid is None:
        return
    last = server_cpu(pid)
    for _ in range(30):
        time.sleep(1)
        now = server_cpu(pid)
        if now - last < 0.03:
            return
        last = now


def child_env() -> dict:
    env = {key: value for key, value in os.environ.items() if key not in ("PYTHONPATH", "PYTHONHOME")}
    env.update(MOSAICO_HOST=args.host, MOSAICO_PORT=str(args.port), BENCH_DATA=str(DATA))
    return env


def step(command: list, log) -> None:
    log.write(f"$ {' '.join(command)}\n")
    child = subprocess.Popen(command, cwd=HERE, env=child_env(), stdout=subprocess.PIPE, text=True)
    for line in child.stdout:
        log.write(line)
        print(f"    {line}", end="", flush=True)
    if child.wait():
        sys.exit(f"{' '.join(command)} exited with {child.returncode}")


def slug(script_args: list) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "-", " ".join(script_args).replace(".py", "")).strip("-")


def launch(sdk: str, script_args: list, pid, log, profile=None) -> tuple:
    command = [str(args.old if sdk == "old" else args.new), "-B", "-u"]
    if profile is not None and args.profile == "python":
        command += ["-m", "pyinstrument", "-r", "pyisession", "-o", f"{profile}.pyisession"]
    command += script_args
    log.write(f"$ {' '.join(command)}\n")
    child = subprocess.Popen(command, cwd=HERE, env=child_env(), stdout=subprocess.PIPE, text=True)
    sampler = None
    if profile is not None and args.profile == "native":
        sample = ["sample", str(child.pid), "3600", "1", "-mayDie", "-file", f"{profile}.txt"]
        sampler = subprocess.Popen(sample, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    mark = server_cpu(pid)
    results = []
    for line in child.stdout:
        log.write(line)
        print(f"    {sdk}: {line}", end="", flush=True)
        now = server_cpu(pid)
        text = line.strip()
        match = ROWS_LINE.fullmatch(text)
        if match:
            results.append(
                {
                    "label": match["label"],
                    "rows": int(match["rows"].replace(",", "")),
                    "wall": float(match["wall"]),
                    "cpu": float(match["cpu"]),
                    "server_cpu": None if pid is None else round(now - mark, 2),
                }
            )
            mark = now
            continue
        match = VALUE_LINE.fullmatch(text)
        if match:
            results.append({"label": match["label"], match["unit"]: float(match["value"])})
    _, status, usage = os.wait4(child.pid, 0)
    if sampler is not None:
        sampler.wait()
    child.returncode = os.waitstatus_to_exitcode(status)
    if child.returncode:
        sys.exit(f"{' '.join(command)} exited with {child.returncode}")
    return results, usage.ru_maxrss / (2**20 if sys.platform == "darwin" else 2**10)


def median(records: list, key: str) -> float:
    return statistics.median(record[key] for record in records)


def summary(records: list) -> str:
    table = {}
    for record in records:
        if not record["warmup"]:
            key = (record["scenario"], record["label"])
            table.setdefault(key, {"old": [], "new": []})[record["sdk"]].append(record)
    lines = [
        "| scenario | measure | today | new | today / new | CPU today | CPU new "
        "| mosaicod CPU today | mosaicod CPU new | peak RSS today | peak RSS new |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for (scenario, label), runs in table.items():
        old, new = sides = runs["old"], runs["new"]
        unit = next(key for key in ("wall", "ms", "MB") if key in (old or new)[0])
        suffix = {"wall": "s", "ms": "ms", "MB": "MB"}[unit]
        value = tuple(f"{median(side, unit):.2f} {suffix}" if side else "-" for side in sides)
        ratio = f"{median(old, unit) / median(new, unit):.2f}x" if old and new and median(new, unit) else "-"
        cpu = server = ("-", "-")
        if unit == "wall":
            cpu = tuple(f"{median(side, 'cpu'):.2f} s" if side else "-" for side in sides)
            server = tuple(
                f"{median(side, 'server_cpu'):.2f} s" if side and side[0]["server_cpu"] is not None else "-"
                for side in sides
            )
        rss = tuple(f"{max(record['rss_mb'] for record in side):.0f} MB" if side else "-" for side in sides)
        lines.append(
            f"| {scenario} | {label} | {value[0]} | {value[1]} | {ratio} "
            f"| {cpu[0]} | {cpu[1]} | {server[0]} | {server[1]} | {rss[0]} | {rss[1]} |"
        )
    return "\n".join(lines) + "\n"


def environment(pid) -> str:
    probe = (
        "import sys, importlib.metadata as m; print('Python', sys.version.split()[0], *(f'{name} {m.version(name)}' "
        "for name in ('mosaicolabs', 'pyarrow', 'pydantic', 'pydantic-core', 'numpy', 'pandas', 'pillow')))"
    )
    lines = []
    for sdk, python in (("old", args.old), ("new", args.new)):
        found = subprocess.run([str(python), "-I", "-B", "-c", probe], capture_output=True, text=True, check=True)
        lines.append(f"{sdk}: {found.stdout.strip()} ({python})")
    build = HERE.parent / "target" / "bench2" / "BUILD.txt"
    if build.exists():
        lines += build.read_text().splitlines()
    if pid is not None:
        files = subprocess.run(["lsof", "-p", pid, "-a", "-d", "txt", "-Fn"], capture_output=True, text=True)
        binary = next(line[1:] for line in files.stdout.splitlines() if line.startswith("n/"))
        version = subprocess.run([binary, "--version"], capture_output=True, text=True).stdout.splitlines()
        lines.append(f"mosaicod: {' | '.join(' '.join(line.split()) for line in version if line.strip())} ({binary}, same machine)")
    cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string", "hw.ncpu", "hw.memsize"], capture_output=True, text=True)
    brand, cores, memory = cpu.stdout.split("\n")[:3]
    system = subprocess.run(["sw_vers", "-productVersion"], capture_output=True, text=True).stdout.strip()
    lines.append(f"machine: {brand}, {cores} cores, {int(memory) // 2**30} GB, macOS {system}")
    lines.append(f"options: {' '.join(sys.argv[1:]) or '-'}")
    return "\n".join(lines) + "\n"


runs = plan()
what = seeds()
if args.dry_run:
    print(f"data: {DATA} ({'ready' if (DATA / 'frames.npy').exists() else 'to prepare'})")
    counts = f"rows {args.rows}, laser {args.laser_rows}, lidar {args.lidar_rows}, frames {args.frames}"
    print(f"seed with today's SDK: {', '.join(what) or '-'} ({counts})")
    for group, script_args in runs:
        print(f"{group:10} {' '.join(script_args)}")
    used = "both SDKs" if len(sdks) == 2 else f"the {sdks[0]} SDK"
    if args.profile:
        how = f"{used}, pyinstrument" if args.profile == "python" else "the new SDK, macOS sample"
        print(f"{len(runs)} scenarios, each run once with {how}")
    else:
        print(f"{len(runs)} scenarios, each run with {used}: 1 warm-up + {args.repeat} runs (1 run from 10M rows)")
    print(f"results: {args.out}")
    sys.exit()

pid = server_pid()
if pid is None:
    print(f"no mosaicod listening on port {args.port}: mosaicod CPU not measured")
args.out.mkdir(parents=True, exist_ok=True)
(args.out / "env.txt").write_text(environment(pid))
profiles = args.out / "profiles"
if args.profile:
    profiles.mkdir(exist_ok=True)
records = []
with (args.out / "run.log").open("w") as log, (args.out / "results.jsonl").open("w") as out:
    try:
        if not (DATA / "frames.npy").exists():
            step([str(args.new), "-B", "-u", "_prepare.py"], log)
        if what:
            seed = ["_seed.py", "--what", ",".join(what), "--rows", args.rows, "--frames", str(args.frames)]
            seed += ["--laser-rows", str(args.laser_rows), "--lidar-rows", str(args.lidar_rows)]
            step([str(args.old), "-B", "-u", *seed], log)
        for number, (group, script_args) in enumerate(runs, 1):
            big = "--rows" in script_args and int(script_args[script_args.index("--rows") + 1]) >= 10_000_000
            schedule = [] if big else [(sdk, True) for sdk in sdks]
            for repeat in range(1 if big else args.repeat):
                schedule += [(sdk, False) for sdk in (sdks if repeat % 2 == 0 else sdks[::-1])]
            if args.profile:
                schedule = [(sdk, False) for sdk in (sdks if args.profile == "python" else ("new",))]
            print(f"[{number}/{len(runs)}] {' '.join(script_args)}", flush=True)
            for sdk, warmup in schedule:
                wait_idle(pid)
                profile = profiles / f"{sdk}--{slug(script_args)}" if args.profile else None
                results, rss = launch(sdk, script_args, pid, log, profile)
                for result in results:
                    record = {"group": group, "scenario": " ".join(script_args), "sdk": sdk, "warmup": warmup}
                    if args.profile:
                        record["profile"] = args.profile
                    record.update(rss_mb=round(rss, 1), **result)
                    records.append(record)
                    out.write(json.dumps(record) + "\n")
                out.flush()
        for session in sorted(profiles.glob("*.pyisession")):
            python = args.old if session.name.startswith("old--") else args.new
            for renderer, suffix in (("html", ".html"), ("text", ".txt")):
                render = [str(python), "-I", "-B", "-m", "pyinstrument", "--load", str(session), "-r", renderer]
                render += ["--show", "*/mosaicolabs/*"]
                subprocess.run([*render, "-o", str(session.with_suffix(suffix))], check=True)
            with session.open("rb") as raw, gzip.open(f"{session}.gz", "wb") as packed:
                shutil.copyfileobj(raw, packed)
            session.unlink()
    finally:
        text = summary(records)
        (args.out / "summary.md").write_text(text)
        print(f"\n{text}\nresults: {args.out}")
