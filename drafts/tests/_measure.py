import re
import subprocess
import sys
import time
from pathlib import Path

from mosaico_rs import MosaicoClient

PORT = 6726
SCRIPTS = {"1.py": "encoder_ticks_old", "2.py": "encoder_ticks_new", "3.py": "imu_old", "4.py": "imu_new"}
LINE = re.compile(r"(write|read) +[\d,]+ rows: ([\d.]+) s, CPU ([\d.]+) s")


def output(*args: str) -> str:
    return subprocess.run(args, capture_output=True, text=True, check=True).stdout


def server_cpu(pid: str) -> float:
    days, _, clock = output("ps", "-o", "time=", "-p", pid).strip().rpartition("-")
    seconds = 0.0
    for part in clock.split(":"):
        seconds = seconds * 60 + float(part)
    return seconds + 86_400 * int(days or 0)


def wait_idle(pid: str) -> None:
    last = server_cpu(pid)
    for _ in range(30):
        time.sleep(2)
        now = server_cpu(pid)
        if now - last < 0.05:
            return
        last = now


pid = output("lsof", "-nP", f"-iTCP:{PORT}", "-sTCP:LISTEN", "-t").split()[0]
table = []
for script, sequence in SCRIPTS.items():
    with MosaicoClient.connect("localhost", PORT) as client:
        if client.sequence_exists(sequence):
            client.sequence_delete(sequence)
    wait_idle(pid)
    mark = server_cpu(pid)
    command = [sys.executable, "-u", "-B", str(Path(__file__).with_name(script))]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as child:
        assert child.stdout is not None
        for line in child.stdout:
            match = LINE.match(line)
            if match:
                now = server_cpu(pid)
                phase, wall, cpu = match.groups()
                table.append((script, phase, float(wall), float(cpu), now - mark))
                mark = now
            print(f"{script} {line}", end="", flush=True)
    if child.returncode:
        sys.exit(f"{script} exited with {child.returncode}")

print("\n| script | phase | time | client CPU | mosaicod CPU | client cores | mosaicod cores |")
print("|---|---|---|---|---|---|---|")
for script, phase, wall, cpu, server in table:
    cores = f"{cpu / wall:.2f} | {server / wall:.2f}" if wall else "- | -"
    print(f"| {script} | {phase} | {wall:.1f} s | {cpu:.1f} s | {server:.1f} s | {cores} |")
