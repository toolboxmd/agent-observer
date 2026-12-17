"""Run unittest modules concurrently, with one interpreter per module."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def run(path):
    module = ".".join(path.relative_to(ROOT).with_suffix("").parts)
    return subprocess.run([sys.executable, "-m", "unittest", module],
                          cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


if __name__ == "__main__":
    modules = sorted((ROOT / "tests").rglob("test*.py"), key=lambda p: -p.stat().st_size)
    with ThreadPoolExecutor(max_workers=min(8, os.cpu_count() or 1)) as pool:
        results = list(pool.map(run, modules))
    for module, result in zip(modules, results):
        if result.returncode:
            print(module.name, result.stdout.decode(errors="replace"))
    failures = sum(bool(r.returncode) for r in results)
    print(f"{len(modules)} modules, {failures} failed")
    sys.exit(int(bool(failures) or not modules))
