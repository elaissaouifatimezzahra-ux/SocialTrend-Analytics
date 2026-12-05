"""Build the pinned runtime offline, retaining logs and enforcing a disk guard.

Run fetch-artifacts.ps1 first. The session baseline must already exist; this
script never resets the authorized 3 GiB budget or cleans Docker resources.
"""

import json
from pathlib import Path
import shutil
import subprocess
import time


ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "infrastructure/runtime/spark"


def main():
    baseline = json.loads((EVIDENCE / "baseline.json").read_text(encoding="utf-8-sig"))
    initial_free = shutil.disk_usage(ROOT).free
    if initial_free < 12 * 1024**3 or baseline["DiskFreeBytes"] - initial_free > 2.75 * 1024**3:
        raise SystemExit("Insufficient disk budget; no Docker cleanup performed")
    shutil.copyfile(ROOT / "infrastructure/spark/artifacts.dockerignore", EVIDENCE / ".dockerignore")
    arguments = ["docker", "buildx", "build", "--load", "--platform", "linux/amd64", "--network", "none",
                 "--provenance=false", "--build-context", "artifacts=" + str(EVIDENCE),
                 "--tag", "socialtrend/spark:3.5.10-python311", "--progress", "plain", str(ROOT / "infrastructure/spark")]
    samples = []
    with (EVIDENCE / "build.log").open("w", encoding="utf-8") as log:
        process = subprocess.Popen(arguments, stdout=log, stderr=subprocess.STDOUT)
        while process.poll() is None:
            free = shutil.disk_usage(ROOT).free
            growth = max(0, baseline["DiskFreeBytes"] - free)
            samples.append({"time": time.time(), "free_bytes": free, "growth_bytes": growth})
            if growth > 2.75 * 1024**3 or free < 12 * 1024**3:
                process.terminate()
                process.wait(timeout=30)
                raise SystemExit("Build cancelled by disk guard; no cleanup performed")
            time.sleep(2)
    (EVIDENCE / "build-disk-samples.json").write_text(json.dumps(samples, indent=2) + "\n")
    if process.returncode:
        raise SystemExit(f"Build failed ({process.returncode}); inspect {EVIDENCE / 'build.log'}")
    print("Build completed. Verify image digest before changing the Compose pin.")


if __name__ == "__main__":
    main()
