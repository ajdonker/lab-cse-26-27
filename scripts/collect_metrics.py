import csv
import json
import sys
import re
from pathlib import Path
from urllib.request import urlopen

# app_id = sys.argv[1]
# variant = sys.argv[2]
# runtime = float(sys.argv[3])
# mode = sys.argv[4] if len(sys.argv) > 4 else "end_to_end"
log_path = Path(sys.argv[1])
variant = sys.argv[2] if len(sys.argv) > 2 else "baseline"

log = log_path.read_text()


def extract(pattern):
    match = re.search(pattern, log, re.MULTILINE)

    if not match:
        raise ValueError(f"Missing benchmark information: {pattern}")

    return match.group(1)


app_id = extract(r"^Application ID:\s*(\S+)")
mode = extract(r"^Benchmark mode:\s*(\S+)")
runtime = float(extract(r"^Execution time:\s*([\d.eE+-]+) seconds"))
sample_fraction = float(extract(r"^Sample fraction:\s*([\d.]+)"))
seed = int(extract(r"^Sample seed:\s*(\d+)"))
partitions = int(extract(r"^Input partitions:\s*(\d+)"))
base_url = "http://localhost:18080/api/v1"
app_url = f"{base_url}/applications/{app_id}"

with urlopen(f"{app_url}/stages") as response:
    stages = json.load(response)

with urlopen(f"{app_url}/jobs") as response:
    jobs = json.load(response)

benchmark_jobs = [j for j in jobs if j.get("jobGroup") == "benchmark"]

benchmark_stage_ids = {
    stage_id for job in benchmark_jobs for stage_id in job["stageIds"]
}

preparation_stage_ids = {
    stage_id
    for job in jobs
    if job.get("jobGroup") == "preparation"
    for stage_id in job["stageIds"]
}

if benchmark_jobs:

    completed = [
        s
        for s in stages
        if s["status"] == "COMPLETE"
        and s["stageId"] in benchmark_stage_ids
        and s["stageId"] not in preparation_stage_ids
    ]

else:
    # Left for compatibility for non mode old version
    completed = [s for s in stages if s["status"] == "COMPLETE"]


def total(metric):
    return sum(s.get(metric, 0) for s in completed)


results = {
    "application_id": app_id,
    "variant": variant,
    "benchmark_mode": mode,
    "runtime_seconds": runtime,
    "completed_stages": len(completed),
    "input_bytes": total("inputBytes"),
    "shuffle_read_bytes": total("shuffleReadBytes"),
    "shuffle_write_bytes": total("shuffleWriteBytes"),
    "shuffle_read_records": total("shuffleReadRecords"),
    "shuffle_write_records": total("shuffleWriteRecords"),
    "memory_spilled_bytes": total("memoryBytesSpilled"),
    "disk_spilled_bytes": total("diskBytesSpilled"),
    "executor_runtime_ms": total("executorRunTime"),
    "executor_cpu_time_ns": total("executorCpuTime"),
    "gc_time_ms": total("jvmGcTime"),
    "sample_fraction": sample_fraction,
    "seed": seed,
    "input_partitions": partitions,
}

output = Path("benchmarks")
output.mkdir(exist_ok=True)

stages_dir = output / "stages"
stages_dir.mkdir(exist_ok=True)

# Save detailed stage information
with open(stages_dir / f"{app_id}.json", "w") as f:
    json.dump(stages, f, indent=4)

# Append benchmark measurements
csv_path = output / "results.csv"

new_file = not csv_path.exists() or csv_path.stat().st_size == 0

# Check for duplicates and incompatible CSV headers
if not new_file:
    with open(csv_path, newline="") as f:
        existing = csv.DictReader(f)

        if existing.fieldnames != list(results.keys()):
            raise ValueError("CSV header does not match the current metrics schema.")

        if any(row["application_id"] == app_id for row in existing):
            print(f"Application {app_id} already recorded.")
            sys.exit(0)

# Actually save the measurements
with open(csv_path, "a", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=results.keys())

    if new_file:
        writer.writeheader()

    writer.writerow(results)

# Display the measurements
for key, value in results.items():
    print(f"{key}: {value}")

print(f"\nResults saved to {csv_path}")
