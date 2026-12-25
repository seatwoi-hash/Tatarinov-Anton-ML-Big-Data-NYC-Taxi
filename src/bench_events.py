"""По журналам Spark определяет, сколько записей и байтов прочитано за каждый запуск."""
import csv
import json
from pathlib import Path

OUT = Path("artifacts/benchmark")


def extract(path):
    groups, stats = {}, {}
    with path.open() as stream:
        for line in stream:
            event = json.loads(line)
            if event["Event"] == "SparkListenerApplicationStart":
                if not event["App Name"].startswith("Taxi benchmark "):
                    return {}
            elif event["Event"] == "SparkListenerStageSubmitted":
                group = event["Properties"].get("spark.jobGroup.id")
                stage = event["Stage Info"]["Stage ID"]
                groups[stage] = group
            elif event["Event"] == "SparkListenerTaskEnd":
                stage = event["Stage ID"]
                group = groups.get(stage)
                metrics = event["Task Metrics"]["Input Metrics"]
                if not group or not metrics["Records Read"]:
                    continue
                # Берём только первый этап чтения, чтобы не учитывать последующее заполнение кеша.
                row = stats.setdefault(group, dict(group=group, application=path.name, stage=stage,
                                                    tasks=0, input_bytes=0, input_records=0))
                if row["stage"] == stage:
                    row["tasks"] += 1
                    row["input_bytes"] += metrics["Bytes Read"]
                    row["input_records"] += metrics["Records Read"]
    return stats


if __name__ == "__main__":
    with (OUT / "runs.csv").open() as f:
        keys = [f"{r['variant']}_{r['threads']}_{r['rep']}" for r in csv.DictReader(f)]
    stats = {}
    for path in sorted(Path("artifacts/year/events").glob("local-*"), reverse=True):
        if not path.name.endswith("inprogress"):
            for key, row in extract(path).items():
                stats.setdefault(key, row)
        if set(keys) <= stats.keys():
            break
    with (OUT / "stages.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=next(iter(stats.values())).keys())
        writer.writeheader()
        for key in keys:
            if key not in stats and key.startswith("cached_"):
                continue
            writer.writerow(stats[key])
