"""Fictional Ward Admissions daily load (bronze -> silver -> gold).

Synthetic training data only. Not a St Vincent's Health Australia system or business rule.
Modes:
  reference - intended behaviour
  practice  - contains two seeded defects for you to find
"""
import csv
import sys
from collections import Counter
from pathlib import Path

DATA = Path(__file__).parent / "data"
BATCHES = ["admissions_batch1.csv", "admissions_batch2.csv"]
MODES = ("practice", "reference")


def read_batch(name):
    with open(DATA / name, newline="", encoding="utf-8") as f:
        return [dict(row, batch=name) for row in csv.DictReader(f)]


def load_bronze():
    """Append every batch exactly as it landed."""
    return [row for name in BATCHES for row in read_batch(name)]


def incremental_filter(rows, previous, mode):
    """Select new rows from an incremental batch using a watermark."""
    if mode == "practice":
        watermark = max(r["admitted_at"] for r in previous)
        return [r for r in rows if r["admitted_at"] > watermark]
    watermark = max(r["loaded_at"] for r in previous)
    return [r for r in rows if r["loaded_at"] > watermark]


def deduplicate(rows, mode):
    """Keep one row per business key, preferring the latest load."""
    latest = {}
    for r in sorted(rows, key=lambda r: r["loaded_at"]):
        if mode == "practice":
            key = (r["patient_ref"], r["admitted_at"][:10])
        else:
            key = r["admission_id"]
        latest[key] = r
    return sorted(latest.values(), key=lambda r: r["admission_id"])


def build_silver(bronze, mode):
    batch1 = [r for r in bronze if r["batch"] == BATCHES[0]]
    batch2 = [r for r in bronze if r["batch"] == BATCHES[1]]
    return deduplicate(batch1 + incremental_filter(batch2, batch1, mode), mode)


def build_gold(silver):
    counts = Counter((r["admitted_at"][:10], r["ward"]) for r in silver)
    return [
        {"admit_date": d, "ward": w, "admissions": n}
        for (d, w), n in sorted(counts.items())
    ]


def run_pipeline(mode="practice"):
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    bronze = load_bronze()
    silver = build_silver(bronze, mode)
    gold = build_gold(silver)
    return {"mode": mode, "status": "Succeeded", "bronze": bronze, "silver": silver, "gold": gold}


def main(argv):
    mode = argv[1] if len(argv) > 1 else "practice"
    result = run_pipeline(mode)
    print(f"[{mode}] Load complete: {len(result['silver'])} silver rows. Status: {result['status']}")
    print("admit_date  ward    admissions")
    for g in result["gold"]:
        print(f"{g['admit_date']}  {g['ward']}  {g['admissions']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
