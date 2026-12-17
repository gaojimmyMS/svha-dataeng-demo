"""Reconcile the fictional Ward Admissions load against what landed in bronze.

Usage: python reconcile.py practice|reference
Exits 1 if any check fails. Local files only; this is not evidence about a Fabric Lakehouse.
"""
import sys

from pipeline import BATCHES, run_pipeline

REQUIRED = ("admission_id", "patient_ref", "ward", "admitted_at", "loaded_at")


def checks(result):
    bronze, silver, gold = result["bronze"], result["silver"], result["gold"]
    silver_ids = [r["admission_id"] for r in silver]
    batch2_ids = {r["admission_id"] for r in bronze if r["batch"] == BATCHES[1]}
    bronze_ids = {r["admission_id"] for r in bronze}
    return [
        ("R1", "Late-arriving rows loaded", batch2_ids <= set(silver_ids),
         f"missing from silver: {sorted(batch2_ids - set(silver_ids)) or 'none'}"),
        ("R2", "Distinct admissions preserved", len(bronze_ids) == len(silver),
         f"bronze distinct {len(bronze_ids)}, silver rows {len(silver)}"),
        ("R3", "No duplicate admission_id in silver", len(silver_ids) == len(set(silver_ids)),
         f"{len(silver_ids) - len(set(silver_ids))} duplicates"),
        ("R4", "Gold total equals silver rows", sum(g["admissions"] for g in gold) == len(silver),
         f"gold {sum(g['admissions'] for g in gold)}, silver {len(silver)}"),
        ("R5", "Required columns non-null in silver", all(r.get(c) for r in silver for c in REQUIRED),
         "checked " + ", ".join(REQUIRED)),
        ("R6", "Load reported success", result["status"] == "Succeeded", result["status"]),
    ]


def main(argv):
    mode = argv[1] if len(argv) > 1 else "practice"
    results = checks(run_pipeline(mode))
    for cid, name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {cid} {name} ({detail})")
    passed = sum(ok for *_, ok, _ in results)
    print(f"[{mode}] {passed}/{len(results)} checks passed")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
