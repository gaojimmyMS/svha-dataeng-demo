# Ward Admissions practice lab

Offline data-engineering practice for the [GitHub Copilot for SVHA data engineers](https://gaojimmyms.github.io/SVHA-dataeng-pack/) pack.

A fictional daily load moves synthetic admissions through **bronze → silver → gold**. The job reports success in both modes, but **Practice** contains two seeded defects. Find them by reconciling against what landed.

All data is synthetic. Patient references are made-up tokens. This is not a St Vincent's Health Australia system, dataset or business rule.

## Requirements

Python 3.10 or later, standard library only. No `pip install`, cloud account or Fabric capacity is needed. On macOS or Linux, use `python3` if `python` is not found.

## Quick start (15 minutes)

```text
python pipeline.py practice
python pipeline.py reference
python reconcile.py practice
python reconcile.py reference
python -m unittest test_baseline -v
```

1. Compare the gold tables from both modes. Both runs report `Succeeded`.
2. Run the reconciliation. Which checks fail in Practice, and which pass even though the numbers are wrong?
3. Read `incremental_filter` and `deduplicate` in `pipeline.py`. Explain each defect in one sentence.

Switching from Practice to Reference changes the implementation; it is not a retry.

## Files

| File | Purpose |
|---|---|
| `data/admissions_batch1.csv`, `data/admissions_batch2.csv` | Two synthetic landed batches, including a late-arriving row and a resent duplicate |
| `pipeline.py` | Bronze, silver and gold layers with `practice` and `reference` modes |
| `reconcile.py` | Six reconciliation checks (R1–R6); exits 1 if any fail |
| `test_baseline.py` | Two baseline unit tests that pass in both modes |
| `fabric/ward_admissions_notebook.py` | Reference logic as PySpark cells for a Fabric Lakehouse notebook. Not run by the lab (verify before use) |

Answers are in the pack's [Start learning](https://gaojimmyms.github.io/SVHA-dataeng-pack/before-the-session.html#check-your-results) page.
