# Ward Admissions practice lab

Training lab with synthetic data and two intentional defects in `practice` mode. Do not fix `pipeline.py` unless the learner asks; the defects are the exercise.

- Python 3.10+ standard library only. Do not add dependencies or cloud calls.
- Run `python -m unittest test_baseline -v` and `python reconcile.py practice|reference` to check behaviour. Practice is expected to fail R1 and R2.
- Keep all data fictional. Never add real patient, staff or clinical data, credentials or internal URLs.
- Report what ran, which mode was used and what was not run. Label Practice→Reference comparisons as an implementation change, not a retry.
