"""X2.1: run the nightly script on two days, then list what nobody learns.

Start in the repository's top folder, with the bakery data made
(python scripts/make_data.py), and run:

    python practice/ch02_nobody_learns.py

The loop below runs scripts/ch02_nightly_script.py for 2026-09-08 and
2026-09-23 and prints what a person would see. Your part is GAPS: one
(what nobody learns, chapter) pair for each thing the failed morning
leaves unknown, using the chapter of this book that teaches the Airflow answer.
"""

import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "ch02_nightly_script.py"

# TODO: fill this in, for example ("nobody is told the run failed", 99),
# with the real chapter number in place of 99.
GAPS: list[tuple[str, int]] = []

for day in ("2026-09-08", "2026-09-23"):
    result = subprocess.run([sys.executable, str(SCRIPT), day],
                            capture_output=True, text=True)
    print(f"{day}: exit code {result.returncode}")
    print(result.stdout, end="")
    if result.stderr:
        print(result.stderr.strip().splitlines()[-1])

print()
for what, chapter in GAPS:
    print(f"chapter {chapter:>2}: {what}")
print(f"{len(GAPS)} gaps listed")
