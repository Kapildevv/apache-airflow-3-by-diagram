"""X2.1 solution: run the nightly script on two days, then list what nobody learns.

Start in the repository's top folder, with the bakery data made
(python scripts/make_data.py), and run:

    python solutions/ch02_nobody_learns.py

The loop runs scripts/ch02_nightly_script.py for 2026-09-08 (it works) and
2026-09-23 (it stops: Old Mill's file is in data/late/, not data/incoming/).
GAPS lists what nobody learns from that failure and the chapter that teaches
the Airflow answer.
"""

import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "ch02_nightly_script.py"

GAPS: list[tuple[str, int]] = [
    ("the script cannot say that one step must wait for another", 6),
    ("nobody is told that the 06:00 run failed", 18),
    ("nothing tries the run again", 18),
    ("nothing waits for Old Mill's late file", 17),
    ("no record shows which days ran and how each one ended", 5),
    ("there is no screen to look at", 5),
    # Chapter 18 clears and re-runs one failed day; chapter 12 fills in a range of missed days.
    ("after an outage, each missed day is another command to type, and none is recorded", 12),
]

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
