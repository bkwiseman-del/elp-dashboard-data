"""Rules for records that disappear from FMCSA's file. Run: python3 test_elp_ledger.py"""
import copy
from datetime import date, timedelta

import elp_ledger as L

D0 = date(2026, 12, 30)


def rec(i, dot, d="20260915", oos=1):
    return dict(inspection_id=i, state="TX", report_number="R" + i, dot_number=dot,
                insp_date=d, total=1, oos=oos)


base = {str(i): rec(str(i), str(i)) for i in range(100)}
alldots = {str(i) for i in range(100)}
without = {k: v for k, v in base.items() if k != "7"}


def fresh():
    return {}, {"cutoff": "20261230", "counts": {"TX": {"202609": {"oos": 5, "all": 6}}}}


def run(led, leg, cur, dots, day, status=None, fail=False):
    return L.reconcile(led, copy.deepcopy(cur), dots, leg, D0 + timedelta(days=day),
                       lambda ds: {} if fail else {d: (status or {}).get(d, "NONE") for d in ds})


# Carrier goes inactive: kept for good
led, leg = fresh()
run(led, leg, base, alldots, 0)
assert len(led) == 100
for day in range(1, 30):
    run(led, leg, without, alldots - {"7"}, day, {"7": "I"})
assert led["7"]["status"] == "retained"
# ...then reactivates and the record comes back: counted once
run(led, leg, base, alldots, 31)
assert led["7"]["status"] == "active" and len(led) == 100
assert leg["counts"]["TX"]["202609"]["oos"] == 5

# DataQs: carrier active, violation gone: removed after the grace period
led, leg = fresh()
run(led, leg, base, alldots, 0)
for day in range(1, 8):
    run(led, leg, without, alldots, day)
    assert "7" in led
run(led, leg, without, alldots, 8)
assert "7" not in led

# Whole inspection deleted, carrier's only one, census says active: removed
led, leg = fresh()
run(led, leg, base, alldots, 0)
for day in range(1, 9):
    run(led, leg, without, alldots - {"7"}, day, {"7": "A"})
assert "7" not in led

# Carrier reactivates but this violation does not return: removed
led, leg = fresh()
run(led, leg, base, alldots, 0)
run(led, leg, without, alldots - {"7"}, 1, {"7": "I"})
for day in range(2, 10):
    run(led, leg, without, alldots, day)
assert "7" not in led

# Census lookup down: nothing removed
led, leg = fresh()
run(led, leg, base, alldots, 0)
for day in range(1, 20):
    run(led, leg, without, alldots - {"7"}, day, fail=True)
assert "7" in led

# OOS downgraded through DataQs: updates right away
led, leg = fresh()
run(led, leg, base, alldots, 0)
run(led, leg, dict(base, **{"7": rec("7", "7", oos=0)}), alldots, 1)
assert led["7"]["oos"] == 0

# Pre-ledger record returns: legacy total gives it back, no double count
run(led, leg, dict(base, x=rec("x", "x")), alldots | {"x"}, 2)
assert leg["counts"]["TX"]["202609"] == {"oos": 4, "all": 5}

# Partial download: abort
try:
    run(led, leg, {k: base[k] for k in list(base)[:50]}, alldots, 3)
    raise AssertionError("should have aborted")
except SystemExit:
    pass

print("all ledger rules pass")
