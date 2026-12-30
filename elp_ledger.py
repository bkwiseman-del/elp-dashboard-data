#!/usr/bin/env python3
"""
ELP inspection ledger.

WHY THIS EXISTS
FMCSA's public files only contain inspections for carriers that are currently
ACTIVE. When a carrier goes inactive, all of its inspections disappear, so a
count rebuilt from scratch every night shrinks over time. The ledger remembers
every inspection with an ELP violation (49 CFR 391.11(b)(2)).

WHEN A RECORD DISAPPEARS FROM FMCSA'S FILE
  * Inspection still in the file, ELP violation gone  -> removed for cause (DataQs). Drop it.
  * Inspection gone, carrier still active             -> removed for cause (DataQs). Drop it.
  * Inspection gone, carrier no longer active         -> KEEP it ("retained").
  * Older than FMCSA's 3-year public window           -> KEEP it ("retained").
Drops wait GRACE_DAYS so one bad download cannot erase records. If a retained
carrier becomes active again, its records are re-tested by the same rules.

FILES
  elp_ledger.csv  one row per inspection
  elp_legacy.json counts lost before the ledger existed (state/month totals only,
                  reconstructed from this repo's daily history, less DataQs share)
"""
import csv
import json
import os
import subprocess
import time
from collections import defaultdict
from datetime import date, datetime

LEDGER_FILE = "elp_ledger.csv"
LEGACY_FILE = "elp_legacy.json"
FIELDS = ["inspection_id", "state", "report_number", "dot_number", "insp_date",
          "total", "oos", "status", "missing_since"]
GRACE_DAYS = 7
WINDOW_DAYS = 1050          # FMCSA publishes ~3 years; stay inside that
MAX_MISSING_SHARE = 0.05    # more than this vanishing overnight = bad download
CENSUS_URL = "https://data.transportation.gov/resource/az4n-8mr2.json"


def load_ledger(path=LEDGER_FILE):
    ledger = {}
    if os.path.exists(path):
        with open(path, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                r["total"], r["oos"] = int(r["total"]), int(r["oos"])
                ledger[r["inspection_id"]] = r
    return ledger


def save_ledger(ledger, path=LEDGER_FILE):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, FIELDS, lineterminator="\n")
        w.writeheader()
        for k in sorted(ledger):
            w.writerow(ledger[k])


def load_legacy(path=LEGACY_FILE):
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return {"cutoff": "00000000", "counts": {}}


def census_status(dots):
    """Return {dot: status_code or 'NONE'}. DOTs we could not look up are left out."""
    out, dots = {}, sorted(dots)
    for i in range(0, len(dots), 200):
        batch = dots[i:i + 200]
        query = "select dot_number,status_code where dot_number in(%s) limit 5000" % ",".join(
            "'%s'" % d for d in batch)
        for attempt in range(5):
            r = subprocess.run(["curl", "-sS", "-m", "120", "-G", CENSUS_URL,
                                "--data-urlencode", "$query=" + query],
                               capture_output=True, text=True)
            try:
                rows = json.loads(r.stdout)
            except ValueError:
                rows = None
            if isinstance(rows, list):
                found = {x["dot_number"]: x.get("status_code") or "NONE" for x in rows}
                out.update({d: found.get(d, "NONE") for d in batch})
                break
            time.sleep(30)
        time.sleep(2)
    return out


def reconcile(ledger, current, dots_in_file, legacy, today=None, lookup=census_status):
    """
    Merge today's FMCSA records into the ledger. Mutates ledger and legacy.
      current:      {inspection_id: record} for ELP inspections in today's file
      dots_in_file: every DOT number with any inspection in today's file
    """
    today = today or date.today()
    stats = defaultdict(int)
    first_run = not ledger

    live = [k for k, r in ledger.items() if r["status"] == "active"]
    gone = [k for k in live if k not in current]
    if live and len(gone) / len(live) > MAX_MISSING_SHARE:
        raise SystemExit(f"✗ {len(gone):,} of {len(live):,} ledger records missing from "
                         "today's FMCSA file. Looks like a partial download. Aborting.")

    # 1. Add / refresh everything FMCSA publishes today
    for k, rec in current.items():
        if k not in ledger and not first_run:
            stats["added"] += 1
            # A pre-ledger record came back (carrier reactivated): it was already
            # counted in the legacy totals, so take it out of there.
            if rec["insp_date"] < legacy["cutoff"]:
                cell = legacy["counts"].get(rec["state"], {}).get(rec["insp_date"][:6])
                if cell:
                    cell["all"] = max(0, cell["all"] - rec["total"])
                    cell["oos"] = max(0, cell["oos"] - rec["oos"])
        ledger[k] = dict(rec, status="active", missing_since="")

    # 2. Same report re-issued under a new ID: drop the old copy
    keys = {(r["state"], r["report_number"], r["insp_date"]) for r in current.values()}
    for k in [k for k, r in ledger.items() if k not in current and
              (r["state"], r["report_number"], r["insp_date"]) in keys]:
        del ledger[k]
        stats["superseded"] += 1

    # 3. Decide what to do with everything FMCSA no longer publishes
    missing = {k: r for k, r in ledger.items() if k not in current}
    ask = {r["dot_number"] for r in missing.values()
           if r["status"] != "retained" and r["dot_number"] not in dots_in_file}
    status = lookup(ask) if ask else {}
    for k, r in missing.items():
        age = (today - datetime.strptime(r["insp_date"], "%Y%m%d").date()).days
        if age > WINDOW_DAYS:
            r["status"], r["missing_since"] = "retained", ""
            continue
        if r["dot_number"] in dots_in_file:
            carrier_active = True
        elif r["status"] == "retained":
            continue
        elif r["dot_number"] in status:
            carrier_active = status[r["dot_number"]] == "A"
        else:
            stats["lookup_failed"] += 1
            continue
        if not carrier_active:
            r["status"], r["missing_since"] = "retained", ""
            stats["newly_retained"] += 1
        elif not r["missing_since"]:
            r["missing_since"] = today.isoformat()
            stats["pending_removal"] += 1
        elif (today - date.fromisoformat(r["missing_since"])).days >= GRACE_DAYS:
            del ledger[k]
            stats["removed_for_cause"] += 1
    return dict(stats)
