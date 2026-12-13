"""Versions of the lake's monthly folders: history, lineage, and rollback without copying data.

Every batch layer is rebuilt one month at a time and the builders replace a month's files by
deleting the old ones and renaming the new ones in. Before a rebuild, snapshot() hardlinks the
month's current files into _versions/, so the old version costs no disk until it is pruned, and
the builders need no change. Each version is one JSON line in _versions/<layer>.jsonl:

    version, action (baseline | untracked | build | restore), run_id, created_utc,
    files, rows (Parquet footers), bytes, fingerprint (sha256 of file names and sizes),
    snapshot (folder under _versions/, once taken), parent, upstream ({layer: version} used), note

    Input : <lake>/<layer folder>/year=Y/month=M (or job=YYYY-MM for the Silver quarantine)
    Output: <lake>/_versions/<layer>.jsonl, <lake>/_versions/<layer>/<month>/v<N>/

    python src/batch/lake_versions.py list --layer gold_hourly --month 2026-10
    python src/batch/lake_versions.py diff --layer silver --month 2026-10 1 2 --by dq_status
    python src/batch/lake_versions.py restore --layer gold_hourly --month 2026-10 --version 1
    python src/batch/lake_versions.py rollback-run --run-id late_data_2026_12_01      (dry run)
    python src/batch/lake_versions.py prune --keep 2                                   (dry run)
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys

import pyarrow.parquet as pq

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import LAKE as DEFAULT_LAKE

LAYERS = {
    "near_silver": "near_silver_compact/year={y}/month={m}",
    "silver": "silver/measurements/year={y}/month={m}",
    "silver_conflicts": "silver/conflicts/job={key}",
    "silver_quarantine": "silver/quarantine/job={key}",
    "gold_hourly": "gold/station_hourly/year={y}/month={m}",
    "aqi_hourly": "gold/station_hourly_aqi/year={y}/month={m}",
    "daily": "gold/station_daily/year={y}/month={m}",
    "daily_aqi": "gold/station_daily_aqi/year={y}/month={m}",
}


class Versions:
    def __init__(self, lake=DEFAULT_LAKE):
        self.lake = Path(lake)
        self.root = self.lake / "_versions"

    # -- paths and state ---------------------------------------------------------------------
    def month_dir(self, layer, month):
        y, m = month.split("-")
        return self.lake / LAYERS[layer].format(y=int(y), m=int(m), key=month)

    def log_path(self, layer):
        return self.root / f"{layer}.jsonl"

    def history(self, layer, month=None):
        path = self.log_path(layer)
        if not path.exists():
            return []
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        return [r for r in rows if month is None or r["month"] == month]

    def current(self, layer, month):
        h = self.history(layer, month)
        return h[-1] if h else None

    def _append(self, entry):
        self.root.mkdir(parents=True, exist_ok=True)
        with self.log_path(entry["layer"]).open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")
        return entry

    def _rewrite(self, layer, rows):
        tmp = self.log_path(layer).with_suffix(".jsonl.tmp")
        tmp.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
        tmp.replace(self.log_path(layer))

    @staticmethod
    def describe(folder):
        """files, rows, bytes and fingerprint of a folder's files (rows from Parquet footers)."""
        files = sorted(f for f in folder.iterdir() if f.is_file()) if folder.is_dir() else []
        parquet = [f for f in files if f.suffix == ".parquet"]
        sizes = [(f.name, f.stat().st_size) for f in files]
        return {"files": len(parquet),
                "rows": sum(pq.ParquetFile(f).metadata.num_rows for f in parquet),
                "bytes": sum(s for _, s in sizes),
                "fingerprint": hashlib.sha256("\n".join(f"{n}:{s}" for n, s in sizes).encode()).hexdigest()}

    def _entry(self, layer, month, action, run_id, state, parent, **extra):
        return {"layer": layer, "month": month, "version": (parent or 0) + 1, "action": action,
                "run_id": run_id, "created_utc": datetime.now(timezone.utc).isoformat(), **state,
                "snapshot": None, "parent": parent, "upstream": extra.pop("upstream", None) or {},
                "note": extra.pop("note", None), **extra}

    # -- operations ------------------------------------------------------------------------
    def snapshot(self, layer, month, run_id="baseline", note=None):
        """Keep the month's current files as a version (hardlinks); returns that version.
        With no history the current files become the baseline; files changed outside this
        log become an 'untracked' version, so nothing on disk is ever lost to a rebuild."""
        folder = self.month_dir(layer, month)
        state = self.describe(folder)
        cur = self.current(layer, month)
        if cur is None or cur["fingerprint"] != state["fingerprint"]:
            action = "baseline" if cur is None else "untracked"
            cur = self._append(self._entry(layer, month, action, run_id if cur is None else None, state,
                                           cur["version"] if cur else None, note=note))
        if cur["snapshot"] is None and state["files"]:
            rel = Path(layer) / month / f"v{cur['version']}"
            dst = self.root / rel
            if dst.exists():
                shutil.rmtree(dst)
            dst.mkdir(parents=True)
            for f in folder.iterdir():
                if f.is_file():
                    os.link(f, dst / f.name)
            rows = self.history(layer)
            for r in rows:
                if r["month"] == month and r["version"] == cur["version"]:
                    r["snapshot"] = cur["snapshot"] = str(rel)
            self._rewrite(layer, rows)
        return cur

    def record(self, layer, month, run_id, upstream=None, note=None, **extra):
        """After a build: a new version when the month's files differ from the current one."""
        state = self.describe(self.month_dir(layer, month))
        cur = self.current(layer, month)
        if cur is not None and cur["fingerprint"] == state["fingerprint"]:
            return cur
        return self._append(self._entry(layer, month, "build", run_id, state, cur["version"] if cur else None,
                                        upstream=upstream, note=note, **extra))

    def restore(self, layer, month, version, run_id=None):
        """Put version N back in place; the version being replaced is snapshotted first."""
        self.snapshot(layer, month)
        target = next((r for r in self.history(layer, month) if r["version"] == version), None)
        if target is None or (target["snapshot"] is None and target["files"]):
            raise ValueError(f"{layer} {month}: no snapshot of version {version}")
        folder = self.month_dir(layer, month)
        stage = folder.with_name(folder.name + ".restore")
        if stage.exists():
            shutil.rmtree(stage)
        stage.mkdir(parents=True)
        for f in (self.root / target["snapshot"]).iterdir() if target["snapshot"] else []:   # empty month
            os.link(f, stage / f.name)
        if folder.exists():
            for f in folder.iterdir():
                if f.is_file():
                    f.unlink()
        folder.mkdir(parents=True, exist_ok=True)
        for f in stage.iterdir():
            f.rename(folder / f.name)
        stage.rmdir()
        cur = self.current(layer, month)
        entry = self._entry(layer, month, "restore", run_id, self.describe(folder), cur["version"],
                            restored_version=version)
        entry["snapshot"] = target["snapshot"]
        return self._append(entry)

    def rollback_run(self, run_id, apply=False):
        """Every layer-month that run_id built goes back to the version before its first build."""
        plan = []
        for layer in LAYERS:
            for month in sorted({r["month"] for r in self.history(layer) if r["run_id"] == run_id}):
                h = self.history(layer, month)
                first = next(r for r in h if r["run_id"] == run_id and r["action"] == "build")
                if first["parent"] is not None:
                    plan.append((layer, month, first["parent"]))
        if apply:
            for layer, month, version in plan:
                self.restore(layer, month, version, run_id=f"rollback:{run_id}")
        return plan

    def prune(self, keep=2, apply=False):
        """Snapshots beyond the current version and the `keep` before it (dry run by default)."""
        drop = []
        for layer in LAYERS:
            by_month = {}
            for r in self.history(layer):
                by_month.setdefault(r["month"], []).append(r)
            for month, h in by_month.items():
                cur = h[-1]
                kept = {cur.get("snapshot")} | {r["snapshot"] for r in h[:-1][-keep:]} if keep else {cur.get("snapshot")}
                drop += [(layer, month, r["snapshot"]) for r in h[:-1]
                         if r["snapshot"] and r["snapshot"] not in kept and (self.root / r["snapshot"]).exists()]
        if apply:
            for _, _, rel in drop:
                shutil.rmtree(self.root / rel)
        return drop

    def diff(self, layer, month, a, b, by=None):
        """Rows, files and bytes of two versions, and counts by one column when asked."""
        out = {}
        for v in (a, b):
            r = next((x for x in self.history(layer, month) if x["version"] == v), None)
            if r is None:
                raise ValueError(f"{layer} {month}: no version {v}")
            folder = self.root / r["snapshot"] if r["snapshot"] else self.month_dir(layer, month)
            if r["snapshot"] is None and r is not self.current(layer, month):
                raise ValueError(f"{layer} {month}: version {v} has no snapshot")
            out[v] = {k: r[k] for k in ("rows", "files", "bytes", "run_id", "action")}
            if by:
                counts = {}
                for f in sorted(folder.glob("*.parquet")):
                    col = pq.read_table(f, columns=[by])[by].value_counts()
                    for item in col.to_pylist():
                        counts[str(item["values"])] = counts.get(str(item["values"]), 0) + item["counts"]
                out[v][f"by_{by}"] = counts
        out["rows_change"] = out[b]["rows"] - out[a]["rows"]
        return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=["list", "snapshot", "record", "diff", "restore", "rollback-run", "prune"])
    p.add_argument("versions", nargs="*", type=int, help="diff: two version numbers")
    p.add_argument("--layer", choices=list(LAYERS))
    p.add_argument("--month", help="YYYY-MM")
    p.add_argument("--months", nargs="*", default=[], help="snapshot/record: several months")
    p.add_argument("--run-id")
    p.add_argument("--version", type=int, help="restore: the version to put back")
    p.add_argument("--by", help="diff: count rows by this column (e.g. dq_status)")
    p.add_argument("--keep", type=int, default=2, help="prune: earlier versions kept besides the current one")
    p.add_argument("--apply", action="store_true", help="rollback-run/prune: do it (default: show the plan)")
    p.add_argument("--lake", default=str(DEFAULT_LAKE))
    a = p.parse_args()
    v = Versions(a.lake)
    months = a.months or ([a.month] if a.month else [])
    if a.action == "list":
        for layer in [a.layer] if a.layer else LAYERS:
            for r in v.history(layer, a.month):
                print(json.dumps({k: r[k] for k in ("layer", "month", "version", "action", "run_id", "rows",
                                                    "files", "snapshot", "created_utc")}))
    elif a.action == "snapshot":
        for m in months:
            print(json.dumps(v.snapshot(a.layer, m, run_id=a.run_id or "baseline")))
    elif a.action == "record":
        for m in months:
            print(json.dumps(v.record(a.layer, m, a.run_id)))
    elif a.action == "diff":
        print(json.dumps(v.diff(a.layer, a.month, *a.versions, by=a.by), indent=2))
    elif a.action == "restore":
        print(json.dumps(v.restore(a.layer, a.month, a.version, run_id=a.run_id)))
    elif a.action == "rollback-run":
        for step in v.rollback_run(a.run_id, apply=a.apply):
            print(("restored " if a.apply else "would restore ") + "%s %s -> v%d" % step)
    else:
        for layer, month, rel in v.prune(a.keep, apply=a.apply):
            print(("removed " if a.apply else "would remove ") + f"{layer} {month} {rel}")


if __name__ == "__main__":
    main()
