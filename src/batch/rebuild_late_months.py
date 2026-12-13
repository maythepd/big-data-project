"""Rebuild only the layer-months that late-arriving data changed, with a version for each.

Reads the plan of find_changed_months.py and runs the existing jobs in order, each under its own
run id (<run>_silver, <run>_gold, ...), so the earlier runs' done markers stay as they were:

  near_silver  fetch_recent_archive.py convert (S3 part of Near-Silver rebuilt from Bronze)
  silver       build_silver.py      (done markers of the months not rebuilt are seeded from the
                                     base run, so validate_silver.py still reconciles all of Silver)
  r14          flag_temporal_outliers.py
  silver_check validate_silver.py
  gold         build_gold.py --stream none
  gold_check   validate_gold.py
  aqi          build_aqi_daily.py
  qc           sensor_quarantine.py (stuck-sensor periods over the whole history; a trial keeps CURRENT)
  mongo        mongo_backup.py dump first (the serving layer's version to go back to),
               then load_mongo.py --months --quarantine (needs the mongo container), then
               mongo_tiers.py prune (global hourly keeps the last 12 Gold months), then
               mongo_quarantine.py remove (quarantined days in months not reloaded)
  dashboard    load_dashboard_summaries.py

Around every layer: lake_versions snapshot (hardlinks of the files about to be replaced), the job,
then record (new version, with the upstream version it was built from). A finished step leaves
reports/<run>/steps/<step>.json, so a rerun resumes after the last one; the jobs themselves
resume through their own done markers. A bad rebuild is undone with
    python src/batch/lake_versions.py rollback-run --run-id <run>_gold --apply

    python src/batch/rebuild_late_months.py --run-id late_data_2026_11_30 \
        --archive-manifest reports/archive_changes_2026_11_30/manifest.csv [--only silver] [--months 2026-10]
"""
import argparse
import hashlib
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.batch.lake_versions import Versions
from src.common.config import LAKE
from src.serving.mongo_tiers import HOT_MONTHS, gold_months, hot_from

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RULES = ROOT / "config" / "silver_rules_v1_3.yaml"
SPARK_HOME = Path(os.environ.get("SPARK_HOME", Path.home() / "apps" / "spark-3.5.5-bin-hadoop3"))
PYTHON = os.environ.get("PYSPARK_PYTHON", str(Path.home() / "miniconda3" / "bin" / "python3"))
STEPS = ["near_silver", "silver", "r14", "silver_check", "gold", "gold_check", "aqi", "qc", "mongo", "dashboard"]
# R01-R13 and R15 are month-local: R14 (+-168 h), Gold (+-6 h) and AQI (2 days back, 1 ahead) read the
# neighbouring months, so a one-month trial's R14/Gold/AQI are stale once those months are rebuilt.
BUILDS = {"silver_build": ("silver", ["silver_quarantine", "silver_conflicts"])}
CROSS_MONTH = ("r14", "gold", "aqi")
BASE_SILVER_RUN = "silver_v1_3_01"
BASE_ARCHIVE_RUN = "archive_recent_01"
# cores / driver memory that ran on this 7.7 GB machine (logs/run_*.sh); gold: docs/spark-and-kafka-scaling.md
SPARK = {"silver": ("8", "3g"), "r14": ("8", "3g"), "silver_check": ("8", "3g"), "gold": ("4", "3g"),
         "aqi": ("2", "3g"), "gold_check": ("4", "3g"),
         "qc": ("2", "2g")}


def spark_submit(step, script, *args):
    cores, mem = SPARK[step]
    return [str(SPARK_HOME / "bin" / "spark-submit"), "--master", f"local[{cores}]", "--driver-memory", mem,
            "--conf", f"spark.local.dir={Path.home() / 'spark_tmp'}", "--conf", "spark.network.timeout=86400s",
            "--conf", "spark.executor.heartbeatInterval=60s", str(ROOT / script), *args]


class Rebuild:
    def __init__(self, args):
        self.run = args.run_id
        self.report = LAKE / "reports" / self.run
        self.plan = json.loads((self.report / "plan.json").read_text(encoding="utf-8"))
        self.layers = self.plan["layers"]
        self.trial = bool(args.months)
        if args.months:                                   # trial: limit every step to these months
            self.layers = {k: [m for m in v if m in args.months] for k, v in self.layers.items()}
        self.args = args
        self.v = Versions(LAKE)
        self.kept = self.keep_built(getattr(args, "keep_built_months", None) or [])
        (self.report / "steps").mkdir(parents=True, exist_ok=True)
        self.env = dict(os.environ, PYSPARK_PYTHON=PYTHON, LAKE_DIR=str(LAKE),
                        JAVA_HOME=os.environ.get("JAVA_HOME", "/usr/lib/jvm/java-11-openjdk-amd64"),
                        PATH=f"{Path(PYTHON).parent}:{os.environ['PATH']}")

    def sub(self, step, trial=None):
        """Run id of a step's job. The cross-month steps of a trial get their own ids: their jobs
        resume from per-month done markers, so a full run on the trial's ids skipped the trial's
        (stale) month (30/11). Near-Silver and Silver R01-R13 share them on purpose."""
        trial = self.trial if trial is None else trial
        return f"{self.run}_trial_{step}" if trial and step in CROSS_MONTH else f"{self.run}_{step}"

    def built_by(self, layer, month, run_id):
        """The month's current version is run_id's build (or a restore of it) and still on disk."""
        h = self.v.history(layer, month)
        if not h:
            return False
        cur = h[-1]
        if cur["action"] == "restore":
            cur = next((r for r in h if r["version"] == cur.get("restored_version")), cur)
        return (cur["run_id"] == run_id and cur["action"] == "build"
                and self.v.describe(self.v.month_dir(layer, month))["fingerprint"] == h[-1]["fingerprint"])

    def keep_built(self, months):
        """--keep-built-months (after a trial): skip these months in the Silver R01-R13 step, but only
        if the trial's build is still in place. R14, Gold, AQI, the checks and MongoDB still run them.
        Silver itself is checked through silver_quarantine and the R14 version's parent: R14 rewrites
        the Silver files of the month, so the current Silver version is the trial's R14."""
        for m in months:
            for key, (step, layers) in BUILDS.items():
                if m in self.layers[key]:
                    bad = [l for l in layers if not self.built_by(l, m, self.sub(step))]
                    h = self.v.history("silver", m)
                    if not h or h[-1]["run_id"] not in (self.sub("r14", False), self.sub("r14", True)) or \
                            next(r for r in h if r["version"] == h[-1]["parent"])["run_id"] != self.sub(step):
                        bad.append("silver")
                    if bad:
                        raise SystemExit(f"--keep-built-months {m}: {bad} not built by {self.sub(step)}")
        for key in BUILDS:
            self.layers[key] = [m for m in self.layers[key] if m not in months]
        return months

    def call(self, step, cmd):
        log = LAKE / "logs" / f"{self.sub(step)}.log"
        print(f"{datetime.now(timezone.utc):%FT%TZ} {step}: {' '.join(cmd[-6:])}", flush=True)
        with log.open("a", encoding="utf-8") as fh:
            rc = subprocess.call(cmd, cwd=ROOT, env=self.env, stdout=fh, stderr=subprocess.STDOUT)
        if rc != 0:
            raise RuntimeError(f"{step} exited {rc}, see {log}")

    def complete(self, run_id):
        meta = json.loads((LAKE / "reports" / run_id / "run.json").read_text(encoding="utf-8"))
        if meta.get("status") != "complete":
            raise RuntimeError(f"{run_id}: status {meta.get('status')}")
        return meta

    def snapshot(self, layers, months):
        for layer in layers:
            for m in months:
                self.v.snapshot(layer, m)

    def record(self, layers, months, run_id, upstream_layer=None):
        out = {}
        for layer in layers:
            for m in months:
                up = {upstream_layer: (self.v.current(upstream_layer, m) or {}).get("version")} \
                    if upstream_layer else None
                out[f"{layer} {m}"] = self.v.record(layer, m, run_id, upstream=up)["version"]
        return out

    # -- steps --------------------------------------------------------------------------------
    def s3_months(self, runs):
        """Near-Silver months holding files of these archive runs (`s3recent-<run>-*`)."""
        out = set()
        for d in (LAKE / "near_silver_compact").glob("year=*/month=*"):
            if any(f.name.startswith(tuple(f"s3recent-{r}-" for r in runs)) for f in d.iterdir()):
                out.add(f"{d.parent.name[5:]}-{int(d.name[6:]):02d}")
        return out

    def near_silver(self):
        # The convert rewrites every month that holds S3 files, trial or not: not only the months
        # the plan rebuilds (2026-09 was rewritten unversioned on 30/11 before this was fixed).
        run = self.sub("archive")
        replaced = [BASE_ARCHIVE_RUN, *self.args.replace_runs, run]
        before = self.s3_months(replaced) | set(self.plan["layers"]["silver_build"])
        self.snapshot(["near_silver"], sorted(before))
        self.call("near_silver", [sys.executable, str(ROOT / "src/batch/fetch_recent_archive.py"), "convert",
                                  "--run-id", run, "--manifest", str(LAKE / self.args.archive_manifest),
                                  "--replace-runs", BASE_ARCHIVE_RUN, *self.args.replace_runs])
        return {"versions": self.record(["near_silver"], sorted(before | self.s3_months([run])), run)}

    def silver(self):
        months = self.layers["silver_build"]
        run = self.sub("silver")
        done = LAKE / "reports" / run / "done"
        done.mkdir(parents=True, exist_ok=True)
        jobs = months + (["null_ts"] if self.args.with_null_ts else [])
        planned = set(self.plan["layers"]["silver_build"]) | {"null_ts"} if self.args.with_null_ts \
            else set(self.plan["layers"]["silver_build"])
        seeded = 0
        for f in (LAKE / "reports" / BASE_SILVER_RUN / "done").iterdir():
            if f.name not in planned and not (done / f.name).exists():
                shutil.copy2(f, done / f.name)
                seeded += 1
        self.snapshot(["silver", "silver_quarantine", "silver_conflicts"], months)
        self.call("silver", spark_submit("silver", "src/silver/build_silver.py", "--run-id", run, "--months", *jobs))
        self.complete(run)
        return {"seeded_done_markers": seeded, "jobs": jobs,
                "versions": self.record(["silver", "silver_quarantine", "silver_conflicts"], months, run, "near_silver")}

    def r14(self):
        months = self.layers["r14"]
        run = self.sub("r14")
        self.snapshot(["silver"], months)
        self.call("r14", spark_submit("r14", "src/silver/flag_temporal_outliers.py", "--run-id", run,
                                      "--months", *months))
        self.complete(run)
        return {"versions": self.record(["silver"], months, run, "near_silver")}

    def silver_check(self):
        run = self.sub("silver")
        # validate_silver imports pyspark, which the conda python lacks: it needs spark-submit (30/11).
        self.call("silver_check", spark_submit("silver_check", "src/silver/validate_silver.py", "--run-id", run))
        result = json.loads((LAKE / "reports" / f"{run}_validation" / "validation.json").read_text(encoding="utf-8"))
        bad = [k for k, c in result["checks"].items() if not c.get("ok", True)]
        if bad:
            raise RuntimeError(f"Silver validation failed: {bad}")
        return {"checks_ok": list(result["checks"])}

    def gold(self):
        months = self.layers["gold_hourly"]
        run = self.sub("gold")
        self.snapshot(["gold_hourly"], months)
        self.call("gold", spark_submit("gold", "src/gold/build_gold.py", "--run-id", run, "--stream", "none",
                                       "--months", *months))
        self.complete(run)
        return {"versions": self.record(["gold_hourly"], months, run, "silver")}

    def aqi(self):
        months = self.layers["aqi_daily"]
        run = self.sub("aqi")
        layers = ["aqi_hourly", "daily", "daily_aqi"]
        self.snapshot(layers, months)
        self.call("aqi", spark_submit("aqi", "src/gold/build_aqi_daily.py", "--run-id", run,
                                      "--max-rows-per-file", "1000000", "--months", *months))
        self.complete(run)
        return {"versions": self.record(layers, months, run, "gold_hourly")}

    def gold_check(self):
        run = f"{self.sub('gold')}_validation"
        months = sorted(set(self.layers["gold_hourly"]) | set(self.layers["aqi_daily"]))
        self.call("gold_check", spark_submit("gold_check", "src/gold/validate_gold.py", "--run-id", run,
                                             "--months", *months))
        checks = json.loads((LAKE / "reports" / run / "checks.json").read_text(encoding="utf-8"))
        if not checks.get("ok"):
            raise RuntimeError(f"Gold validation failed, see reports/{run}/checks.json")
        return {"months_ok": months}

    def qc(self):
        run = self.sub("qc")
        self.call("qc", spark_submit("qc", "src/gold/sensor_quarantine.py", "--run-id", run,
                                     *(["--no-current"] if self.trial else [])))
        return {"quarantine_run": run, "current": not self.trial}

    def mongo(self):
        months = self.layers["mongo"]
        run = self.sub("mongo")
        cols = ["station_hourly", "station_aqi_hourly", "station_daily", "station_daily_aqi"]
        global_months = [m for m in months if m >= hot_from(gold_months()[-1], HOT_MONTHS)]   # hot tier only
        backups = LAKE / "backups" / "mongo"
        before = set(backups.iterdir()) if backups.exists() else set()
        self.call("mongo", [PYTHON, str(ROOT / "src/serving/mongo_backup.py"), "dump"])
        backup = sorted(set(backups.iterdir()) - before)
        self.call("mongo", [PYTHON, str(ROOT / "src/serving/load_mongo.py"), "--run-id", run,
                            "--collections", *cols, "--months", *months, "--quarantine"])
        if global_months:
            self.call("mongo", [PYTHON, str(ROOT / "src/serving/load_mongo.py"), "--run-id", f"{run}_global",
                                "--collections", "station_hourly_global", "--months", *global_months,
                                "--quarantine"])
        # a new latest month moves the hot window: drop the months that left it
        self.call("mongo", [PYTHON, str(ROOT / "src/serving/mongo_tiers.py"), "prune", "--hot-months", str(HOT_MONTHS)])
        # the qc step may quarantine days in months that were not reloaded
        self.call("mongo", [PYTHON, str(ROOT / "src/serving/mongo_quarantine.py"), "remove"])
        return {"months": months, "global_months": global_months,
                "backup_before_load": backup[-1].name if backup else None}

    def dashboard(self):
        self.call("dashboard", [PYTHON, str(ROOT / "src/serving/load_dashboard_summaries.py")])
        return {}

    def go(self):
        steps = self.args.only or STEPS
        if {"silver", "r14"} & set(steps):
            marker = LAKE / "silver" / "_rules.json"
            expected = {"version": "v1.3", "sha256": hashlib.sha256(DEFAULT_RULES.read_bytes()).hexdigest()}
            if not marker.exists() or json.loads(marker.read_text()) != expected:
                raise ValueError("Incremental v1.3 requires a v1.3 baseline. Do not mix Silver versions.")
        if self.trial:   # Silver can only be reconciled, and served, once every planned month is rebuilt
            steps = [s for s in steps if s not in ("silver_check", "mongo", "dashboard")]
        for step in STEPS:
            if step not in steps:
                continue
            folder = "steps" if step == "near_silver" or not self.trial else "steps_trial"
            (self.report / folder).mkdir(exist_ok=True)
            marker = self.report / folder / f"{step}.json"
            if marker.exists():
                print(f"{step}: done before, skipped", flush=True)
                continue
            t0 = time.time()
            result = getattr(self, step)()
            result.update(seconds=round(time.time() - t0, 1), finished_utc=datetime.now(timezone.utc).isoformat())
            marker.write_text(json.dumps(result, indent=2), encoding="utf-8")
            with (self.report / "steps.csv").open("a", encoding="utf-8") as fh:
                fh.write(f"{step},{'trial ' + ' '.join(self.args.months) if self.trial else 'all'},"
                         f"{result['seconds']},{result['finished_utc']}\n")
            print(f"{step}: {json.dumps(result)[:300]}", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-id", required=True, help="the find_changed_months run (its plan.json)")
    p.add_argument("--archive-manifest", required=True, help="manifest.csv of the list_archive_changes run")
    p.add_argument("--replace-runs", nargs="*", default=[], help="more s3recent runs to replace in Near-Silver")
    p.add_argument("--only", nargs="*", choices=STEPS, help="run only these steps")
    p.add_argument("--months", nargs="*", help="trial: only these months in every step")
    p.add_argument("--with-null-ts", action="store_true", help="also rebuild the Silver null_ts job")
    p.add_argument("--keep-built-months", nargs="*", default=[],
                   help="months whose Silver R01-R13 a trial already rebuilt (checked against the version log): "
                        "skipped by the silver step only")
    Rebuild(p.parse_args()).go()


if __name__ == "__main__":
    main()
