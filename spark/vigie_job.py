"""Point d'entree spark-submit du pipeline VIGIE.

Exemples :
  spark-submit --py-files vigie.zip vigie_job.py --base /user/hadoop/datalake --conf conf/vigie.json
  spark-submit ... vigie_job.py --base ... --from 2026-01-10 --to 2026-01-12 --steps refine,kpi
"""
import argparse
import json
import sys
from datetime import date

from pyspark.sql import SparkSession

from vigie.audit import RunAudit, new_run_id
from vigie.fs import HadoopFS
from vigie.pipeline import STEPS, Pipeline
from vigie.readers import discover_raw_days


def parse_args(argv):
    p = argparse.ArgumentParser(description="VIGIE - industrialisation du fil rouge DORA")
    p.add_argument("--base", required=True, help="racine du data lake (ex. /user/hadoop/datalake)")
    p.add_argument("--conf", default="conf/vigie.json", help="fichier de parametres JSON")
    p.add_argument("--from", dest="date_from", help="premiere date traitee (AAAA-MM-JJ)")
    p.add_argument("--to", dest="date_to", help="derniere date traitee (AAAA-MM-JJ)")
    p.add_argument("--steps", default=",".join(STEPS),
                   help="etapes a executer parmi " + ",".join(STEPS))
    return p.parse_args(argv)


def by_month(days):
    months = {}
    for d in days:
        months.setdefault(f"{d:%Y-%m}", []).append(d)
    return months


def main(argv=None):
    args = parse_args(argv if argv is not None else sys.argv[1:])
    with open(args.conf, encoding="utf-8") as fh:
        cfg = json.load(fh)
    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    unknown = set(steps) - set(STEPS)
    if unknown:
        raise SystemExit(f"etapes inconnues : {sorted(unknown)}")

    spark = (
        SparkSession.builder.appName("vigie-dora")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", cfg["writer"]["compression"])
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    fs = HadoopFS(spark)
    base = args.base.rstrip("/")

    days = discover_raw_days(fs, base)
    if args.date_from:
        days = [d for d in days if d >= date.fromisoformat(args.date_from)]
    if args.date_to:
        days = [d for d in days if d <= date.fromisoformat(args.date_to)]
    if not days:
        raise SystemExit("aucune partition raw dans l'intervalle demande")

    run_id = new_run_id()
    audit = RunAudit(spark, fs, base, run_id, {
        "base": base, "from": str(days[0]), "to": str(days[-1]), "steps": steps,
        "conf": args.conf, "config": cfg})
    print(f"[vigie] run {run_id} : {len(days)} jour(s) {days[0]} -> {days[-1]}, etapes {steps}")

    pipe = Pipeline(spark, fs, cfg, base, audit)
    try:
        pipe.publish_rules()
        months = by_month(days)
        for month, mdays in months.items():
            if "refine" in steps:
                pipe.refine(mdays)
        for month, mdays in months.items():
            # les tables agregees sont partitionnees par mois : on recalcule le mois entier
            first = date(mdays[0].year, mdays[0].month, 1)
            last = max(d for d in discover_raw_days(fs, base) if f"{d:%Y-%m}" == month)
            if "kpi" in steps:
                pipe.kpi(month, first, last)
            if "detect" in steps:
                pipe.detect(month, first, last)
        if "changes" in steps:
            pipe.changes()
        if "serve" in steps:
            pipe.serve()
        pipe.final_inventory()
    finally:
        report = audit.flush()
        print_summary(report)
        spark.stop()
    return 1 if report["status"] == "FAILED" else 0


def print_summary(report):
    line = "-" * 78
    print(line)
    print(f"RESUME D'EXECUTION  run_id={report['run_id']}  statut={report['status']}")
    print(line)
    for s in report["steps"]:
        print(f"{s['step']:<8} {s['scope']:<13} {s['status']:<8} {s['duration_s']:>8.1f}s  "
              f"{json.dumps(s['metrics'], ensure_ascii=False)[:140]}")
        if s["message"]:
            print(f"         -> {s['message'][:200]}")
    files = {}
    for o in report["outputs"]:
        n, b, p = files.get(o["dataset"], (0, 0, 0))
        files[o["dataset"]] = (n + o["files"], b + o["bytes"], p + 1)
    print(line)
    for ds, (n, b, p) in files.items():
        print(f"{ds:<24} {p:>4} partition(s) {n:>4} fichier(s) {b / 1024 / 1024:>8.2f} Mo")
    print(line)


if __name__ == "__main__":
    sys.exit(main())
