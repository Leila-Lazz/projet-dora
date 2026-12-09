"""Enchainement des etapes. Chaque etape lit ce dont elle a besoin dans HDFS : on peut
relancer une etape seule (ex. --steps kpi) sans refaire tout le pipeline."""
from collections import OrderedDict

from pyspark import StorageLevel
from pyspark.sql import functions as F

from vigie import changes, enrich, incidents, kpi, quality, readers, serving, writers
from vigie.contracts import CORRUPT_COL, LOG_HEADER

STEPS = ["refine", "kpi", "detect", "changes", "serve"]


class Pipeline:
    def __init__(self, spark, fs, cfg, base, audit):
        self.spark, self.fs, self.cfg, self.base, self.audit = spark, fs, cfg, base, audit
        self.run_id = audit.run_id
        self.refs = {k: v.cache() for k, v in readers.read_all_references(spark, base).items()}
        self.p = {
            "events": f"{base}/processed/events",
            "hourly": f"{base}/processed/app_hourly_health",
            "app_daily": f"{base}/processed/app_daily_kpi",
            "team_daily": f"{base}/processed/team_daily_kpi",
            "incidents": f"{base}/processed/incidents",
            "deploy": f"{base}/processed/deployment_impact",
            "delivery": f"{base}/processed/team_delivery_metrics",
            "hbase": f"{base}/processed/serving/hbase",
            "rejects": f"{base}/audit/rejects",
            "dq": f"{base}/audit/dq_results",
            "dq_rules": f"{base}/audit/dq_rules",
            "file_checks": f"{base}/audit/file_checks",
        }

    def _inventory(self, key, name):
        self.audit.add_outputs(writers.inventory(self.fs, name, self.p[key], self.run_id))

    def load_events(self, first=None, last=None):
        df = self.spark.read.parquet(self.p["events"])
        if first is not None:
            df = df.filter(F.col("event_date").between(F.lit(first), F.lit(last)))
        return df.withColumn("event_month", F.date_format("event_date", "yyyy-MM"))

    # ------------------------------------------------------------------ refine
    def refine(self, days):
        month = f"{days[0]:%Y-%m}"
        with self.audit.step("refine", month) as st:
            files = []
            for d in days:
                files.extend(self.fs.data_files(readers.raw_day_path(self.base, d)))
            accepted, refused = quality.check_headers(self.fs, files)
            st.metrics.update(files_found=len(files), files_refused=len(refused))
            if not accepted:
                st.message = "aucun fichier exploitable"
                return

            logs = readers.read_logs(self.spark, self.base, accepted)
            enriched = enrich.enrich(logs, self.refs)
            # MEMORY_AND_DISK par defaut ; DISK_ONLY dans Docker (conf/docker.env), ou la
            # memoire totale du conteneur est trop faible pour garder le lot en cache
            level = self.spark.conf.get("spark.vigie.persistLevel", "MEMORY_AND_DISK")
            classified = quality.evaluate(enriched, self.cfg) \
                .persist(getattr(StorageLevel, level))
            st.metrics["persist_level"] = level

            replays = self._replays(classified)
            replay_dates = sorted(d for d, orig in replays.items() if orig)

            dq = quality.dq_results(classified, self.cfg, self.run_id).cache()
            gate = (dq.select("event_date", "rows_checked", "rows_rejected", "gate_status")
                    .distinct().collect())
            quarantined = sorted(str(r.event_date) for r in gate if r.gate_status == "QUARANTINED")
            if self.cfg["quality"].get("replay_policy") == "quarantine":
                quarantined = sorted(set(quarantined) | set(replay_dates))

            writers.write_partitioned(dq, self.p["dq"], "event_date", self.cfg)

            manifest = readers.read_latest_manifest(self.spark, self.fs, self.base)
            recon = quality.reconcile_with_manifest(classified, manifest)
            recon_rows = [("RECONCILIATION", r.source_rel_path, r.rows_expected, r.rows_read,
                           r.status, "") for r in recon.collect()]
            header_rows = [("HEADER_CONTRACT", "raw/" + p.split("/raw/", 1)[-1], None, None,
                            "REFUSED", h)
                           for p, h in refused]
            replay_rows = [("REPLAY_DETECTION", "event_date=" + d, None, None,
                            "REPLAY" if replays[d] else "ORIGINAL",
                            ("rejeu de " + replays[d]) if replays[d] else "")
                           for d in sorted(replays)]
            checks = self.spark.createDataFrame(
                recon_rows + header_rows + replay_rows,
                "check_name string, rel_path string, expected long, observed long, "
                "status string, detail string") \
                .withColumn("run_id", F.lit(self.run_id)) \
                .withColumn("scope_month", F.lit(month)) \
                .withColumn("run_date", F.lit(self.audit.started.strftime("%Y-%m-%d")))
            # journal : on ajoute, on n'ecrase jamais les controles d'une autre execution
            writers.write_partitioned(checks, self.p["file_checks"], "run_date", self.cfg,
                                      mode="append")

            rejects = (
                classified.filter("is_rejected")
                .select(
                    F.lit(self.run_id).alias("run_id"),
                    F.col("partition_date").alias("event_date"),
                    "reject_reason",
                    F.array_join("reject_rules", ",").alias("reject_rules"),
                    "event_id", "app_id", "source_rel_path",
                    F.coalesce(F.col(CORRUPT_COL), F.to_json(F.struct(
                        *LOG_HEADER))).alias("raw_record"))
            )
            writers.write_partitioned(rejects, self.p["rejects"], "event_date", self.cfg)

            published = (
                classified.filter(~F.col("is_rejected"))
                .filter(~F.col("partition_date").cast("string").isin(quarantined or ["-"]))
                .withColumn("run_id", F.lit(self.run_id))
                .select(*enrich.EVENT_COLUMNS)
            )
            writers.write_partitioned(published, self.p["events"], "event_date", self.cfg,
                                      sort_cols=["app_id", "event_ts"])

            totals = classified.agg(
                F.count(F.lit(1)).alias("rows_read"),
                F.sum(F.col("is_rejected").cast("int")).alias("rows_rejected"),
                F.sum(F.col("dq_flags").isNotNull().cast("int")).alias("rows_flagged"),
            ).first()
            rejected = totals.rows_rejected or 0
            st.metrics.update(
                rows_read=totals.rows_read, rows_rejected=rejected,
                rows_flagged=totals.rows_flagged,
                rows_published=sum(r.rows_checked - r.rows_rejected for r in gate
                                   if r.gate_status == "PUBLISHED"),
                quarantined_dates=quarantined,
                replayed_dates=len(replay_dates),
                recon_mismatch=sum(1 for r in recon_rows if r[4] == "MISMATCH"),
            )
            classified.unpersist()
            dq.unpersist()

    def _replays(self, classified):
        """Calcule les empreintes du lot, les fusionne avec celles deja connues
        (audit/day_fingerprints) et retourne {date: date d'origine si rejeu}."""
        path = f"{self.base}/audit/day_fingerprints"
        new = [(str(r.event_date), r.fingerprint)
               for r in quality.day_fingerprints(classified).collect()]
        new_dates = {d for d, _ in new}
        known = []
        if self.fs.exists(path):
            known = [(str(r.event_date), r.fingerprint)
                     for r in self.spark.read.parquet(path).collect()
                     if str(r.event_date) not in new_dates]
        resolved = quality.resolve_replays(known + new)
        rows = [(d, fp, resolved[d], self.run_id) for d, fp in sorted(known + new)]
        df = self.spark.createDataFrame(
            rows, "event_date string, fingerprint string, replay_of string, run_id string") \
            .withColumn("event_date", F.to_date("event_date"))
        writers.write_single(df, path, self.cfg)  # table de < 1000 lignes, reecrite entiere
        return {d: resolved[d] for d in new_dates}

    # --------------------------------------------------------------------- kpi
    def kpi(self, month, first, last):
        with self.audit.step("kpi", month) as st:
            events = self.load_events(first, last)
            hourly = kpi.hourly_health(events, self.cfg).cache()
            app_daily = kpi.daily_app_kpi(events, hourly, self.refs, self.cfg).cache()
            team_daily = kpi.daily_team_kpi(app_daily, self.refs)
            writers.write_partitioned(hourly, self.p["hourly"], "event_month", self.cfg,
                                      sort_cols=["app_id", "hour_ts"])
            writers.write_partitioned(app_daily, self.p["app_daily"], "event_month", self.cfg,
                                      sort_cols=["event_date", "app_id"])
            writers.write_partitioned(team_daily, self.p["team_daily"], "event_month", self.cfg,
                                      sort_cols=["event_date", "team_id"])
            st.metrics.update(
                hourly_rows=hourly.count(),
                degraded_hours=hourly.filter("health_status <> 'OK'").count(),
                app_days=app_daily.count())
            hourly.unpersist()
            app_daily.unpersist()

    # ------------------------------------------------------------------ detect
    def detect(self, month, first, last):
        with self.audit.step("detect", month) as st:
            events = self.load_events(first, last)
            fp_path = f"{self.base}/audit/day_fingerprints"
            fps = self.spark.read.parquet(fp_path) if self.fs.exists(fp_path) else None
            inc, _ = incidents.build_incidents(events, self.refs, self.cfg, fps)
            inc = inc.withColumn("run_id", F.lit(self.run_id)).cache()
            n = inc.count()
            if n:
                writers.write_partitioned(inc, self.p["incidents"], "event_month", self.cfg,
                                          sort_cols=["start_ts"])
            by_class = {r.dora_class: r["count"] for r in inc.groupBy("dora_class").count().collect()}
            unique = inc.filter(F.col("day_replay_of").isNull()).count()
            st.metrics.update(incidents=n, unique_incidents=unique, by_class=by_class)
            inc.unpersist()

    # ----------------------------------------------------------------- changes
    def changes(self):
        with self.audit.step("changes", "global") as st:
            events = self.load_events()
            impact = changes.deployment_impact(events, self.refs, self.cfg) \
                .withColumn("run_id", F.lit(self.run_id)).cache()
            writers.write_single(impact, self.p["deploy"], self.cfg)
            period_days = len([d for d in self.fs.list_dirs(self.p["events"])
                               if d.startswith("event_date=")])
            inc = self.spark.read.parquet(self.p["incidents"]) \
                if self.fs.exists(self.p["incidents"]) else None
            if inc is None:
                inc = self.spark.createDataFrame(
                    [], "team_id string, dora_class string, duration_min double, "
                        "estimated_cost_eur double")
            delivery = changes.team_delivery(impact, inc, self.refs, period_days) \
                .withColumn("run_id", F.lit(self.run_id))
            writers.write_single(delivery, self.p["delivery"], self.cfg)
            verdicts = {r.verdict: r["count"] for r in impact.groupBy("verdict").count().collect()}
            st.metrics.update(deployments=impact.count(), verdicts=verdicts)
            impact.unpersist()

    # ------------------------------------------------------------------- serve
    def serve(self):
        with self.audit.step("serve", "hbase-export") as st:
            hbase_base = self.base if "://" not in self.base else self.base.split("://", 1)[1]
            exports = OrderedDict()
            exports["incident"] = serving.incident_rows(
                self.spark.read.parquet(self.p["incidents"]), hbase_base)
            hourly = self.spark.read.parquet(self.p["hourly"])
            exports["app_health"] = serving.app_health_rows(hourly)
            exports["sla_feed"] = serving.sla_feed_rows(hourly)
            exports["request_idx"] = serving.request_rows(
                self.load_events().filter(F.col("is_5xx")), self.cfg, hbase_base)
            for table, df in exports.items():
                path = f"{self.p['hbase']}/{table}"
                writers.write_tsv(df, path)
                st.metrics[table] = self.spark.read.option("sep", "\t") \
                    .option("header", "true").csv(path).count()
            self._inventory("hbase", "hbase_exports")

    def publish_rules(self):
        rows = quality.rules_as_rows(self.cfg)
        df = self.spark.createDataFrame(rows, "rule_id string, level string, description string")
        writers.write_single(df, self.p["dq_rules"], self.cfg)

    def final_inventory(self):
        for key, name in [("events", "events"), ("hourly", "app_hourly_health"),
                          ("app_daily", "app_daily_kpi"), ("team_daily", "team_daily_kpi"),
                          ("incidents", "incidents"), ("deploy", "deployment_impact"),
                          ("delivery", "team_delivery_metrics"), ("rejects", "rejects")]:
            if self.fs.exists(self.p[key]):
                self._inventory(key, name)

