"""Trace d'execution : chaque etape enregistre ses volumes, sa duree, son statut
et l'inventaire des fichiers produits. Le tout est ecrit dans audit/ (Parquet + JSON lisible)."""
import json
import time
import uuid
from datetime import datetime, timezone

RUN_SCHEMA = (
    "run_id string, step string, scope string, status string, started_at string, "
    "ended_at string, duration_s double, metrics_json string, message string"
)
OUTPUT_SCHEMA = (
    "run_id string, dataset string, partition_spec string, path string, "
    "file_count long, size_bytes long"
)


def new_run_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


class RunAudit:
    def __init__(self, spark, fs, base, run_id, args):
        self.spark, self.fs, self.base, self.run_id = spark, fs, base, run_id
        self.args = args
        self.steps, self.outputs = [], []
        self.started = datetime.now(timezone.utc)

    def step(self, name, scope=""):
        return _Step(self, name, scope)

    def add_outputs(self, rows):
        self.outputs.extend(rows)

    @property
    def failed(self):
        return any(s[3] == "FAILED" for s in self.steps)

    def flush(self):
        run_date = self.started.strftime("%Y-%m-%d")
        root = f"{self.base}/audit"
        runs = self.spark.createDataFrame(self.steps, RUN_SCHEMA)
        runs.coalesce(1).write.mode("append").parquet(f"{root}/runs/run_date={run_date}")
        if self.outputs:
            outs = self.spark.createDataFrame(self.outputs, OUTPUT_SCHEMA)
            outs.coalesce(1).write.mode("append").parquet(f"{root}/outputs/run_date={run_date}")

        report = {
            "run_id": self.run_id,
            "started_at": self.started.isoformat(),
            "ended_at": datetime.now(timezone.utc).isoformat(),
            "arguments": self.args,
            "spark": {
                "application_id": self.spark.sparkContext.applicationId,
                "master": self.spark.sparkContext.master,
                "version": self.spark.version,
                "shuffle_partitions": self.spark.conf.get("spark.sql.shuffle.partitions"),
            },
            "status": "FAILED" if self.failed else "SUCCESS",
            "steps": [
                {"step": s[1], "scope": s[2], "status": s[3], "duration_s": s[6],
                 "metrics": json.loads(s[7]), "message": s[8]}
                for s in self.steps
            ],
            "outputs": [
                {"dataset": o[1], "partition": o[2], "files": o[4], "bytes": o[5]}
                for o in self.outputs
            ],
        }
        text = json.dumps(report, indent=2, ensure_ascii=False)
        self.fs.write_text(f"{root}/run_reports/{self.run_id}.json", text)
        return report


class _Step:
    def __init__(self, audit, name, scope):
        self.audit, self.name, self.scope = audit, name, scope
        self.metrics, self.message = {}, ""

    def __enter__(self):
        self.t0 = time.time()
        self.start = datetime.now(timezone.utc).isoformat()
        print(f"[vigie] >> {self.name} {self.scope}", flush=True)
        return self

    def __exit__(self, exc_type, exc, tb):
        status = "SUCCESS"
        if exc is not None:
            status, self.message = "FAILED", f"{exc_type.__name__}: {exc}"[:2000]
        elif self.metrics.get("quarantined_dates"):
            status = "WARNING"
        duration = round(time.time() - self.t0, 2)
        self.audit.steps.append((
            self.audit.run_id, self.name, self.scope, status, self.start,
            datetime.now(timezone.utc).isoformat(), duration,
            json.dumps(self.metrics, default=str), self.message))
        print(f"[vigie] << {self.name} {self.scope} {status} ({duration}s) {self.metrics}",
              flush=True)
        return False  # l'exception remonte : le job s'arrete proprement apres flush
