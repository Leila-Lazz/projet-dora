"""Lecture de la zone raw (logs partitionnes year/month/day) et des referentiels."""
from datetime import date

from pyspark.sql import functions as F

from vigie.contracts import CORRUPT_COL, LOG_SCHEMA, REFERENCES, TS_FORMAT

RAW_LOGS = "raw/application_logs"


def discover_raw_days(fs, base):
    """Retourne les dates presentes dans raw sous forme de date python, triees."""
    days = []
    root = f"{base}/{RAW_LOGS}"
    for y in fs.list_dirs(root):
        if not y.startswith("year="):
            continue
        for m in fs.list_dirs(f"{root}/{y}"):
            for d in fs.list_dirs(f"{root}/{y}/{m}"):
                try:
                    days.append(date(int(y[5:]), int(m[6:]), int(d[4:])))
                except ValueError:
                    # dossier mal nomme : il sera signale dans le resume d'execution
                    continue
    return sorted(days)


def raw_day_path(base, day):
    return f"{base}/{RAW_LOGS}/year={day:%Y}/month={day:%m}/day={day:%d}"


def read_logs(spark, base, files):
    """Lecture typee des fichiers CSV retenus apres controle d'en-tete.

    Mode PERMISSIVE : une ligne illisible n'arrete pas le job, elle est conservee
    brute dans _corrupt_record puis envoyee en zone audit/rejects.
    """
    df = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COL)
        .option("timestampFormat", TS_FORMAT)
        .option("dateFormat", "yyyy-MM-dd")
        .option("basePath", f"{base}/{RAW_LOGS}")
        .schema(LOG_SCHEMA)
        .csv(files)
    )
    return (
        df.withColumn("source_file", F.input_file_name())
        .withColumn(
            "source_rel_path",
            F.regexp_extract(F.col("source_file"), r"(raw/application_logs/.*)$", 1))
        # date issue du chemin HDFS : sert a verifier la coherence dossier / contenu
        .withColumn(
            "partition_date",
            F.expr(
                "make_date("
                r"cast(regexp_extract(source_file, 'year=(\\d{4})', 1) as int),"
                r"cast(regexp_extract(source_file, 'month=(\\d{2})', 1) as int),"
                r"cast(regexp_extract(source_file, 'day=(\\d{2})', 1) as int))"))
    )


def read_reference(spark, base, name):
    return (
        spark.read
        .option("header", "true")
        .option("timestampFormat", TS_FORMAT)
        .schema(REFERENCES[name])
        .csv(f"{base}/reference/{name}")
    )


def read_all_references(spark, base):
    return {name: read_reference(spark, base, name) for name in REFERENCES}


def read_latest_manifest(spark, fs, base):
    """Manifeste produit par scripts/01_ingest_raw.sh (nb de lignes et md5 par fichier)."""
    root = f"{base}/audit/ingestion"
    loads = [d for d in fs.list_dirs(root) if d.startswith("ingest_date=")]
    if not loads:
        return None
    return (
        spark.read.option("header", "true").option("inferSchema", "false")
        .csv(f"{root}/{loads[-1]}")
        .select("rel_path", F.col("line_count").cast("long").alias("line_count"))
    )
