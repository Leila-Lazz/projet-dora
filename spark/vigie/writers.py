"""Ecriture Parquet maitrisee : un fichier par partition, tri interne, ecrasement cible.

- repartition(colonne de partition) : toutes les lignes d'une meme date arrivent dans la
  meme tache Spark -> un seul fichier par dossier (pas de "small files").
- sortWithinPartitions : les lignes sont triees par app_id dans le fichier, les statistiques
  min/max Parquet par row group permettent alors de sauter des blocs quand on filtre sur app_id.
- partitionOverwriteMode=dynamic : seules les partitions recalculees sont remplacees,
  un rejeu sur une date ne touche pas les autres dates (job idempotent).
"""
from pyspark.sql import functions as F


def write_partitioned(df, path, partition_col, cfg, sort_cols=None, mode="overwrite"):
    out = df.repartition(F.col(partition_col))
    if sort_cols:
        out = out.sortWithinPartitions(*sort_cols)
    (
        out.write
        .mode(mode)
        .option("compression", cfg["writer"]["compression"])
        .option("maxRecordsPerFile", cfg["writer"]["max_records_per_file"])
        .partitionBy(partition_col)
        .parquet(path)
    )


def write_single(df, path, cfg, mode="overwrite"):
    """Petites tables (quelques centaines de lignes) : un seul fichier, pas de partition."""
    (
        df.coalesce(1).write.mode(mode)
        .option("compression", cfg["writer"]["compression"])
        .parquet(path)
    )


def write_tsv(df, path):
    """Export pour le chargement HBase : TSV avec en-tete famille:qualifier."""
    (
        df.coalesce(1).write.mode("overwrite")
        .option("sep", "\t").option("header", "true")
        .option("nullValue", "").option("emptyValue", "")
        .csv(path)
    )


def inventory(fs, dataset, path, run_id):
    """Nombre de fichiers et volume par partition : preuve du controle des small files."""
    rows = {}
    for file_path, size in fs.data_files(path):
        rel = file_path.split(path.rstrip("/").split("://")[-1], 1)[-1].lstrip("/")
        part = rel.rsplit("/", 1)[0] if "/" in rel else ""
        files, total = rows.get(part, (0, 0))
        rows[part] = (files + 1, total + size)
    return [
        (run_id, dataset, part, f"{path}/{part}".rstrip("/"), n, size)
        for part, (n, size) in sorted(rows.items())
    ]
