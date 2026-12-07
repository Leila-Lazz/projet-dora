"""Genere un petit data lake "bac a sable" avec des anomalies volontaires.

Les donnees fournies par l'enseignant sont propres : sans ce jeu, impossible de montrer
en demonstration que les rejets, la quarantaine et le refus de fichier fonctionnent.
Le bac a sable est depose dans /user/<id>/datalake_sandbox, jamais dans la zone raw reelle.

Usage : python3 tests/make_fixtures.py <datalake_source> <dossier_sortie>
"""
import csv
import shutil
import sys
from pathlib import Path

SOURCE_DAY = "raw/application_logs/year=2025/month=12/day=01/application_logs.csv"


def load_rows(src, n):
    with open(src / SOURCE_DAY, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        return header, [row for _, row in zip(range(n), reader)]


def redate(rows, day):
    out = []
    for r in rows:
        r = list(r)
        r[0] = day.replace("-", "") + r[0][8:]      # event_id propre a chaque jour
        r[1] = day + r[1][10:]                      # event_ts
        r[2] = day                                  # event_date
        r[16] = "req-" + day.replace("-", "") + r[16][12:]  # request_id
        out.append(r)
    return out


def corrupt(rows, header, n_bad):
    """Applique une anomalie differente sur les n_bad premieres lignes (cyclique)."""
    idx = {c: i for i, c in enumerate(header)}
    anomalies = [
        ("status_code", "abc"),          # R01 type invalide
        ("event_id", ""),                # R02 champ obligatoire vide
        ("event_date", "2026-02-27"),    # R03 incoherence dossier / contenu
        ("status_code", "700"),          # R04 hors domaine HTTP
        ("response_time_ms", "-12"),     # R05 mesure negative
        ("app_id", "ghost-api"),         # R06 application inconnue
        ("team_id", "team_risk"),        # R07 mauvaise equipe proprietaire
        ("environment", "staging"),      # R08 valeur hors liste
    ]
    rows = [list(r) for r in rows]
    for i in range(n_bad):
        col, val = anomalies[i % len(anomalies)]
        if col == "team_id" and rows[i][idx["team_id"]] == "team_risk":
            val = "team_data"
        rows[i][idx[col]] = val
    # R09 doublon : la derniere ligne reprend l'event_id de l'avant-derniere
    rows[-1][idx["event_id"]] = rows[-2][idx["event_id"]]
    # Flags (lignes conservees) : erreur sans code, severite incoherente
    for i in range(n_bad, n_bad + 4):
        rows[i][idx["status_code"]] = "503"
        rows[i][idx["severity"]] = "INFO"
        rows[i][idx["error_code"]] = ""
    return rows


def write(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def main(src, out):
    src, out = Path(src), Path(out)
    if out.exists():
        shutil.rmtree(out)
    shutil.copytree(src / "reference", out / "reference")
    header, base = load_rows(src, 400)
    raw = out / "raw" / "application_logs" / "year=2026" / "month=03"

    # J1 : 2,5 % de lignes invalides -> rejets, partition publiee
    write(raw / "day=01" / "application_logs.csv", header,
          corrupt(redate(base, "2026-03-01"), header, 10))
    # J2 : 20 % de lignes invalides -> quality gate, partition mise en quarantaine
    write(raw / "day=02" / "application_logs.csv", header,
          corrupt(redate(base, "2026-03-02"), header, 80))
    # J3 : contrat d'en-tete casse (deux colonnes inversees) -> fichier refuse en bloc
    bad_header = list(header)
    bad_header[12], bad_header[13] = bad_header[13], bad_header[12]
    write(raw / "day=03" / "application_logs.csv", bad_header, redate(base, "2026-03-03"))
    print(f"bac a sable genere dans {out}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
