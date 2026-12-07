# 1. Architecture

## Vue d'ensemble

```mermaid
flowchart LR
    subgraph SRC[Dossier datalake/ fourni]
        L[raw/application_logs<br/>CSV par jour]
        R[reference/*<br/>6 referentiels]
    end

    subgraph HDFS["HDFS /user/&lt;id&gt;/datalake"]
        RAW[(raw<br/>ajout seul, snapshot)]
        REF[(reference)]
        PROC[(processed<br/>Parquet)]
        AUD[(audit<br/>rejets, controles, runs)]
    end

    subgraph SPARK[Spark - vigie_job.py]
        S1[refine<br/>contrat, typage, regles,<br/>enrichissement]
        S2[kpi<br/>sante horaire, KPI jour]
        S3[detect<br/>incidents]
        S4[changes<br/>deploiements]
        S5[serve<br/>exports HBase]
    end

    L -->|01_ingest_raw.sh<br/>+ manifeste md5| RAW
    R --> REF
    RAW --> S1
    REF --> S1
    S1 -->|events| PROC
    S1 -->|rejects, dq_results,<br/>file_checks, fingerprints| AUD
    PROC --> S2 --> PROC
    PROC --> S3 --> PROC
    PROC --> S4 --> PROC
    PROC --> S5 -->|TSV| PROC
    S1 & S2 & S3 & S4 & S5 -.->|runs, outputs,<br/>run_reports| AUD

    PROC --> HIVE[Hive<br/>tables externes + vues]
    RAW --> HIVE
    REF --> HIVE
    AUD --> HIVE
    PROC -->|04_hbase.sh| HB[(HBase<br/>4 tables d'acces rapide)]
```

## Rôle de chaque composant

| Composant | Ce qu'il fait dans VIGIE | Ce qu'il ne fait pas |
|---|---|---|
| HDFS | Stocke les 4 zones et sert de source de vérité. Le raw est figé (ajout seul, snapshot, md5). | Pas de lecture ligne à ligne |
| Spark | Toutes les transformations : typage, règles qualité, jointures, agrégats, détection, exports | Ne modifie jamais le raw |
| Hive | Couche SQL sur les fichiers (tables **externes** uniquement) : analyses batch et audit | Pas de stockage propre : un `DROP TABLE` ne supprime aucun fichier |
| HBase | Accès par clé en quelques millisecondes : incident par identifiant, dernier statut, flux SLA, requête par `request_id` | Pas d'analyse globale, pas de copie complète des événements |

## Les 4 zones

| Zone | Contenu | Qui écrit | Règle |
|---|---|---|---|
| `raw` | Logs CSV tels que fournis, `year=/month=/day=` | `01_ingest_raw.sh` uniquement | Ajout seul. Une journée existante n'est jamais remplacée. |
| `reference` | 6 référentiels CSV | `01_ingest_raw.sh` | Remplacés à chaque dépôt (état courant) |
| `processed` | Événements enrichis, KPI, incidents, impacts, exports HBase | Spark | Écrasement ciblé par partition (job rejouable) |
| `audit` | Manifeste, rejets, résultats qualité, contrôles, traces d'exécution | Scripts + Spark | Journal : on ajoute, on n'efface pas l'historique des exécutions |

## Étapes Spark

Le job est découpé en étapes indépendantes. Chacune lit ses entrées dans HDFS : on peut relancer
une étape seule (`--steps kpi`) sans tout recalculer.

| Étape | Entrée | Sortie | Granularité |
|---|---|---|---|
| `refine` | raw + reference + manifeste | `processed/events`, `audit/rejects`, `audit/dq_results`, `audit/file_checks`, `audit/day_fingerprints` | par mois de données, partitions jour |
| `kpi` | `processed/events` | `app_hourly_health`, `app_daily_kpi`, `team_daily_kpi` | mois complet |
| `detect` | `processed/events` + empreintes | `incidents` | mois complet |
| `changes` | `processed/events` + déploiements | `deployment_impact`, `team_delivery_metrics` | global |
| `serve` | tables processed | `processed/serving/hbase/<table>` (TSV) | global |

Chaque mois est traité séparément pour garder une empreinte mémoire raisonnable dans le conteneur,
qui n'offre que 2 Go à YARN. Les tables agrégées sont partitionnées par mois : quand on rejoue un
seul jour, l'étape `kpi` recalcule le mois entier de ce jour, ce qui garantit des agrégats complets.

## Traçabilité de bout en bout

```text
ligne publiee (processed/events)
  -> run_id                       -> audit/runs + audit/run_reports/<run_id>.json
  -> event_date + nom de fichier  -> audit/ingestion (md5, nb lignes du fichier brut)
  -> dq_flags                     -> audit/dq_rules (signification de chaque code)
ligne ecartee (audit/rejects)
  -> reject_rules, raw_record, source_rel_path
incident (processed/incidents, HBase)
  -> l:events_partition           -> dossier HDFS des evenements du jour
  -> l:run_id                     -> execution qui l'a detecte
```

## Organisation du code Spark

| Module | Responsabilité |
|---|---|
| `contracts.py` | Schémas explicites : types et champs obligatoires |
| `readers.py` | Découverte des partitions raw, lecture typée (mode PERMISSIVE), référentiels, manifeste |
| `quality.py` | Catalogue des règles, contrat d'en-tête, empreintes de journée, réconciliation |
| `enrich.py` | Jointures broadcast avec les référentiels, colonnes dérivées |
| `kpi.py` | Santé horaire, KPI journaliers application et équipe, budget d'erreur |
| `incidents.py` | Rafales d'erreurs, piste de cause, classification inspirée de DORA |
| `changes.py` | Impact des déploiements, indicateurs de livraison |
| `serving.py` | RowKey et exports HBase |
| `writers.py` | Écriture Parquet maîtrisée, inventaire des fichiers |
| `audit.py` | Trace de chaque étape, rapport JSON, résumé console |
| `pipeline.py` | Enchaînement des étapes |
