# VIGIE — Industrialisation du fil rouge DORA

Projet 08 · Big Data (Hadoop, Spark, Hive, HBase) · EFREI BDML4 · 2026-2027

Groupe : Leila Lazzem · Hadi Hannawi

VIGIE est la chaîne de traitement de la plateforme de surveillance opérationnelle du fil rouge DORA.
Elle prend les logs applicatifs déposés dans HDFS, les contrôle et les enrichit avec Spark, puis
expose les résultats dans Hive. HBase sert les consultations rapides, et chaque exécution laisse
une trace qu'on peut auditer.

On a construit le projet autour d'un principe : **ne rien publier qu'on ne sache expliquer**. Chaque
ligne publiée peut être rattachée à son fichier brut (md5), à l'exécution qui l'a produite (run_id)
et aux règles qualité qu'elle a passées. Chaque ligne écartée est conservée avec la raison du rejet.

---

## Ce que le projet apporte en plus du sujet

| Point | Ce qu'on a fait |
|---|---|
| Détection de rejeu | Une empreinte de contenu par journée nous a permis de découvrir que **59 des 90 journées fournies sont des copies exactes** d'autres journées (seuls `event_id` et les dates changent). Les journées rejouées restent publiées (politique configurable), mais elles sont marquées et ne gonflent pas le nombre d'incidents. |
| Qualité à deux niveaux | 9 règles **REJECT** (la ligne part dans `audit/rejects`) et 7 règles **FLAG** (la ligne reste publiée avec un code dans `dq_flags`). Le catalogue est décrit comme des données et exposé dans Hive. |
| Quality gate | Une journée qui dépasse 5 % de rejets est **mise en quarantaine** : elle n'est pas publiée dans `processed`. |
| Contrat de fichier | Un fichier dont l'en-tête ne correspond pas au contrat est refusé en entier, au lieu de produire des colonnes décalées. |
| Réconciliation | Pour chaque fichier, le nombre de lignes lues par Spark est comparé au manifeste d'ingestion (md5, taille, lignes). |
| Incidents « DORA » | Les rafales d'erreurs 5xx (méthode gaps and islands) donnent les incidents. Leur classification MAJEUR / SIGNIFICATIF / MINEUR reprend les critères de l'article 8 du règlement délégué (UE) 2024/1772. |
| Impact des déploiements | Un test statistique compare les fenêtres avant et après chaque mise en production. On en tire les indicateurs de livraison (fréquence, taux d'échec des changements, MTTR). |
| Raw protégé | La zone raw est en ajout seul : le script refuse d'écraser une journée, le dossier passe en lecture seule, un snapshot HDFS est pris et l'intégrité est vérifiée par md5 après traitement. |
| Rejouable | `partitionOverwriteMode=dynamic` permet de relancer une seule date : seule sa partition est réécrite. |

---

Le jeu de données n'est pas versionné dans ce dépôt (294 Mo) : on utilise le dossier `datalake/`
fourni dans `tp/08-dora-industrialisation` du dépôt du cours.

## Arborescence

```text
projet-dora/
├── conf/
│   ├── vigie.json            seuils metier et techniques (aucune valeur en dur dans le code)
│   ├── docker.env            chemins et ressources pour le conteneur du cours
│   ├── cluster.env           chemins et ressources pour le gateway
│   └── log4j2.properties     console Spark lisible
├── spark/
│   ├── vigie_job.py          point d'entree spark-submit
│   └── vigie/                contracts, readers, quality, enrich, kpi, incidents,
│                             changes, serving, writers, audit, fs, pipeline
├── hive/
│   ├── 00..06_*.sql          base, tables externes raw / reference / processed / audit, vues
│   └── analyses/q01..q09     requetes demandees (volume, erreurs, SLA, equipes, pruning...)
├── hbase/
│   ├── 01_create_tables.rb   namespace et 4 tables
│   ├── load_tsv.rb           chargeur BufferedMutator generique
│   └── 02_demo_queries.rb    les acces rapides de la demonstration
├── scripts/                  00_check_env -> 05_verify, run_all, demo_sandbox, reset
├── tests/                    generateur de bac a sable + tests unitaires et d'integration
└── docs/                     architecture, modele, qualite, HBase, analyse, demo
```

## Lancer le projet

### Docker (conteneur `tp-hadoop` du TP 01)

```bash
# sur la machine hote
docker compose up -d                       # dans tp/01-big-data-hadoop
git clone https://github.com/Leila-Lazz/projet-dora.git
docker cp projet-dora tp-hadoop:/home/hadoop/
docker cp datalake   tp-hadoop:/home/hadoop/     # tp/08-dora-industrialisation/datalake du depot du cours
docker exec tp-hadoop chown -R hadoop:hadoop /home/hadoop/projet-dora /home/hadoop/datalake
docker exec -it --user hadoop tp-hadoop bash

# dans le conteneur
cd ~/projet-dora
./scripts/run_all.sh ~/datalake            # ingestion -> Spark -> Hive -> HBase -> controles
./scripts/03_hive.sh analyses              # requetes d'analyse
VIGIE_NS=vigie hbase shell -n hbase/02_demo_queries.rb
```

Chaque étape peut aussi être lancée seule :

```bash
./scripts/00_check_env.sh                  # HDFS, Spark, HiveServer2, HBase repondent ?
./scripts/01_ingest_raw.sh ~/datalake      # depot dans /user/hadoop/datalake + manifeste
./scripts/02_run_spark.sh                  # tout le data lake
./scripts/02_run_spark.sh --from 2026-01-15 --to 2026-01-15 --steps refine,kpi
./scripts/03_hive.sh                       # tables externes + MSCK REPAIR + vues
./scripts/03_hive.sh all                   # idem + toutes les requetes d'analyse
./scripts/03_hive.sh analyses q05          # une seule requete (prefixe du fichier)
./scripts/04_hbase.sh                      # tables + chargement des exports Spark
./scripts/05_verify.sh                     # md5 raw, partitions Hive/HDFS, fichiers, HBase
./scripts/demo_sandbox.sh ~/datalake       # rejets / quarantaine sur un bac a sable separe
```

Si YARN manque de mémoire (le conteneur n'a que 2 Go pour YARN) :
`VIGIE_SPARK_MASTER=local[2] ./scripts/02_run_spark.sh`.

Les horodatages sont écrits en UTC. Si `date` dans le conteneur n'affiche pas UTC, Hive peut
décaler les heures d'une heure à l'affichage : lancer beeline avec `TZ=UTC`.

Pour viser un autre data lake (bac à sable) côté Hive :
`./scripts/03_hive.sh --base /user/$USER/datalake_sandbox --db dora_vigie_${USER}_sandbox`.

### Cluster du cours

```bash
ssh -i ~/.ssh/m2-hadoop-student <identifiant>@<gateway_public_ip>
cd projet-dora
export VIGIE_ENV=cluster                   # charge conf/cluster.env (4 executeurs, 48 partitions)
./scripts/run_all.sh <chemin du datalake cluster>
```

Sur le cluster, chaque étudiant a sa propre base Hive (`dora_vigie_<identifiant>`) et son propre
namespace HBase (`vigie_<identifiant>`) : le cluster est partagé.

### Tests locaux (sans Hadoop)

```bash
pip install pyspark==3.5.*
DATALAKE_SRC=../datalake python3 -m unittest discover -s tests -v
```

## Chemins produits

| Zone | Chemin HDFS (`/user/<id>/datalake/...`) | Format | Partition |
|---|---|---|---|
| raw | `raw/application_logs/year=/month=/day=` | CSV (fourni) | year, month, day |
| reference | `reference/<referentiel>/` | CSV (fourni) | - |
| processed | `processed/events` | Parquet snappy | event_date |
| processed | `processed/app_hourly_health`, `app_daily_kpi`, `team_daily_kpi`, `incidents` | Parquet | event_month |
| processed | `processed/deployment_impact`, `team_delivery_metrics` | Parquet | - |
| processed | `processed/serving/hbase/<table>` | TSV | - (source du chargement HBase) |
| audit | `audit/ingestion/ingest_date=` | CSV | manifeste md5 |
| audit | `audit/rejects`, `audit/dq_results` | Parquet | event_date |
| audit | `audit/file_checks`, `audit/runs`, `audit/outputs` | Parquet | run_date |
| audit | `audit/day_fingerprints`, `audit/dq_rules` | Parquet | - |
| audit | `audit/run_reports/<run_id>.json` | JSON | résumé lisible d'une exécution |
| audit | `audit/hive_checks/check_date=` | CSV | contrôles de `05_verify.sh` |

## Résultats en bref (jeu Docker, 90 jours, validés dans le conteneur sur YARN)

- 900 000 événements lus, 0 rejet, 447 123 lignes avec au moins un flag (49,7 %), 0 journée en quarantaine.
- 294 Mo de CSV deviennent 82 Mo de Parquet, soit **90 fichiers pour 90 partitions** (0,9 Mo par fichier).
- Seulement 31 journées distinctes : les 59 autres sont des rejeux. Sur 40 incidents détectés, **13 sont uniques** (2 majeurs).
- Disponibilité prod de 92,0 % contre des objectifs de 99 à 99,5 % : le budget d'erreur est consommé 8 à 16 fois. Le p95 vaut environ 3 fois le SLA sur toutes les applications.
- 48 déploiements analysés, aucune régression significative (|z| max = 2,92 pour un seuil de 3).
- HBase contient 98 429 lignes, soit 10,9 pour 100 événements : des agrégats, des incidents et un index, jamais une copie complète.

Les détails et notre interprétation se trouvent dans [docs/05_analyse_resultats.md](docs/05_analyse_resultats.md).

## Présentation et rendu

- Présentation (14 slides) : [`presentation/VIGIE_presentation.pdf`](presentation/VIGIE_presentation.pdf)
- Déroulé de la démonstration live de 10 minutes : [`docs/06_demo_10min.md`](docs/06_demo_10min.md)
- Enregistrement Teams de la présentation : joint au rendu Teams

| Livrable demandé | Où le trouver |
|---|---|
| Code : application Spark | `spark/vigie_job.py`, `spark/vigie/` |
| Code : scripts Hive | `hive/00_database.sql` à `hive/06_views.sql`, `scripts/03_hive.sh` |
| Code : scripts HBase | `hbase/`, `scripts/04_hbase.sh` |
| Documentation : architecture, partitionnement, schémas, limites | `docs/01` à `docs/04` |
| Résultats : chemins HDFS, tables Hive, requêtes, exemples HBase | ce README (Chemins produits), `hive/analyses/`, `hbase/02_demo_queries.rb` |
| Qualité : règles, rejets, résumé d'exécution | `docs/03_qualite_et_audit.md`, `audit/` dans HDFS, `scripts/demo_sandbox.sh` |
| Analyse : indicateurs et interprétation | `docs/05_analyse_resultats.md`, `docs/07_execution_docker.md` |
| Présentation | `presentation/VIGIE_presentation.pdf` |

## Documentation

1. [Architecture](docs/01_architecture.md)
2. [Schémas, partitionnement, formats, performance](docs/02_modele_et_partitionnement.md)
3. [Qualité, rejets, audit, traçabilité](docs/03_qualite_et_audit.md)
4. [Modèle HBase](docs/04_hbase.md)
5. [Indicateurs observés et interprétation](docs/05_analyse_resultats.md)
6. [Déroulé de la démonstration (10 min)](docs/06_demo_10min.md)
7. [Exécution sous Docker : problèmes rencontrés et résultats](docs/07_execution_docker.md)

## Versions cibles

Image Docker du cours : Hadoop 3.3.6, Spark 3.5.8, Hive 4.0.1, HBase 2.5.15, Python 3.10.
Le code n'utilise que la bibliothèque standard Python et PySpark : rien à installer avec pip
dans le conteneur, et aucune UDF Python (uniquement des fonctions natives Spark).
