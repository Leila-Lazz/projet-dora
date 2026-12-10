# Projet DORA – Industrialisation (Projet 08, Big Data)

EFREI – BDML4 – 2026/2027
Leila Lazzem et Hadi Hannawi

Dépôt GitHub : https://github.com/Leila-Lazz/projet-dora

## Le projet en quelques mots

Le but du projet est de reprendre le fil rouge DORA vu en TP et d'en faire une vraie chaîne Big
Data : on dépose les logs dans HDFS, on les nettoie et on les enrichit avec Spark, on les expose
dans Hive pour faire des analyses en SQL, et on met dans HBase ce qui doit être retrouvé très vite.

Les données sont celles fournies dans `tp/08-dora-industrialisation/datalake` du dépôt du cours :
les logs de 12 applications (une banque fictive) sur 3 mois, du 01/12/2025 au 28/02/2026,
soit 90 fichiers de 10 000 lignes, plus 6 référentiels (applications, équipes, budgets,
services, SLA, déploiements). On a appelé notre pipeline **VIGIE**, c'est le nom qu'on retrouve
dans le code (`spark/vigie/`) et dans les noms de tables.

L'idée qu'on a essayé de suivre du début à la fin : pouvoir expliquer chaque chiffre qu'on publie.
Chaque ligne produite garde l'identifiant de l'exécution qui l'a créée, chaque fichier brut a son
md5 dans un manifeste, et chaque ligne écartée est conservée avec la raison de son rejet.

## Ce qu'on a trouvé en travaillant sur les données

Les données n'ont aucune ligne vraiment invalide, mais en les regardant de près on a trouvé
trois choses qu'on ne s'attendait pas à voir :

- **59 journées sur 90 sont des copies d'autres journées.** On s'en est rendu compte parce que
  les mêmes incidents revenaient tous les 10 jours. On a alors calculé une empreinte du contenu de
  chaque journée (sans les identifiants ni les dates) : il n'y a que 31 journées différentes.
  Janvier et février recopient décembre. Du coup on détecte 40 incidents, mais seulement 13
  sont uniques.
- **47,6 % des logs pointent vers un déploiement qui n'a pas encore eu lieu**.
  On ne peut donc pas se fier au `deployment_id` des logs : pour mesurer l'effet d'un
  déploiement, on compare plutôt les 24 h avant et les 24 h après sa date.
- **La moitié des erreurs 5xx n'ont pas de code d'erreur**, ce qui rend le diagnostic impossible
  pour ces erreurs.

## Organisation du dépôt

```text
projet-dora/
├── conf/        réglages (seuils dans vigie.json, environnements docker.env et cluster.env)
├── spark/       l'application Spark : vigie_job.py et le package vigie/
├── hive/        création de la base, tables externes, partitions, vues, analyses q01 à q09
├── hbase/       création des tables, chargement, requêtes de démonstration
├── scripts/     les scripts à lancer dans l'ordre (00 à 05), run_all, demo_sandbox, reset
├── tests/       générateur du bac à sable et tests automatiques
├── docs/        la documentation détaillée (architecture, choix, qualité, HBase, résultats, démo)
└── demo/        l'enregistrement de la démonstration (VIGIE_demo.mp4)
```

Répartition : Leila a fait la partie Spark, l'ingestion, la configuration et la documentation ;
Hadi a fait la partie Hive et HBase et les scripts 03 à 05.

## Lancer le projet

### Sur Docker (conteneur `tp-hadoop` du TP 01)

Depuis le Mac / PC, on copie le projet et les données dans le conteneur :

```bash
git clone https://github.com/Leila-Lazz/projet-dora.git
docker cp projet-dora tp-hadoop:/home/hadoop/
docker cp <depot du cours>/tp/08-dora-industrialisation/datalake tp-hadoop:/home/hadoop/datalake08
docker exec tp-hadoop chown -R hadoop:hadoop /home/hadoop/projet-dora /home/hadoop/datalake08
docker exec -it --user hadoop tp-hadoop bash
```

Puis dans le conteneur :

```bash
cd ~/projet-dora
./scripts/run_all.sh ~/datalake08
```

`run_all.sh` enchaîne tout. On peut aussi lancer les étapes une par une :

| Script | Ce qu'il fait |
|---|---|
| `00_check_env.sh` | vérifie que HDFS, Spark, Hive et HBase répondent |
| `01_ingest_raw.sh ~/datalake08` | dépose les données dans HDFS (sans jamais écraser raw) et écrit le manifeste md5 |
| `02_run_spark.sh` | lance le traitement Spark complet |
| `03_hive.sh` | crée les tables Hive et synchronise les partitions (`03_hive.sh all` lance aussi les analyses) |
| `04_hbase.sh` | crée les tables HBase et les remplit |
| `05_verify.sh` | contrôles de fin : raw intact, partitions Hive = dossiers HDFS, lignes HBase = lignes exportées |
| `demo_sandbox.sh ~/datalake08` | démo des rejets et de la quarantaine sur un data lake de test séparé |

On peut aussi relancer Spark sur un seul jour ou une seule étape, par exemple
`./scripts/02_run_spark.sh --from 2026-01-15 --to 2026-01-15 --steps refine`.

Quelques pièges qu'on a rencontrés dans Docker (tout est détaillé dans `docs/07_execution_docker.md`) :

- avec moins de 5-6 Go de mémoire pour Docker Desktop, l'exécuteur Spark est tué (code 137).
  On a réduit la mémoire utilisée, et en dernier recours on peut lancer
  `VIGIE_SPARK_MASTER=local[2] ./scripts/02_run_spark.sh` ;
- HiveServer2 met plusieurs minutes à démarrer après le conteneur, donc il faut attendre que
  `00_check_env.sh` affiche `ok` pour Hive ;
- si `date` n'affiche pas UTC dans le conteneur, Hive peut décaler les heures d'une heure
  (lancer beeline avec `TZ=UTC`).

### Sur le cluster

```bash
export VIGIE_ENV=cluster
./scripts/run_all.sh <chemin du datalake sur le cluster>
```

Sur le cluster chacun a sa propre base Hive (`dora_vigie_<identifiant>`) et son propre namespace
HBase (`vigie_<identifiant>`), puisque le cluster est partagé.

### Tests sans Hadoop

```bash
pip install pyspark==3.5.*
DATALAKE_SRC=../datalake python3 -m unittest discover -s tests -v
```

## Les choix principaux

On les explique en détail dans `docs/02_modele_et_partitionnement.md`, en résumé :

- **Parquet** pour les sorties : en colonnes, bien compressé (294 Mo de CSV deviennent 82 Mo),
  et sans les problèmes d'ORC avec le Hive du cours qui étaient signalés au TP 06.
- **Partition par jour** pour les événements, et **un seul fichier par jour** (90 fichiers de
  0,9 Mo). On n'a pas partitionné par application car ça aurait fait 1 080 petits fichiers de
  75 Ko. À la place, les lignes sont triées par application dans chaque fichier.
- **Partition par mois** pour les petites tables d'indicateurs (quelques lignes par jour).
- **Écrasement dynamique des partitions** : si on relance un jour, seul ce jour est réécrit.
- **Qualité sur deux niveaux** : 9 règles qui rejettent les lignes inexploitables (envoyées dans
  `audit/rejects`) et 7 règles qui signalent les lignes douteuses sans les supprimer. Une journée
  avec plus de 5 % de rejets est mise en quarantaine.
- **HBase uniquement pour des accès par clé** : 4 tables pensées à partir des questions qu'on lui
  pose (un incident par son identifiant, le dernier état d'une application, les dernières
  dégradations, une requête par son `request_id`). Pas de copie complète : 98 429 lignes dans
  HBase pour 900 000 événements.

## Chemins produits dans HDFS

Tout est sous `/user/<identifiant>/datalake` :

| Zone | Chemin | Format |
|---|---|---|
| raw | `raw/application_logs/year=/month=/day=` | CSV fournis, jamais modifiés |
| reference | `reference/<référentiel>/` | CSV fournis |
| processed | `processed/events/event_date=` | Parquet |
| processed | `processed/app_hourly_health`, `app_daily_kpi`, `team_daily_kpi`, `incidents` (par `event_month`) | Parquet |
| processed | `processed/deployment_impact`, `team_delivery_metrics` | Parquet |
| processed | `processed/serving/hbase/<table>` | TSV pour le chargement HBase |
| audit | `audit/ingestion/` | manifeste (taille, lignes, md5 de chaque fichier) |
| audit | `audit/rejects`, `audit/dq_results`, `audit/file_checks`, `audit/day_fingerprints` | Parquet |
| audit | `audit/runs`, `audit/outputs`, `audit/run_reports/<run_id>.json` | traces de chaque exécution |
| audit | `audit/hive_checks/` | résultats de `05_verify.sh` |

## Résultats

Le run complet a tourné dans le conteneur Docker sur YARN, avec exactement les mêmes chiffres
qu'en développement. Les principaux résultats (détaillés dans `docs/05_analyse_resultats.md`) :

- 900 000 événements lus, 0 rejet, 90 fichiers Parquet ;
- disponibilité en prod de 92 % alors que les cibles sont de 99 % à 99,5 %, et un p95 qui vaut
  à peu près 3 fois le SLA pour toutes les applications. Comme c'est pareil partout, on pense que
  ce sont surtout les seuils des contrats qui sont mal calibrés, pas une application en
  particulier ;
- 40 incidents détectés, dont 13 uniques (2 classés majeurs avec les critères du règlement DORA) ;
- 48 déploiements analysés, aucun ne provoque de dégradation significative.

Les données sont synthétiques, donc beaucoup de chiffres sont très réguliers : on a essayé de ne
pas surinterpréter les petites différences entre applications.

## Démo enregistrée

[`demo/VIGIE_demo.mp4`](demo/VIGIE_demo.mp4) (7 min 40) : la démonstration complète, enregistrée dans
le conteneur Docker. On y voit les zones HDFS, le job Spark dans YARN, le bac à sable qualité
(une journée publiée, une en quarantaine, un fichier refusé), les requêtes Hive, les accès HBase,
puis les contrôles de `05_verify.sh`, tous OK.

## Documentation

1. [Architecture](docs/01_architecture.md)
2. [Schémas, partitionnement, formats, performance](docs/02_modele_et_partitionnement.md)
3. [Qualité, rejets, audit](docs/03_qualite_et_audit.md)
4. [Modèle HBase](docs/04_hbase.md)
5. [Résultats et interprétation](docs/05_analyse_resultats.md)
6. [Déroulé de la démonstration](docs/06_demo_10min.md)
7. [Exécution sous Docker : problèmes rencontrés et résultats](docs/07_execution_docker.md)

## Ce qu'on améliorerait avec plus de temps

- passer en temps réel (Kafka + Spark Structured Streaming) au lieu d'un traitement par lot ;
- ajouter un index par équipe dans HBase ;
- avoir une vraie heure de résolution des incidents pour calculer un vrai MTTR (là on utilise la
  durée de la rafale d'erreurs).

Versions utilisées (image Docker du cours) : Hadoop 3.3.6, Spark 3.5.8, Hive 4.0.1, HBase 2.5.15,
Python 3.10. Le code n'a besoin que de PySpark, rien à installer en plus dans le conteneur.
