# 3. Qualité, rejets et audit

## 3.1 Trois niveaux de contrôle

| Niveau | Contrôle | Conséquence |
|---|---|---|
| **Fichier** | L'en-tête CSV doit être identique au contrat (mêmes colonnes, même ordre) | Fichier refusé en entier, tracé dans `audit/file_checks` (`HEADER_CONTRACT`) |
| **Fichier** | Lignes lues par Spark = lignes du manifeste d'ingestion − 1 | `RECONCILIATION` OK / MISMATCH |
| **Journée** | Empreinte de contenu comparée aux journées déjà vues | `REPLAY_DETECTION` ORIGINAL / REPLAY (politique `flag` ou `quarantine`) |
| **Journée** | Taux de rejet > `max_reject_ratio` (5 %) | Journée **en quarantaine** : non publiée, `gate_status = QUARANTINED` |
| **Ligne** | 9 règles REJECT | Ligne envoyée dans `audit/rejects` |
| **Ligne** | 7 règles FLAG | Ligne publiée, code ajouté dans `dq_flags` |

Pourquoi deux niveaux par ligne : rejeter toute ligne suspecte aurait vidé décembre (100 % des
lignes portent F01). À l'inverse, garder une ligne sans application ou sans date fausserait tous les
indicateurs. On rejette ce qui rend la ligne **inexploitable**, et on signale ce qui la rend
**douteuse**.

## 3.2 Catalogue des règles

Les règles sont déclarées comme des données dans `quality.rule_catalogue()`. Elles sont évaluées
**en une seule passe**, puis le catalogue est publié dans `audit/dq_rules` (table Hive
`audit_dq_rules`).

| Règle | Niveau | Condition de violation |
|---|---|---|
| R01_UNPARSABLE | REJECT | ligne illisible ou valeur incompatible avec le type (`_corrupt_record`) |
| R02_MISSING_FIELD | REJECT | un des 11 champs obligatoires est vide |
| R03_PARTITION_MISMATCH | REJECT | `event_date` ≠ date du dossier HDFS, ou ≠ date de `event_ts`, ou `event_hour` ≠ heure |
| R04_STATUS_DOMAIN | REJECT | `status_code` hors de [100, 599] |
| R05_MEASURE_RANGE | REJECT | mesure négative ou temps de réponse > 120 s |
| R06_UNKNOWN_APP | REJECT | `app_id` absent du référentiel |
| R07_TEAM_MISMATCH | REJECT | `team_id` ≠ équipe propriétaire de l'application |
| R08_DOMAIN_VALUE | REJECT | `environment` ou `severity` hors liste |
| R09_DUPLICATE_EVENT | REJECT | `event_id` déjà vu dans le lot (on garde la 1re occurrence) |
| F01_DEPLOY_BEFORE_RELEASE | FLAG | l'événement pointe vers un déploiement postérieur à lui-même |
| F02_UNKNOWN_DEPLOYMENT | FLAG | `deployment_id` inconnu ou d'une autre application |
| F03_ERROR_WITHOUT_CODE | FLAG | 5xx sans `error_code` |
| F04_SEVERITY_STATUS | FLAG | `severity` incohérente avec le `status_code` |
| F05_SLA_FLAG_MISMATCH | FLAG | `is_sla_breach` ≠ recalcul `response_time_ms > sla_ms` |
| F06_LATENCY_OUTLIER | FLAG | temps de réponse > 10 × SLA |
| F07_ENDPOINT_MISMATCH | FLAG | `endpoint` différent du référentiel services |

Une condition qui vaut NULL (valeur absente) ne déclenche pas la règle : l'absence est traitée une
seule fois, par R02. Une ligne peut violer plusieurs règles ; `reject_reason` garde la première et
`reject_rules` la liste complète.

## 3.3 Stockage des rejets

`audit/rejects/event_date=.../` (Parquet), table Hive `audit_rejects` :

| Colonne | Contenu |
|---|---|
| run_id | exécution qui a rejeté la ligne |
| event_date | date **du dossier** (connue même si la ligne est illisible) |
| reject_reason / reject_rules | première règle / toutes les règles violées |
| source_rel_path | fichier brut d'origine |
| raw_record | ligne brute (`_corrupt_record`) ou reconstitution JSON des champs lus |

On peut corriger une ligne rejetée et la rejouer sans relire tout le fichier source.

## 3.4 Ce que les contrôles ont trouvé sur les données fournies

| Contrôle | Résultat | Lecture |
|---|---|---|
| Règles REJECT | 0 ligne sur 900 000 | Données techniquement propres |
| F01 | 428 554 lignes (47,6 %) : 100 % en décembre, 38 % en janvier, 0 % en février | Les logs se rattachent à un déploiement **tiré au hasard** parmi les 4 versions de l'application, y compris des versions pas encore livrées. Le `deployment_id` des logs ne permet donc pas de mesurer l'effet d'une mise en production : `changes.py` utilise des fenêtres de temps autour de `deployed_at`. |
| F03 | 35 647 lignes, soit **49,8 % des erreurs 5xx** | La moitié des erreurs ne sont pas diagnosticables. Pour DORA (analyse de cause), c'est la première chose à corriger côté applications. |
| Rejeu | **59 journées sur 90** sont des copies de 31 journées d'origine | Voir ci-dessous |
| Réconciliation | 90 fichiers OK | Aucune ligne perdue entre le dépôt et Spark |

### Détection de rejeu

En analysant les incidents, on a remarqué qu'ils se répétaient à l'identique (même application,
même minute, même durée) tous les 10 jours. On a alors calculé une empreinte par journée :
somme de hash par ligne, sans `event_id` ni les parties « date » de `event_ts` et `request_id`.
Une somme ne dépend pas de l'ordre des lignes.

```text
2025-12-01  original
2026-01-01  rejeu de 2025-12-01      2026-01-21  rejeu de 2025-12-11
2026-01-11  rejeu de 2025-12-01      2026-02-01  rejeu de 2025-12-01
...         (31 empreintes distinctes pour 90 journees)
```

Toutes les journées de janvier et février reproduisent une journée de décembre. Le jeu ne contient
donc que **310 000 événements réellement distincts**. Les volumes et les KPI journaliers restent
justes jour par jour. En revanche, compter les incidents sur toute la période sans dédoublonnage
reviendrait à compter 3 fois les mêmes : la vue `v_incidents_unique` et les indicateurs de livraison
excluent donc les incidents des journées rejouées.

`quality.replay_policy` vaut `flag` par défaut. Avec `quarantine`, les journées rejouées ne sont
pas publiées.

### Démonstration sur un bac à sable

Les données fournies ne contiennent aucune ligne invalide. Pour montrer que les règles
fonctionnent, `tests/make_fixtures.py` fabrique 3 journées dans un data lake **séparé**
(`/user/<id>/datalake_sandbox`, jamais la zone raw réelle) :

| Jour | Anomalies injectées | Résultat obtenu |
|---|---|---|
| 2026-03-01 | 10 lignes invalides (2,5 %) + 1 doublon + 4 incohérences | 11 rejets (R01 à R09), 389 lignes publiées, flags F03/F04 |
| 2026-03-02 | 80 lignes invalides (20 %) | 81 rejets, journée **en quarantaine** |
| 2026-03-03 | deux colonnes inversées dans l'en-tête | fichier **refusé** (HEADER_CONTRACT) |

Ces résultats sont vérifiés automatiquement par `tests/test_pipeline.py`.

## 3.5 Audit d'exécution

Chaque exécution reçoit un `run_id` (`AAAAMMJJTHHMMSSZ-xxxxxx`), recopié dans toutes les lignes
produites.

| Trace | Contenu | Table Hive |
|---|---|---|
| `audit/runs` | une ligne par étape : statut, durée, métriques JSON, message d'erreur | `audit_runs` |
| `audit/outputs` | nombre de fichiers et taille par partition écrite | `audit_outputs` |
| `audit/run_reports/<run_id>.json` | rapport lisible : arguments, configuration complète, version Spark, application YARN | - |
| `audit/dq_results` | violations par règle et par jour, taux de rejet, statut du gate | `audit_dq_results` |
| `audit/file_checks` | contrat d'en-tête, réconciliation, rejeu (journal en ajout) | `audit_file_checks` |
| `audit/ingestion` | manifeste md5 / taille / lignes de chaque fichier raw | `audit_ingestion_manifest` |
| `audit/hive_checks` | résultats de `05_verify.sh` | `audit_hive_checks` |

Extrait de rapport :

```json
{
  "run_id": "20261203T091249Z-a7ec88",
  "arguments": { "from": "2025-12-01", "to": "2026-02-28",
                 "steps": ["refine", "kpi", "detect", "changes", "serve"] },
  "spark": { "application_id": "...", "shuffle_partitions": "8" },
  "status": "SUCCESS",
  "steps": [
    { "step": "refine", "scope": "2025-12", "status": "SUCCESS", "duration_s": 37.88,
      "metrics": { "files_found": 31, "files_refused": 0, "rows_read": 310000,
                   "rows_rejected": 0, "rows_flagged": 310000, "rows_published": 310000,
                   "quarantined_dates": [], "replayed_dates": 0, "recon_mismatch": 0 } }
  ]
}
```

Le même résumé s'affiche en fin de job (`RESUME D'EXECUTION`) avec, pour chaque jeu de données,
le nombre de partitions, de fichiers et la taille écrite.

Si une étape échoue, l'exception est enregistrée (statut `FAILED`, message), le rapport est quand
même écrit (bloc `finally`) et le job sort avec le code 1.

## 3.6 Intégrité de la zone raw

1. `01_ingest_raw.sh` n'écrase jamais une journée existante (ajout seul).
2. Après le dépôt, `raw` passe en lecture seule (`chmod a-w`). Attention : l'image Docker désactive
   les permissions HDFS, la protection n'y est donc pas effective (elle l'est sur le cluster).
3. Un snapshot HDFS est créé quand le compte en a le droit (`hdfs dfs -ls raw/.snapshot`).
4. `05_verify.sh` recalcule le md5 de chaque fichier raw et le compare au manifeste : **90/90
   identiques** après traitement, preuve que Spark n'a rien modifié.
