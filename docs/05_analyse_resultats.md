# 5. Indicateurs observés et interprétation

Chiffres obtenus sur le jeu Docker (01/12/2025 au 28/02/2026, 900 000 événements). Tous se
retrouvent avec les requêtes de `hive/analyses/`. Sauf mention contraire, les indicateurs SLA ne
portent que sur la **prod** (675 101 événements, 75 %).

## 5.1 Volumes

| Mesure | Valeur | Requête |
|---|---|---|
| Événements par jour | 10 000 (raw = publié, écart 0) | q01 |
| Événements publiés | 900 000 sur 90 partitions | q01 |
| Journées distinctes | **31** (59 rejeux) | q08 |
| Taille raw / processed | 294 Mo CSV / 82 Mo Parquet | q08 |
| Fichiers `events` | 90 (1 par partition, 0,9 Mo) | q08 |

**Interprétation.** Le volume est parfaitement régulier : 10 000 événements par jour, 75 % en prod,
12 applications à environ 830 événements par jour chacune. Pour nous, c'est le signe d'un jeu
synthétique à distribution uniforme, et la détection de rejeu le confirme : janvier et février
recopient des journées de décembre. On a gardé ce constat en tête pour tout le reste de l'analyse,
car les écarts entre applications sont faibles et beaucoup relèvent du bruit statistique.

## 5.2 Erreurs par application

| Application | Criticité | Taux 5xx (prod) | Burn rate moyen |
|---|---|---|---|
| ticketing-api | medium | 8,40 % | 8,4 |
| payment-api | critical | 8,28 % | 16,5 |
| billing-worker | high | 8,08 % | 8,1 |
| datalake-ingest | high | 8,08 % | 8,1 |
| … | | | |
| **Ensemble** | | **7,96 %** | |

Les 12 applications sont toutes entre 7,9 % et 8,4 %. Avec environ 56 000 requêtes par application,
l'erreur type d'un taux de 8 % vaut environ 0,11 point : l'écart entre la première et la dernière
application (0,5 point) est réel mais faible. Aucune application ne se détache vraiment.

Ce qui distingue les applications, c'est leur **objectif**. Pour un même taux d'erreur, une
application critique (cible 99,5 %) consomme son budget d'erreur deux fois plus vite qu'une
application à 99 % : burn rate de 16 contre 8. C'est pour ça que payment-api, auth-service et
risk-engine arrivent en tête du classement par burn rate et non par taux d'erreur.

Diagnostic des erreurs (q02) : les 5xx se répartissent de façon égale entre les 6 dépendances
(redis 9 140, postgres 9 003… partner_api 8 819) et les 4 codes d'erreur (≈ 9 000 chacun).
**49,8 % des 5xx n'ont pas d'error_code** (flag F03). Il n'y a donc aucune piste de cause dominante
dans les données. Une vraie panne de dépendance se verrait comme un pic sur une seule ligne de ce
tableau.

## 5.3 SLA et disponibilité

| Indicateur | Valeur |
|---|---|
| Taux de dépassement du SLA de latence | 29,7 % des requêtes, pour **toutes** les applications (29,6 à 30,2 %) |
| p95 / SLA | entre 3,0 et 3,2 pour toutes les applications |
| Disponibilité prod | 92,0 % (cibles : 99 % ou 99,5 %) |
| Jours où l'objectif est tenu | **0 sur 90** pour chaque application |
| Burn rate du budget d'erreur | 7,9 (cible 99 %) et 16,1 (cible 99,5 %) |
| Heures dégradées | 824 DEGRADED + 26 CRITICAL sur 25 920 heures (3,3 %) |

**Interprétation.** Un taux de dépassement de 30 % identique partout, avec un p95 qui vaut toujours
3 fois le SLA, montre que **le SLA est proportionnel au temps de réponse simulé** : les applications
critiques ont un SLA de 250 ms et un p95 d'environ 780 ms, les applications « low » un SLA de
1 500 ms et un p95 d'environ 4 700 ms. Ce n'est donc pas un problème d'application en particulier,
c'est un problème de calibrage. Les contrats SLA ne correspondent pas au comportement réel des
services. Dans une vraie équipe, on renégocierait les seuils ou on lancerait un chantier de
performance global.

Pour la disponibilité, c'est le même constat : avec environ 8 % de 5xx stationnaires, une cible
de 99 % est impossible à tenir. Au rythme observé, le budget d'erreur d'un mois est consommé en
environ 2 jours pour les applications critiques (30 / 16) et en 4 jours pour les autres (30 / 8).

C'est pour cette raison qu'on a fixé les seuils de santé horaire (`conf/vigie.json`) par rapport
au comportement observé (DEGRADED si 20 % d'erreurs ou 55 % de dépassements dans l'heure) plutôt
qu'aux cibles contractuelles. Avec les cibles contractuelles, 100 % des heures seraient en alerte,
et une alerte permanente n'apprend rien.

## 5.4 Indicateurs par équipe

| Équipe | Dispo prod | Heures dégradées | Coût indicatif (€) | Incidents uniques | MTTR (min) |
|---|---|---|---|---|---|
| Payments | 91,82 % | 118 | 5 658 | 1 | 13,1 |
| Support | 91,91 % | 160 | 3 288 | 1 | 5,7 |
| Risk | 91,99 % | 170 | 10 091 | 2 | 12,6 |
| Data Platform | 92,09 % | 148 | 10 306 | 3 | 10,3 |
| Identity | 92,20 % | 133 | 5 466 | 4 | 9,8 |
| Mobile | 92,26 % | 121 | 4 144 | 2 | 7,8 |

Le coût indicatif valorise chaque heure dégradée au coût horaire du budget run de l'équipe
(`run_budget / 8 760`). Total : environ 38 950 € sur 90 jours, soit 5 à 8 % du budget run mensuel
selon les équipes et les mois (q04). Data Platform et Risk ont les budgets run les plus élevés : à nombre
d'heures dégradées comparable, ce sont elles qui « coûtent » le plus.

Le référentiel budgétaire ne contient que 2026. Le budget 2026 est aussi appliqué à décembre 2025
(colonne `budget_year` conservée), et ce choix est documenté.

## 5.5 Incidents

| | Détectés | Uniques (hors rejeux) |
|---|---|---|
| MAJEUR | 5 | 2 |
| SIGNIFICATIF | 21 | 6 |
| MINEUR | 14 | 5 |
| **Total** | **40** | **13** |

Un incident est une rafale d'au moins 5 erreurs 5xx en prod sur une même application, chaque erreur
arrivant moins de 5 minutes après la précédente. Le seuil a été calibré sur la distribution réelle
des rafales : avec 3 erreurs minimum, on aurait plus de 1 100 « incidents » de bruit.

Les 2 incidents majeurs uniques :

| Incident | Durée | Erreurs / requêtes | Critères remplis |
|---|---|---|---|
| INC-20251201-0856-payment-api | 13,1 min | 5 / 16 | service critique + données (hdfs) + étendue (3 régions) |
| INC-20251231-1212-auth-service | 7,5 min | 6 / 7 (86 %) | service critique + clients (2 sessions client) + étendue |

La classification reprend la logique de l'article 8 du règlement délégué (UE) 2024/1772 : un
incident est majeur s'il touche un **service critique** et, en plus, s'il entraîne un **risque sur
les données** ou remplit **au moins deux autres critères** (clients touchés, durée, étendue
géographique, impact économique). Nos seuils sont adaptés à l'échelle du jeu (quelques minutes,
quelques sessions) et non aux seuils réglementaires. Ils servent à montrer la mécanique : on les
change dans `conf/vigie.json`.

Le MTTR est ici la durée moyenne des rafales : le jeu ne contient pas d'horodatage de résolution.
Aucun incident ne dépasse le RTO de 60 minutes.

## 5.6 Déploiements

- 48 déploiements (4 par application, tous en janvier), 19 blue/green, 16 rolling, 13 canary.
- Aucun verdict REGRESSION ni AMELIORATION : |z| maximum = 2,92 (dep-datalake-ingest-002,
  +4,4 points d'erreur), juste sous le seuil de 3.
- Taux d'échec des changements : 0 pour toutes les équipes, 0,62 déploiement par semaine.

**Interprétation.** Avec environ 640 requêtes prod de part et d'autre de chaque déploiement, il
faudrait un écart de plus de 4,5 points pour conclure. Le jeu ne simule aucun effet des mises en
production : nos 48 verdicts STABLE sont cohérents avec ça. On a aussi vu que dep-billing-worker-001
et -003 ont exactement les mêmes chiffres avant et après : les 4-5 et 14-15 janvier rejouent les
mêmes journées de décembre. Les rejeux faussent donc aussi les comparaisons avant/après.

On n'a pas utilisé le `deployment_id` porté par les logs : 47,6 % des événements pointent vers un
déploiement pas encore réalisé (F01). Une analyse « par version » aurait mélangé des événements
d'avant et d'après la mise en production.

## 5.7 Ce qu'on recommanderait à l'équipe d'exploitation

1. Corriger l'instrumentation : un `error_code` sur chaque 5xx et un `deployment_id` cohérent avec
   la version réellement en service.
2. Revoir les SLA de latence et les cibles de disponibilité, ou lancer un plan de performance, car
   les contrats actuels sont violés en permanence.
3. Contrôler les dépôts en amont : 59 journées rejouées seraient passées inaperçues sans contrôle
   d'empreinte, avec des incidents comptés trois fois.
4. Garder l'analyse avant/après déploiement : elle ne détecte rien ici, mais c'est elle qui donnera
   le taux d'échec des changements dès que des régressions réelles apparaîtront.
