-- Base Hive du projet VIGIE.
-- Variables transmises par scripts/03_hive.sh (beeline --hivevar) :
--   ${DB}     nom de la base (dora_vigie_<identifiant>)
--   ${DBDIR}  dossier HDFS de la base (/user/<identifiant>/hive/<base>.db)
--   ${BASE}   racine du data lake (/user/<identifiant>/datalake)
--
-- Une base par etudiant : le cluster est partage. La base n'a pas de stockage propre :
-- toutes les tables sont EXTERNAL et pointent vers les zones du data lake.

CREATE DATABASE IF NOT EXISTS ${DB}
COMMENT 'VIGIE - industrialisation du fil rouge DORA (tables externes sur le data lake)'
LOCATION '${DBDIR}'
WITH DBPROPERTIES ('datalake' = '${BASE}');

USE ${DB};
