-- =============================================================================
-- 01_database.hql - Base Hive dédiée au projet
-- -----------------------------------------------------------------------------
-- Variables : db          = dora08_<utilisateur nettoyé>  (ex. dora08_hadoop)
--             db_location = /user/<id>/hive/<db>.db
--             base        = /user/<id>/datalake (gardé dans les propriétés)
--
-- Une base par utilisateur : sur le cluster partagé, chaque groupe a ses
-- propres tables sans collision de noms. La base ne contient aucune donnée :
-- toutes les tables sont EXTERNES et pointent vers le datalake.
-- IF NOT EXISTS : le fichier peut être rejoué sans erreur.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS ${hivevar:db}
COMMENT 'TP08 DORA - tables externes sur le datalake (raw, reference, processed, audit)'
LOCATION '${hivevar:db_location}'
WITH DBPROPERTIES ('projet'='dora-tp08', 'datalake'='${hivevar:base}');

USE ${hivevar:db};

-- Preuve pour le jury : emplacement HDFS de la base et propriétés.
DESCRIBE DATABASE EXTENDED ${hivevar:db};
