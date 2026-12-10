-- =============================================================================
-- 06_repair_partitions.hql - Resynchronisation partitions Hive / dossiers HDFS
-- -----------------------------------------------------------------------------
-- Variables : db
--
-- À rejouer après chaque run Spark (scripts/03_create_hive.sh le fait) :
-- une nouvelle date ou un nouveau run_id crée un dossier que le métastore
-- ne connaît pas encore ; sans cette étape, Hive ne lirait pas ces données.
--
-- SYNC PARTITIONS (Hive >= 3) = ADD + DROP : ajoute les dossiers nouveaux ET
-- retire du métastore les partitions dont le dossier a disparu (ex. un run_id
-- d'audit supprimé à la main). Le métastore reflète ainsi exactement HDFS,
-- ce que vérifie ensuite le contrôle "partitions Hive = dossiers HDFS".
-- Tables externes : retirer une partition du métastore ne supprime aucun fichier.
-- Seules les 9 tables partitionnées sont concernées.
-- =============================================================================

USE ${hivevar:db};

-- Zone raw (year/month/day)
MSCK REPAIR TABLE raw_application_logs SYNC PARTITIONS;

-- Zone processed (event_date)
MSCK REPAIR TABLE processed_events SYNC PARTITIONS;
MSCK REPAIR TABLE processed_app_daily_metrics SYNC PARTITIONS;
MSCK REPAIR TABLE processed_team_daily_metrics SYNC PARTITIONS;

-- Zone audit (run_id, load_id, check_date)
MSCK REPAIR TABLE audit_rejects SYNC PARTITIONS;
MSCK REPAIR TABLE audit_quality_checks SYNC PARTITIONS;
MSCK REPAIR TABLE audit_runs SYNC PARTITIONS;
MSCK REPAIR TABLE audit_ingestion_manifest SYNC PARTITIONS;
MSCK REPAIR TABLE audit_hive_partition_checks SYNC PARTITIONS;
