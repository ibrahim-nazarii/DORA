#!/usr/bin/env bash
# Crée la base et les tables externes Hive (hive/01 à 06, partitions réparées), puis vérifie
# que les partitions Hive correspondent exactement aux dossiers HDFS ; le résultat est ajouté à
# audit/hive_partition_checks/check_date=<jour UTC>/checks.csv.
# Usage : scripts/03_create_hive.sh docker|cluster
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

load_env "${1:-}"
require_cmd beeline hdfs
init_work_dir

HQL_FILES=(
  hive/01_database.hql
  hive/02_raw_tables.hql
  hive/03_reference_tables.hql
  hive/04_processed_tables.hql
  hive/05_audit_tables.hql
  hive/06_repair_partitions.hql
)

# table Hive | dossier sous BASE | motif des dossiers de partition
PARTITION_CHECKS=(
  "raw_application_logs|raw/application_logs|year=*/month=*/day=*"
  "processed_events|processed/events|event_date=*"
  "processed_app_daily_metrics|processed/app_daily_metrics|event_date=*"
  "processed_team_daily_metrics|processed/team_daily_metrics|event_date=*"
)

create_tables() {
  local hql
  # Dossier de la base créé par l'utilisateur : le metastore n'a pas à écrire dans /user/<id>.
  hdfs dfs -mkdir -p "$HIVE_DB_LOCATION"
  for hql in "${HQL_FILES[@]}"; do
    beeline_file "$hql"
  done
}

# Partitions connues du metastore (ex. year=2025/month=12/day=01), triées.
hive_partitions() {
  beeline_run --silent=true --outputformat=tsv2 --showHeader=false \
    -e "SHOW PARTITIONS $HIVE_DB.$1;" 2> "$WORK_DIR/beeline.err" \
    | awk '/^[A-Za-z_][A-Za-z0-9_]*=/ && !/[ \t]/' \
    | LC_ALL=C sort
}

# Dossiers de partition présents dans HDFS, sous la même forme que SHOW PARTITIONS.
# Un motif sans correspondance (zone pas encore produite) donne une liste vide.
hdfs_partition_dirs() {
  local rel="$1" pattern="$2" depth
  depth=$(($(printf '%s' "$pattern" | tr -cd '/' | wc -c) + 1))
  { hdfs dfs -ls -d "$BASE/$rel/$pattern" 2> /dev/null || true; } \
    | awk -v d="$depth" '$1 ~ /^d/ {
        n = split($8, part, "/"); s = part[n - d + 1]
        for (i = n - d + 2; i <= n; i++) s = s "/" part[i]
        print s }' \
    | LC_ALL=C sort
}

# Ajoute une ligne CSV par table : check_ts,table_name,hive_partition_count,hdfs_dir_count,status,comment
# Statuts : OK (ensembles identiques), EMPTY (aucune partition des deux côtés), MISMATCH.
# Le nombre de tables en écart est placé dans MISMATCH_COUNT.
check_partitions() {
  local check_ts="$1" entry table rel pattern hive_count hdfs_count only_hive only_hdfs status comment
  MISMATCH_COUNT=0
  for entry in "${PARTITION_CHECKS[@]}"; do
    IFS='|' read -r table rel pattern <<< "$entry"
    if ! hive_partitions "$table" > "$WORK_DIR/hive.txt"; then
      cat "$WORK_DIR/beeline.err" >&2
      die "SHOW PARTITIONS impossible sur $HIVE_DB.$table"
    fi
    hdfs_partition_dirs "$rel" "$pattern" > "$WORK_DIR/hdfs.txt"
    hive_count=$(count_lines "$WORK_DIR/hive.txt")
    hdfs_count=$(count_lines "$WORK_DIR/hdfs.txt")
    only_hive=$(($(LC_ALL=C comm -23 "$WORK_DIR/hive.txt" "$WORK_DIR/hdfs.txt" | wc -l)))
    only_hdfs=$(($(LC_ALL=C comm -13 "$WORK_DIR/hive.txt" "$WORK_DIR/hdfs.txt" | wc -l)))
    if ((only_hive + only_hdfs > 0)); then
      status="MISMATCH"
      comment="$only_hdfs dossier(s) sans partition Hive et $only_hive partition(s) sans dossier"
      MISMATCH_COUNT=$((MISMATCH_COUNT + 1))
    elif ((hive_count == 0)); then
      status="EMPTY"
      comment="aucune partition ni dossier sous $BASE/$rel"
    else
      status="OK"
      comment="partitions Hive identiques aux dossiers de $BASE/$rel"
    fi
    # Pas de virgule dans les champs : la table Hive lit ce fichier comme un CSV sans guillemets.
    printf '%s,%s,%s,%s,%s,%s\n' "$check_ts" "$table" "$hive_count" "$hdfs_count" "$status" "$comment" \
      >> "$WORK_DIR/checks.csv"
    log "Partitions $table : Hive $hive_count, HDFS $hdfs_count -> $status"
  done
}

write_checks() {
  local check_date="$1"
  local dir="$BASE/audit/hive_partition_checks/check_date=$check_date"
  hdfs dfs -mkdir -p "$dir"
  # Ajout (et non remplacement) : chaque contrôle du jour reste tracé, distingué par check_ts.
  hdfs dfs -appendToFile "$WORK_DIR/checks.csv" "$dir/checks.csv"
  beeline_run --silent=true -e "MSCK REPAIR TABLE $HIVE_DB.audit_hive_partition_checks SYNC PARTITIONS;"
  log "Contrôle enregistré : $dir/checks.csv (table $HIVE_DB.audit_hive_partition_checks)"
}

main() {
  local check_ts
  log "Création de la base $HIVE_DB ($HIVE_DB_LOCATION) et des tables externes"
  create_tables
  log "Contrôle partitions Hive / dossiers HDFS"
  check_ts="$(utc_now)"
  : > "$WORK_DIR/checks.csv"
  check_partitions "$check_ts"
  write_checks "${check_ts%%T*}"
  if ((MISMATCH_COUNT > 0)); then
    die "$MISMATCH_COUNT table(s) avec des partitions Hive différentes des dossiers HDFS"
  fi
  log "Tables Hive prêtes dans la base $HIVE_DB"
}

main
