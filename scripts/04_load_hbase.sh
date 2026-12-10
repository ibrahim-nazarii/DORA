#!/usr/bin/env bash
# Recrée les tables HBase (hbase/01_create_tables.rb) puis charge les exports TSV produits par
# Spark (processed/hbase_export/<table>) avec ImportTsv, et compare lignes TSV et lignes HBase.
# Usage : scripts/04_load_hbase.sh docker|cluster
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

load_env "${1:-}"
require_cmd hbase hdfs
init_work_dir

TABLES=(incidents app_status error_requests sla_breaches_recent)
EXPORT_DIR="$BASE/processed/hbase_export"

# Colonnes ImportTsv, dans l'ordre exact des colonnes des exports Spark.
import_columns() {
  case "$1" in
    incidents)
      echo "HBASE_ROW_KEY,info:app_id,info:app_name,info:team_id,info:criticality,info:start_ts,info:end_ts,info:duration_minutes,info:window_count,info:event_count,info:error_5xx_count,info:max_error_5xx_rate,info:max_sla_breach_rate,info:rto_minutes,info:rto_breached,state:status,state:severity,state:trigger_type,links:evidence_path,links:detected_run_id" ;;
    app_status)
      # HBASE_TS_KEY : fin de journée en epoch ms, chaque jour devient une version de la cellule.
      echo "HBASE_ROW_KEY,HBASE_TS_KEY,state:status,state:day,state:event_count,state:error_5xx_rate,state:sla_breach_rate,state:p95_response_time_ms,state:incident_window_count,links:metrics_path,links:last_incident_id" ;;
    error_requests)
      echo "HBASE_ROW_KEY,r:request_id,r:app_id,r:event_ts,r:status_code,r:error_code,r:severity,r:response_time_ms,r:endpoint,r:environment,r:team_id,r:trace_id,l:event_id,l:hdfs_partition_path" ;;
    sla_breaches_recent)
      echo "HBASE_ROW_KEY,b:event_ts,b:request_id,b:response_time_ms,b:sla_ms,b:sla_overshoot_ms,b:status_code,b:endpoint,b:severity,l:hdfs_partition_path" ;;
    *) die "table HBase inconnue : $1" ;;
  esac
}

# Vérifie chaque export avant de toucher aux tables : présence et nombre de colonnes.
# Écrit "table lignes clés_distinctes" dans tsv_stats.txt.
check_exports() {
  local table dirs=() stats lines keys min_nf max_nf expected
  for table in "${TABLES[@]}"; do
    dirs+=("$EXPORT_DIR/$table")
  done
  hdfs dfs -ls -d "${dirs[@]}" > /dev/null \
    || die "exports HBase absents sous $EXPORT_DIR : lancer d'abord 02_run_spark.sh"
  : > "$WORK_DIR/tsv_stats.txt"
  for table in "${TABLES[@]}"; do
    stats=$({ hdfs dfs -cat "$EXPORT_DIR/$table/part-*" 2> /dev/null || true; } \
      | awk -F'\t' '{ n++; if (!($1 in seen)) { seen[$1] = 1; u++ }
                      if (min == "" || NF < min) min = NF; if (NF > max) max = NF }
                    END { print n + 0, u + 0, min + 0, max + 0 }')
    read -r lines keys min_nf max_nf <<< "$stats"
    expected=$(($(import_columns "$table" | tr ',' '\n' | wc -l)))
    if ((lines > 0 && (min_nf != expected || max_nf != expected))); then
      die "export $table : $min_nf à $max_nf colonnes par ligne au lieu de $expected"
    fi
    log "Export $table : $lines ligne(s), $keys clé(s) distincte(s)"
    echo "$table $lines $keys" >> "$WORK_DIR/tsv_stats.txt"
  done
}

import_table() {
  local table="$1" start=$SECONDS columns
  columns=$(import_columns "$table")
  local options=("-Dimporttsv.columns=$columns" "-Dimporttsv.skip.bad.lines=false")
  if [[ -n "$MAPREDUCE_QUEUE" ]]; then
    options+=("-Dmapreduce.job.queuename=$MAPREDUCE_QUEUE")
  fi
  log "ImportTsv $EXPORT_DIR/$table -> $HBASE_NS:$table"
  # Séparateur : tabulation (valeur par défaut d'ImportTsv).
  hbase org.apache.hadoop.hbase.mapreduce.ImportTsv "${options[@]}" \
    "$HBASE_NS:$table" "$EXPORT_DIR/$table" < /dev/null
  log "ImportTsv $table terminé en $((SECONDS - start)) s"
}

# Compte les lignes HBase et les compare aux clés distinctes des exports
# (app_status : une ligne par application, les jours étant des versions).
verify_counts() {
  local table lines keys hbase_rows errors=0
  {
    for table in "${TABLES[@]}"; do
      echo "n = count('$HBASE_NS:$table', INTERVAL => 1000000, CACHE => 1000)"
      echo "puts \"HBASE_ROWS $table #{n}\""
    done
  } > "$WORK_DIR/counts.rb"
  hbase shell -n "$WORK_DIR/counts.rb" < /dev/null | tee "$WORK_DIR/counts.out"
  while read -r table lines keys; do
    hbase_rows=$(awk -v t="$table" '$1 == "HBASE_ROWS" && $2 == t { print $3 }' "$WORK_DIR/counts.out")
    if [[ ! "$hbase_rows" =~ ^[0-9]+$ ]]; then
      warn "$HBASE_NS:$table : comptage HBase illisible, comparaison impossible"
    elif ((hbase_rows != keys)); then
      warn "$HBASE_NS:$table : $hbase_rows ligne(s) HBase pour $keys clé(s) dans l'export"
      errors=$((errors + 1))
    else
      log "$HBASE_NS:$table : $hbase_rows ligne(s) HBase ($lines ligne(s) TSV)"
    fi
  done < "$WORK_DIR/tsv_stats.txt"
  if ((errors > 0)); then
    die "$errors table(s) HBase incomplète(s)"
  fi
}

main() {
  local table
  check_exports
  log "Création des tables dans le namespace $HBASE_NS (suppression préalable si elles existent)"
  hbase_script hbase/01_create_tables.rb
  for table in "${TABLES[@]}"; do
    import_table "$table"
  done
  verify_counts
  log "Chargement HBase terminé (namespace $HBASE_NS)"
}

main
