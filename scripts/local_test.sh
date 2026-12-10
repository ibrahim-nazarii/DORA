#!/usr/bin/env bash
# Test sur le poste de développement, sans Hadoop : tests pytest, puis pipeline complet en Spark
# local (--master local[4]) sur une COPIE temporaire du datalake (le dossier fourni n'est jamais
# modifié), puis contrôle d'un fichier par partition et affichage du résumé du run.
# Usage : scripts/local_test.sh [chemin_du_datalake] [options du job Spark]
#   chemin par défaut : ../big-data/tp/08-dora-industrialisation/datalake
# Variables : PYTHON (défaut python3), SPARK_SUBMIT (défaut spark-submit),
#             KEEP_TMP=1 pour conserver la copie et les résultats après le test.
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

PYTHON="${PYTHON:-python3}"
SPARK_SUBMIT="${SPARK_SUBMIT:-spark-submit}"
DATALAKE="$DEFAULT_HOST_DATALAKE"
if [[ $# -gt 0 && "$1" != -* ]]; then
  DATALAKE="$1"
  shift
fi

check_prerequisites() {
  require_cmd "$PYTHON" "$SPARK_SUBMIT"
  [[ -d "$DATALAKE/raw/application_logs" && -d "$DATALAKE/reference" ]] \
    || die "datalake introuvable : $DATALAKE (attendu : raw/application_logs et reference)"
  "$PYTHON" -c 'import pyspark, pytest' 2> /dev/null \
    || die "pyspark et pytest requis pour $PYTHON (pip install -r spark/requirements-dev.txt)"
}

run_tests() {
  log "Tests unitaires : pytest spark/tests (PYTHONPATH=spark/src)"
  (cd "$PROJECT_ROOT" && PYTHONPATH="$PROJECT_ROOT/spark/src" "$PYTHON" -m pytest -q spark/tests)
}

# Copie du datalake et archive Python dans un dossier temporaire.
prepare_work_dir() {
  local tmp_root="${TMPDIR:-/tmp}"
  WORK_DIR="$(mktemp -d "${tmp_root%/}/dora_local.XXXXXX")"
  if [[ "${KEEP_TMP:-0}" == 1 ]]; then
    trap 'log "Copie et résultats conservés : $WORK_DIR/datalake"' EXIT
  else
    trap 'rm -rf "$WORK_DIR"' EXIT
  fi
  log "Copie du datalake dans $WORK_DIR/datalake"
  mkdir -p "$WORK_DIR/datalake"
  cp -R "$DATALAKE/raw" "$DATALAKE/reference" "$WORK_DIR/datalake/"
  (cd "$PROJECT_ROOT/spark/src" && "$PYTHON" -m zipfile -c "$WORK_DIR/dora_pipeline.zip" dora_pipeline)
}

# Même chemin d'exécution que sur YARN : archive passée par --py-files.
run_pipeline() {
  log "Pipeline complet : spark-submit --master local[4] sur file://$WORK_DIR/datalake"
  set +e
  PYSPARK_PYTHON="$PYTHON" PYSPARK_DRIVER_PYTHON="$PYTHON" "$SPARK_SUBMIT" \
    --master 'local[4]' --driver-memory 2g --name dora-tp08-local \
    --py-files "$WORK_DIR/dora_pipeline.zip" "$PROJECT_ROOT/spark/jobs/dora_pipeline_job.py" \
    --base-path "file://$WORK_DIR/datalake" "$@"
  JOB_RC=$?
  set -e
}

show_run_summary() {
  local json
  for json in "$WORK_DIR"/datalake/audit/runs_json/run_id=*/*.json; do
    [[ -f "$json" ]] || continue
    log "Résumé du run : $json"
    cat "$json"
    echo
  done
}

# Contrat : exactement un fichier Parquet par partition event_date. Écarts comptés dans ANOMALIES.
check_partition_files() {
  local dataset partition files partitions
  ANOMALIES=0
  for dataset in events app_daily_metrics team_daily_metrics; do
    partitions=0
    for partition in "$WORK_DIR/datalake/processed/$dataset"/event_date=*; do
      [[ -d "$partition" ]] || continue
      partitions=$((partitions + 1))
      files=$(find "$partition" -maxdepth 1 -name 'part-*.parquet' | wc -l)
      if ((files != 1)); then
        warn "processed/$dataset/$(basename "$partition") : $((files)) fichier(s) Parquet"
        ANOMALIES=$((ANOMALIES + 1))
      fi
    done
    log "processed/$dataset : $partitions partition(s)"
  done
}

show_export_sizes() {
  local table lines
  for table in incidents app_status error_requests sla_breaches_recent; do
    lines=$({ cat "$WORK_DIR/datalake/processed/hbase_export/$table"/part-* 2> /dev/null || true; } | wc -l)
    log "hbase_export/$table : $((lines)) ligne(s)"
  done
}

main() {
  check_prerequisites
  run_tests
  prepare_work_dir
  run_pipeline "$@"
  show_run_summary
  if ((JOB_RC != 0)); then
    die "job Spark en échec (code $JOB_RC ; 2 = FAILED_QUALITY)"
  fi
  check_partition_files
  show_export_sizes
  if ((ANOMALIES > 0)); then
    die "$ANOMALIES partition(s) sans exactement un fichier Parquet"
  fi
  log "Test local réussi"
}

main "$@"
