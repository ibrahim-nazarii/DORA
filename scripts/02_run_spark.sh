#!/usr/bin/env bash
# Construit l'archive Python du pipeline, soumet le job Spark puis affiche le résumé d'exécution.
# Usage : scripts/02_run_spark.sh docker|cluster [options du job]
#   ex. : scripts/02_run_spark.sh docker --start-date 2026-01-15 --end-date 2026-01-15
# Les options sont transmises telles quelles à spark/jobs/dora_pipeline_job.py ; un --run-id
# est ajouté s'il manque, pour retrouver l'audit du run à la fin.
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

load_env "${1:-}"
shift
require_cmd spark-submit python3 hdfs

PACKAGE="spark/dist/dora_pipeline.zip"
JOB="spark/jobs/dora_pipeline_job.py"
APP_NAME="dora-tp08-pipeline"

build_package() {
  log "Construction de l'archive $PACKAGE"
  rm -f "$PROJECT_DIR/$PACKAGE"
  mkdir -p "$(dirname "$PROJECT_DIR/$PACKAGE")"
  (cd "$PROJECT_DIR/spark/src" && python3 -m zipfile -c "$PROJECT_DIR/$PACKAGE" dora_pipeline)
}

# Valeur de --run-id parmi les options du job (formes "--run-id X" et "--run-id=X"), vide sinon.
run_id_from_args() {
  local previous="" arg
  for arg in "$@"; do
    case "$arg" in
      --run-id=*) printf '%s' "${arg#--run-id=}"; return 0 ;;
    esac
    if [[ "$previous" == "--run-id" ]]; then
      printf '%s' "$arg"
      return 0
    fi
    previous="$arg"
  done
  return 0
}

# Affiche le résumé JSON du run et renvoie son statut dans RUN_STATUS (vide si absent).
# En mode cluster, YARN ne transmet pas le code de sortie 2 du driver : le statut écrit
# dans l'audit est donc la seule source fiable pour distinguer FAILED_QUALITY et FAILED.
show_audit() {
  local run_id="$1" summary
  local json_dir="$BASE/audit/runs_json/run_id=$run_id"
  RUN_STATUS=""
  log "Résumé d'exécution : $json_dir"
  if summary=$(hdfs dfs -cat "$json_dir/*.json" 2> /dev/null); then
    printf '%s\n' "$summary"
    RUN_STATUS=$(printf '%s' "$summary" | grep -o '"status":"[A-Z_]*"' | head -n 1 | cut -d'"' -f4 || true)
  else
    warn "résumé JSON introuvable : le job a échoué avant l'écriture de l'audit"
  fi
  log "Audit du run : $BASE/audit/{runs,runs_json,quality_checks,rejects}/run_id=$run_id"
  log "Logs complets (driver compris en mode cluster) : yarn logs -applicationId <yarn_application_id du résumé>"
}

main() {
  local run_id rc submit_args
  run_id="$(run_id_from_args "$@")"
  if [[ -z "$run_id" ]]; then
    run_id="run_$(utc_stamp)"
    set -- "$@" --run-id "$run_id"
  fi
  build_package
  # Découpage sur les espaces voulu : SPARK_SUBMIT_ARGS est une liste d'options sans espace interne.
  read -r -a submit_args <<< "$SPARK_SUBMIT_ARGS"
  log "spark-submit $SPARK_SUBMIT_ARGS (run_id=$run_id)"
  cd "$PROJECT_DIR"
  set +e
  spark-submit "${submit_args[@]}" --name "$APP_NAME" --py-files "$PACKAGE" "$JOB" --base-path "$BASE" "$@"
  rc=$?
  set -e
  show_audit "$run_id"
  case "$RUN_STATUS:$rc" in
    SUCCESS:0) log "Job Spark terminé avec succès (run_id=$run_id)" ;;
    FAILED_QUALITY:* | *:2)
      die "Run arrêté par le contrôle qualité (FAILED_QUALITY) : voir $BASE/audit/quality_checks/run_id=$run_id" ;;
    SUCCESS:*) die "Statut SUCCESS dans l'audit mais spark-submit a renvoyé le code $rc (run_id=$run_id) : vérifier les logs YARN" ;;
    *) die "Échec du job Spark (statut '${RUN_STATUS:-inconnu}', code $rc, run_id=$run_id) : voir le résumé ci-dessus et les logs YARN" ;;
  esac
}

main "$@"
