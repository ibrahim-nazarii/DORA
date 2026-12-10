#!/usr/bin/env bash
# Fonctions communes aux scripts du projet DORA (fichier à sourcer, pas à exécuter).
# Compatible bash 3.2 : il est aussi chargé sur l'hôte macOS (00_copy_to_docker.sh, local_test.sh).

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Datalake fourni, quand le dépôt du cours est cloné à côté du projet (hôte uniquement).
DEFAULT_HOST_DATALAKE="$PROJECT_ROOT/../big-data/tp/08-dora-industrialisation/datalake"

log() {
  printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

warn() {
  printf '[%s] ATTENTION : %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >&2
}

die() {
  printf '[%s] ERREUR : %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >&2
  exit 1
}

require_cmd() {
  local cmd
  for cmd in "$@"; do
    command -v "$cmd" >/dev/null 2>&1 || die "commande introuvable : $cmd"
  done
}

# Remplace tout caractère hors [A-Za-z0-9_] par '_' (noms de base Hive et de namespace HBase).
sanitize_name() {
  printf '%s' "$1" | tr -c 'A-Za-z0-9_' '_'
}

# Nombre de lignes et taille d'un fichier, sans les espaces ajoutés par certaines versions de wc.
count_lines() {
  local n
  n=$(wc -l < "$1")
  echo $((n))
}

file_size() {
  local n
  n=$(wc -c < "$1")
  echo $((n))
}

utc_now() {
  date -u '+%Y-%m-%dT%H:%M:%SZ'
}

utc_stamp() {
  date -u '+%Y%m%dT%H%M%SZ'
}

# Valide le premier argument (docker|cluster), charge conf/<env>.env et les profils Hadoop.
load_env() {
  case "${1:-}" in
    docker | cluster) ENV_NAME="$1" ;;
    *) die "environnement invalide : '${1:-}'. Usage : $(basename "$0") docker|cluster [options]" ;;
  esac
  PROJECT_DIR="$PROJECT_ROOT"
  # shellcheck source=/dev/null
  . "$PROJECT_ROOT/conf/$ENV_NAME.env"
  check_conf
  source_profiles
  if [[ "$(whoami)" != "$HDFS_USER" ]]; then
    warn "utilisateur courant $(whoami) différent de HDFS_USER=$HDFS_USER (Docker : docker exec --user hadoop)"
  fi
  log "Environnement $ENV_NAME : HDFS $BASE | Hive $HIVE_DB | HBase $HBASE_NS"
}

check_conf() {
  local var
  for var in HDFS_USER BASE DATALAKE_LOCAL PROJECT_DIR SAFE_USER HIVE_DB HIVE_DB_LOCATION \
    HBASE_NS BEELINE_URL SPARK_SUBMIT_ARGS; do
    [[ -n "${!var:-}" ]] || die "variable $var vide ou absente de conf/$ENV_NAME.env"
  done
  for var in HIVE_INIT MAPREDUCE_QUEUE PROFILE_SCRIPTS; do
    [[ -n "${!var+x}" ]] || die "variable $var absente de conf/$ENV_NAME.env (elle peut être vide)"
  done
}

# Les profils du cluster ne sont pas écrits pour "set -eu" : options suspendues le temps du chargement.
source_profiles() {
  local profile
  # Découpage sur les espaces voulu : liste de chemins sans espace.
  # shellcheck disable=SC2086
  for profile in $PROFILE_SCRIPTS; do
    if [[ -r "$profile" ]]; then
      set +eu
      # shellcheck source=/dev/null
      . "$profile"
      set -eu
    else
      warn "profil d'environnement introuvable : $profile"
    fi
  done
}

# Répertoire de travail temporaire, supprimé à la sortie du script.
init_work_dir() {
  WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dora.XXXXXX")"
  trap 'rm -rf "$WORK_DIR"' EXIT
}

# beeline non interactif (entrée standard fermée : aucune attente possible) dans la file YARN du projet.
beeline_run() {
  local args=(-u "$BEELINE_URL" -n "$HDFS_USER")
  if [[ -n "$MAPREDUCE_QUEUE" ]]; then
    args+=(--hiveconf "mapreduce.job.queuename=$MAPREDUCE_QUEUE")
  fi
  beeline "${args[@]}" "$@" < /dev/null
}

# Exécute un fichier HiveQL du projet avec les variables db, base et db_location.
beeline_file() {
  local args=(--hivevar "db=$HIVE_DB" --hivevar "base=$BASE" --hivevar "db_location=$HIVE_DB_LOCATION")
  if [[ -n "$HIVE_INIT" ]]; then
    args+=(-i "$PROJECT_DIR/$HIVE_INIT")
  fi
  [[ -f "$PROJECT_DIR/$1" ]] || die "fichier HiveQL introuvable : $1"
  log "beeline -f $1"
  beeline_run "${args[@]}" -f "$PROJECT_DIR/$1"
}

# Exécute un script hbase/*.rb après remplacement de __NS__ par le namespace (nécessite init_work_dir).
hbase_script() {
  local script
  script="$WORK_DIR/$(basename "$1")"
  [[ -f "$PROJECT_DIR/$1" ]] || die "script HBase introuvable : $1"
  sed "s/__NS__/$HBASE_NS/g" "$PROJECT_DIR/$1" > "$script"
  log "hbase shell -n $1 (namespace $HBASE_NS)"
  hbase shell -n "$script" < /dev/null
}
