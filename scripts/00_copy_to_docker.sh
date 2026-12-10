#!/usr/bin/env bash
# Copie le projet et le datalake fourni dans le conteneur Docker tp-hadoop (à lancer sur l'HÔTE).
# Usage : scripts/00_copy_to_docker.sh docker [chemin_du_datalake]
#   chemin par défaut : ../big-data/tp/08-dora-industrialisation/datalake (dépôt du cours à côté du projet)
# Le projet est recopié à chaque appel (fichiers écrasés) ; le datalake n'est recopié que s'il
# diffère de la copie du conteneur (nombre de fichiers et volume en octets).
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

[[ "${1:-}" == docker ]] \
  || die "usage : $(basename "$0") docker [chemin_du_datalake] (copie vers le conteneur, depuis l'hôte)"
SOURCE_DATALAKE="${2:-$DEFAULT_HOST_DATALAKE}"
require_cmd docker

# Destinations dans le conteneur : valeurs par défaut de conf/docker.env.
unset PROJECT_DIR DATALAKE_LOCAL
# shellcheck source=../conf/docker.env
. "$PROJECT_ROOT/conf/docker.env"

container_exec() {
  docker exec --user root "$DOCKER_CONTAINER" "$@"
}

check_container() {
  local running
  running=$(docker inspect -f '{{.State.Running}}' "$DOCKER_CONTAINER" 2> /dev/null || true)
  [[ "$running" == true ]] \
    || die "conteneur $DOCKER_CONTAINER arrêté ou absent (cd big-data/tp/01-big-data-hadoop && docker compose up -d)"
}

# Lit la sortie de "wc -c" et résume : "<n> fichier(s), <octets> octets".
summarize_sizes() {
  awk '$2 != "total" { n++; bytes += $1 } END { printf "%d fichier(s), %d octets\n", n, bytes }'
}

copy_project() {
  log "Copie du projet $PROJECT_ROOT -> $DOCKER_CONTAINER:$PROJECT_DIR"
  container_exec mkdir -p "$PROJECT_DIR"
  docker cp "$PROJECT_ROOT/." "$DOCKER_CONTAINER:$PROJECT_DIR"
  container_exec chown -R hadoop:hadoop "$PROJECT_DIR"
  container_exec find "$PROJECT_DIR/scripts" -name '*.sh' -exec chmod +x {} +
}

copy_datalake() {
  local source_summary target_summary
  [[ -d "$SOURCE_DATALAKE/raw" && -d "$SOURCE_DATALAKE/reference" ]] \
    || die "datalake introuvable : $SOURCE_DATALAKE (attendu : raw/ et reference/)"
  source_summary=$(find "$SOURCE_DATALAKE" -type f -exec wc -c {} + | summarize_sizes)
  target_summary=$({ docker exec "$DOCKER_CONTAINER" find "$DATALAKE_LOCAL" -type f -exec wc -c {} + 2> /dev/null \
    || true; } | summarize_sizes)
  if [[ "$source_summary" == "$target_summary" ]]; then
    log "Datalake déjà présent dans le conteneur ($target_summary) : copie ignorée"
    return 0
  fi
  log "Copie du datalake $SOURCE_DATALAKE ($source_summary) -> $DOCKER_CONTAINER:$DATALAKE_LOCAL"
  container_exec rm -rf "$DATALAKE_LOCAL"
  container_exec mkdir -p "$DATALAKE_LOCAL"
  docker cp "$SOURCE_DATALAKE/." "$DOCKER_CONTAINER:$DATALAKE_LOCAL"
  container_exec chown -R hadoop:hadoop "$DATALAKE_LOCAL"
}

main() {
  check_container
  copy_project
  copy_datalake
  log "Suite, dans le conteneur :"
  log "  docker exec -it --user hadoop $DOCKER_CONTAINER bash"
  log "  cd $PROJECT_DIR && scripts/run_all.sh docker"
}

main
