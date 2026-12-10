#!/usr/bin/env bash
# Chargement du datalake fourni dans HDFS : zones raw et reference copiées sans jamais
# écraser un fichier existant, création des zones processed et audit, manifeste
# d'ingestion (taille, lignes, sha256, checksum HDFS), puis passage en lecture seule.
# Usage : scripts/01_load_hdfs.sh docker|cluster
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

load_env "${1:-}"
require_cmd hdfs sha256sum
init_work_dir

LOAD_ID="load_$(utc_stamp)"
SOURCE_ZONES=(raw reference)

check_local_datalake() {
  [[ -d "$DATALAKE_LOCAL/raw/application_logs" && -d "$DATALAKE_LOCAL/reference" ]] \
    || die "datalake local incomplet : $DATALAKE_LOCAL (attendu : raw/application_logs et reference)"
}

# Fichiers du datalake local, chemins relatifs (ex. raw/application_logs/year=.../application_logs.csv).
list_local_files() {
  (cd "$DATALAKE_LOCAL" && find "${SOURCE_ZONES[@]}" -type f ! -name '.*' | LC_ALL=C sort)
}

# Fichiers déjà présents dans HDFS : "chemin relatif<TAB>taille".
list_hdfs_files() {
  hdfs dfs -ls -R "$BASE/raw" "$BASE/reference" \
    | awk -v base="$BASE/" '$1 ~ /^-/ && index($8, base) == 1 { print substr($8, length(base) + 1) "\t" $5 }' \
    | LC_ALL=C sort
}

# Un fichier déjà présent n'est jamais réécrit ; une taille différente est signalée.
report_skipped() {
  local count rel hdfs_size local_size
  count=$(count_lines "$WORK_DIR/skipped.txt")
  if ((count == 0)); then
    return 0
  fi
  log "$count fichier(s) déjà présent(s) dans HDFS : ignorés, jamais écrasés (ex. $(head -n 1 "$WORK_DIR/skipped.txt"))"
  while IFS=$'\t' read -r rel hdfs_size; do
    local_size=$(file_size "$DATALAKE_LOCAL/$rel")
    if ((local_size != hdfs_size)); then
      warn "taille différente pour $rel : HDFS $hdfs_size octets, local $local_size octets (version HDFS conservée)"
    fi
  done < <(LC_ALL=C join -t $'\t' "$WORK_DIR/skipped.txt" "$WORK_DIR/hdfs.tsv")
}

# Copie fichier par fichier (zone déjà partiellement chargée).
upload_files() {
  local list="$1" rel
  local dirs=()
  while IFS= read -r rel; do
    dirs+=("$BASE/$(dirname "$rel")")
  done < "$list"
  hdfs dfs -mkdir -p "${dirs[@]}"
  while IFS= read -r rel; do
    hdfs dfs -put "$DATALAKE_LOCAL/$rel" "$BASE/$rel" < /dev/null
  done < "$list"
}

upload_missing() {
  local zone list count
  for zone in "${SOURCE_ZONES[@]}"; do
    list="$WORK_DIR/missing_$zone.txt"
    grep "^$zone/" "$WORK_DIR/missing.txt" > "$list" || true
    count=$(count_lines "$list")
    if ((count == 0)); then
      log "Zone $zone : aucun nouveau fichier"
      continue
    fi
    # Lève le verrou d'un chargement précédent (le propriétaire garde le droit de chmod).
    hdfs dfs -chmod -R u+w "$BASE/$zone"
    if grep -q "^$zone/" "$WORK_DIR/hdfs.txt"; then
      log "Zone $zone : $count fichier(s) manquant(s), copie fichier par fichier"
      upload_files "$list"
    else
      # Zone sans aucun fichier : une seule commande (le dossier existant est complété, pas remplacé).
      log "Zone $zone : copie de $count fichier(s) en une commande"
      hdfs dfs -put "$DATALAKE_LOCAL/$zone" "$BASE/"
    fi
  done
}

# Manifeste CSV sans en-tête : hdfs_path,size_bytes,line_count,sha256,hdfs_checksum,loaded_at,loaded_by
write_manifest() {
  local count loaded_at loaded_by rel file manifest_dir
  local paths=()
  count=$(count_lines "$WORK_DIR/missing.txt")
  if ((count == 0)); then
    log "Aucun fichier chargé : pas de manifeste pour ce passage"
    return 0
  fi
  loaded_at="$(utc_now)"
  loaded_by="$(whoami)"
  while IFS= read -r rel; do
    paths+=("$BASE/$rel")
  done < "$WORK_DIR/missing.txt"
  # Sortie de -checksum : chemin<TAB>algorithme<TAB>empreinte (un seul appel pour tous les fichiers).
  hdfs dfs -checksum "${paths[@]}" | awk -F'\t' '{ print $1 "\t" $2 ":" $3 }' > "$WORK_DIR/checksums.tsv"
  while IFS= read -r rel; do
    file="$DATALAKE_LOCAL/$rel"
    printf '%s\t%s\t%s\t%s\n' "$BASE/$rel" "$(file_size "$file")" "$(count_lines "$file")" \
      "$(sha256sum "$file" | cut -d ' ' -f 1)"
  done < "$WORK_DIR/missing.txt" > "$WORK_DIR/local_attributes.tsv"
  awk -F'\t' -v OFS=',' -v at="$loaded_at" -v by="$loaded_by" '
    NR == FNR { checksum[$1] = $2; next }
    { print $1, $2, $3, $4, ($1 in checksum ? checksum[$1] : "NONE"), at, by }
  ' "$WORK_DIR/checksums.tsv" "$WORK_DIR/local_attributes.tsv" > "$WORK_DIR/manifest.csv"
  manifest_dir="$BASE/audit/ingestion_manifest/load_id=$LOAD_ID"
  hdfs dfs -mkdir -p "$manifest_dir"
  hdfs dfs -put "$WORK_DIR/manifest.csv" "$manifest_dir/manifest.csv"
  log "Manifeste d'ingestion : $manifest_dir/manifest.csv ($count fichier(s))"
}

# Lecture seule pour tous sur raw et reference : effectif sur le cluster ; cosmétique dans
# Docker, où dfs.permissions.enabled=false désactive le contrôle des droits HDFS.
lock_source_zones() {
  hdfs dfs -chmod -R a-w "$BASE/raw" "$BASE/reference"
  log "Zones raw et reference en lecture seule (a-w)"
}

print_summary() {
  log "Résumé : $(count_lines "$WORK_DIR/missing.txt") fichier(s) chargé(s)," \
    "$(count_lines "$WORK_DIR/skipped.txt") déjà présent(s)," \
    "$(count_lines "$WORK_DIR/local.txt") fichier(s) dans $DATALAKE_LOCAL"
  hdfs dfs -count -v -h "$BASE/raw" "$BASE/reference"
}

main() {
  check_local_datalake
  log "Création des zones HDFS sous $BASE : raw, reference, processed, audit"
  hdfs dfs -mkdir -p "$BASE/raw" "$BASE/reference" "$BASE/processed" "$BASE/audit"

  list_local_files > "$WORK_DIR/local.txt"
  [[ -s "$WORK_DIR/local.txt" ]] || die "aucun fichier dans $DATALAKE_LOCAL"
  list_hdfs_files > "$WORK_DIR/hdfs.tsv"
  cut -f 1 "$WORK_DIR/hdfs.tsv" | LC_ALL=C sort > "$WORK_DIR/hdfs.txt"
  LC_ALL=C comm -23 "$WORK_DIR/local.txt" "$WORK_DIR/hdfs.txt" > "$WORK_DIR/missing.txt"
  LC_ALL=C comm -12 "$WORK_DIR/local.txt" "$WORK_DIR/hdfs.txt" > "$WORK_DIR/skipped.txt"

  report_skipped
  upload_missing
  write_manifest
  lock_source_zones
  print_summary
}

main
