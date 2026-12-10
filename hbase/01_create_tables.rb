# Creation des tables HBase du projet DORA (hbase shell, JRuby, HBase 2.5).
# Fichier volontairement en ASCII : selon la locale, le shell HBase lit les scripts en US-ASCII.
#
# __NS__ est remplace par le namespace dora08_<utilisateur> par scripts/04_load_hbase.sh,
# qui execute la copie avec : hbase shell -n <copie>.rb < /dev/null
#
# Chaque table est supprimee puis recreee : le chargement ImportTsv qui suit part d'une
# table vide, il est donc rejouable sans doublon ni version parasite.
# COMPRESSION 'NONE' : portable, aucune bibliotheque native requise (Docker comme cluster).
# Pas de TTL : les horodatages des donnees sont historiques (2025-2026) et un TTL les ferait
# expirer aussitot ; la fenetre "recente" est appliquee par Spark au moment de l'export.

ns = '__NS__'

# Namespace cree s'il manque ; toute autre erreur (droits, connexion) est remontee.
begin
  create_namespace ns
rescue StandardError => e
  raise unless "#{e.class} #{e.message}" =~ /NamespaceExist|already exists/
  puts "Namespace #{ns} deja present"
end

family = lambda do |name, versions|
  { NAME => name, VERSIONS => versions, COMPRESSION => 'NONE' }
end

# Supprime la table si elle existe, puis la cree avec ses familles et ses points de decoupage.
recreate = lambda do |name, families, splits|
  table = "#{ns}:#{name}"
  if exists(table)
    disable(table) if is_enabled(table)
    drop(table)
  end
  options = families.dup
  options << { SPLITS => splits } unless splits.empty?
  create(table, *options)
end

# RowKey commencant par app_id : 5 regions a-b | c-e | f-l | m-o | p-z (12 applications).
app_splits = %w[c f m p]
# RowKey commencant par 2 caracteres hexadecimaux (sel md5) : 16 regions de 16 valeurs.
salt_splits = %w[10 20 30 40 50 60 70 80 90 a0 b0 c0 d0 e0 f0]

# incidents : RowKey <app_id>#<yyyyMMddHH du debut> ; state garde 5 versions (cycle de vie).
recreate.call('incidents',
              [family.call('info', 1), family.call('state', 5), family.call('links', 1)],
              app_splits)

# app_status : RowKey <app_id> ; une version par jour recent (horodatage = fin de journee).
recreate.call('app_status',
              [family.call('state', 7), family.call('links', 1)],
              [])

# error_requests : RowKey <sel md5 sur 2 caracteres>#<request_id> ; requetes 5xx uniquement.
recreate.call('error_requests',
              [family.call('r', 1), family.call('l', 1)],
              salt_splits)

# sla_breaches_recent : RowKey <app_id>#<timestamp inverse>#<event_id> ; plus recents en premier.
recreate.call('sla_breaches_recent',
              [family.call('b', 1), family.call('l', 1)],
              app_splits)

list_namespace_tables ns
