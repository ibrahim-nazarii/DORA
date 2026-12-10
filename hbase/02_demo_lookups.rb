# Demonstration des acces rapides HBase (hbase shell, JRuby, HBase 2.5).
# Fichier volontairement en ASCII : selon la locale, le shell HBase lit les scripts en US-ASCII.
#
# __NS__ est remplace par le namespace par scripts/05_demo.sh. A la main (Docker) :
#   sed 's/__NS__/dora08_hadoop/g' hbase/02_demo_lookups.rb > /tmp/demo.rb && hbase shell /tmp/demo.rb
#
# Identifiants reels, calcules sur les CSV fournis (fenetres horaires prod, seuils par defaut) :
#   payment-api#2026022013     incident de payment-api (criticite critical, donc P1) le 20/02/2026
#                              a 13 h ; dernier incident de l'application avant la fenetre recente
#   datalake-ingest#2026020210 incident de 2 fenetres consecutives : 120 min > RTO de 60 min
#   req-20260220-00000282      requete payment-api en erreur 500 (DEPENDENCY_DOWN) a 13:44,
#                              pendant l'incident ci-dessus
require 'digest'

ns = '__NS__'
app_id = 'payment-api'
incident_id = 'payment-api#2026022013'
rto_incident_id = 'datalake-ingest#2026020210'
request_id = 'req-20260220-00000282'
# Prefixe d'une application : de '<app>#' (inclus) a '<app>$' (exclu), car '$' suit '#' en ASCII.
app_start = app_id + '#'
app_stop = app_id + '$'

puts '=== 1. Incident par identifiant : get sur la RowKey'
get "#{ns}:incidents", incident_id

puts '=== 2. Incident hors RTO : duree, RTO et severite'
get "#{ns}:incidents", rto_incident_id,
    { COLUMN => ['info:duration_minutes', 'info:rto_minutes', 'info:rto_breached', 'state:severity'] }

puts "=== 3. Incidents de #{app_id} : scan sur le prefixe de RowKey"
scan "#{ns}:incidents",
     { STARTROW => app_start, STOPROW => app_stop,
       COLUMNS => ['info:start_ts', 'info:duration_minutes', 'state:severity', 'state:trigger_type'] }

puts "=== 4. Dernier statut connu de #{app_id} : version la plus recente"
get "#{ns}:app_status", app_id

puts '=== 5. Historique du statut : une version par jour recent (VERSIONS => 7)'
get "#{ns}:app_status", app_id,
    { COLUMN => ['state:day', 'state:status', 'state:incident_window_count'], VERSIONS => 7 }

puts "=== 6. Requete #{request_id} : RowKey = sel md5 (2 caracteres) + '#' + request_id"
salt = Digest::MD5.hexdigest(request_id)[0, 2]
get "#{ns}:error_requests", salt + '#' + request_id

puts "=== 7. 10 derniers depassements SLA de #{app_id} (timestamp inverse : plus recents en premier)"
scan "#{ns}:sla_breaches_recent",
     { STARTROW => app_start, STOPROW => app_stop, LIMIT => 10,
       COLUMNS => ['b:event_ts', 'b:response_time_ms', 'b:sla_ms', 'b:request_id'] }

puts '=== 8. Volumetrie : HBase ne contient que des vues ciblees, pas les 900 000 evenements'
%w[incidents app_status error_requests sla_breaches_recent].each do |table|
  count "#{ns}:#{table}", INTERVAL => 1_000_000, CACHE => 1000
end
