conf.verbose = false # execution en script : pas d'echo des lignes lues (IRB)
conf.echo = false

# Acces rapides de la demonstration (cas A1 a A5 de docs/04_hbase.md).
#
# Usage : VIGIE_NS=vigie hbase shell hbase/02_demo_queries.rb
#   Le script definit des fonctions d'aide, execute les 5 acces puis laisse la main
#   dans le shell : les fonctions restent utilisables pour la suite de la demonstration.
#   Pour une execution sans interaction : ... hbase shell -n hbase/02_demo_queries.rb < /dev/null
#
# Variables optionnelles : VIGIE_INCIDENT, VIGIE_APP, VIGIE_REQUEST (valeurs par defaut
# = exemples du jeu Docker ; si l'identifiant n'existe pas, le premier de la table est utilise).

require 'time'
require 'zlib'

VIGIE_NAMESPACE = ENV.fetch('VIGIE_NS', 'vigie')
VIGIE_REV_MAX = 9_999_999_999
VIGIE_SALT_BUCKETS = 16

# Meme formule que spark/vigie/serving.py : on recalcule la cle a la lecture.
# hour_ts au format 'AAAA-MM-JJ HH:MM:SS', en UTC comme dans Spark (spark.sql.session.timeZone)
def vigie_rev_hour(hour_ts)
  format('%010d', VIGIE_REV_MAX - Time.parse(hour_ts + ' UTC').to_i)
end

# Heure decodee depuis la partie inversee d'une RowKey de app_health / sla_feed
def vigie_hour_of(rev)
  Time.at(VIGIE_REV_MAX - rev.to_i).utc.strftime('%Y-%m-%d %H:%M:%S')
end

# RowKey de vigie:request_idx : sel = crc32(request_id) mod 16 (identique a F.crc32 de Spark)
def vigie_request_key(request_id)
  format('%02d|%s', Zlib.crc32(request_id) % VIGIE_SALT_BUCKETS, request_id)
end

# A3 : heures d'une application entre deux instants (bornes incluses).
# La cle inversee fait que l'heure la plus recente est la premiere : STARTROW = fin de periode.
def vigie_app_period(app_id, from_ts, to_ts)
  scan "#{VIGIE_NAMESPACE}:app_health", {
    STARTROW => "#{app_id}##{vigie_rev_hour(to_ts)}",
    STOPROW => "#{app_id}##{format('%010d', vigie_rev_hour(from_ts).to_i + 1)}",
    COLUMNS => ['h:hour_ts', 'h:health_status', 'h:requests', 'h:error_rate', 'h:p95_rt_ms']
  }
end

# Premiere RowKey d'une table (sert de valeur de repli si l'exemple n'existe pas)
def vigie_first_key(table)
  t = get_table("#{VIGIE_NAMESPACE}:#{table}")
  scanner = t.table.getScanner(org.apache.hadoop.hbase.client.Scan.new.setLimit(1))
  row = scanner.next
  scanner.close
  row && String.from_java_bytes(row.getRow)
end

def vigie_title(text)
  puts "\n=== #{text}"
end

incident = ENV.fetch('VIGIE_INCIDENT', 'INC-20251201-0856-payment-api')
app = ENV.fetch('VIGIE_APP', 'payment-api')
request = ENV.fetch('VIGIE_REQUEST', 'req-20260228-00002061')

inc_table = "#{VIGIE_NAMESPACE}:incident"
if get_table(inc_table).table.get(org.apache.hadoop.hbase.client.Get.new(incident.to_java_bytes)).isEmpty
  incident = vigie_first_key('incident')
end
if incident.nil?
  puts "La table #{inc_table} est vide : lancer d'abord ./scripts/04_hbase.sh"
  exit 1
end

vigie_title "A1 - fiche de l'incident #{incident} (get par identifiant)"
get inc_table, incident

vigie_title 'A1 - historique du statut (famille i, 5 versions)'
put inc_table, incident, 'i:status', 'QUALIFIE'
put inc_table, incident, 'i:status', 'CLOS'
get inc_table, incident, { COLUMN => 'i:status', VERSIONS => 5 }
put inc_table, incident, 'i:status', 'A_QUALIFIER' # retour a l'etat produit par Spark

vigie_title "A2 - dernier etat connu de #{app} (scan prefixe, 1 ligne lue)"
scan "#{VIGIE_NAMESPACE}:app_health", { ROWPREFIXFILTER => "#{app}#", LIMIT => 1 }

# A3 : les 6 dernieres heures de l'application. La derniere heure se lit dans la RowKey
# de la premiere ligne du prefixe (horodatage inverse), sans lire de colonne.
prefix_scan = org.apache.hadoop.hbase.client.Scan.new.setRowPrefixFilter("#{app}#".to_java_bytes)
last_key = get_table("#{VIGIE_NAMESPACE}:app_health").table.getScanner(prefix_scan.setLimit(1)).next
if last_key
  to_ts = vigie_hour_of(String.from_java_bytes(last_key.getRow).split('#', 2).last)
  from_ts = (Time.parse(to_ts + ' UTC') - 5 * 3600).utc.strftime('%Y-%m-%d %H:%M:%S')
  vigie_title "A3 - #{app} entre #{from_ts} et #{to_ts} (scan de plage entre deux cles)"
  vigie_app_period(app, from_ts, to_ts)
end

vigie_title 'A4 - 5 dernieres degradations SLA, toutes applications'
scan "#{VIGIE_NAMESPACE}:sla_feed", {
  LIMIT => 5, COLUMNS => ['s:app_id', 's:hour_ts', 's:health_status', 's:error_rate', 's:breach_rate']
}

req_table = "#{VIGIE_NAMESPACE}:request_idx"
key = vigie_request_key(request)
if get_table(req_table).table.get(org.apache.hadoop.hbase.client.Get.new(key.to_java_bytes)).isEmpty
  key = vigie_first_key('request_idx')
  request = key.split('|', 2).last
end
vigie_title "A5 - requete #{request} (get sur la cle salee #{key})"
get req_table, vigie_request_key(request)
