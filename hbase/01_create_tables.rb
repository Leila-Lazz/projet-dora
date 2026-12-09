conf.verbose = false # execution en script : pas d'echo des lignes lues (IRB)
conf.echo = false

# Namespace et tables HBase de VIGIE (voir docs/04_hbase.md).
#
# Usage : VIGIE_NS=vigie hbase shell -n hbase/01_create_tables.rb
#
# Les tables sont recreees a chaque chargement : leur contenu est entierement
# recalcule par Spark (processed/serving/hbase), HBase n'est pas une source de verite.
# Chaque table repond a une question precise (cas d'acces A1 a A5) :
#   incident     A1  get par identifiant d'incident, historique du statut
#   app_health   A2  dernier etat d'une application, A3 heures d'une periode
#   sla_feed     A4  dernieres degradations, toutes applications
#   request_idx  A5  get par request_id (requetes 5xx uniquement)

ns = ENV.fetch('VIGIE_NS', 'vigie')

def vigie_recreate(table, *spec)
  if exists(table)
    disable table
    drop table
  end
  create table, *spec
  puts "  table #{table} creee"
end

begin
  create_namespace ns
  puts "  namespace #{ns} cree"
rescue Exception => e
  raise unless e.to_s.include?('NamespaceExist')
  puts "  namespace #{ns} deja present"
end

# A1 : fiche d'incident. Famille i versionnee pour garder l'historique du statut
# (A_QUALIFIER -> QUALIFIE -> CLOS), famille l pour les liens vers HDFS (rarement lue).
vigie_recreate "#{ns}:incident",
  { NAME => 'i', VERSIONS => 5 },
  { NAME => 'l', VERSIONS => 1 }

# A2 / A3 : RowKey <app_id>#<9999999999 - epoch(heure)>.
# 4 regions de 3 applications (les app_id sont tries par ordre alphabetique).
vigie_recreate "#{ns}:app_health",
  { NAME => 'h', VERSIONS => 1 },
  { SPLITS => ['d', 'm', 'p'] }

# A4 : RowKey <9999999999 - epoch(heure)>#<app_id>, uniquement les heures DEGRADED / CRITICAL.
# Le TTL (90 jours) purge automatiquement les degradations anciennes.
vigie_recreate "#{ns}:sla_feed",
  { NAME => 's', VERSIONS => 1, TTL => 90 * 24 * 3600 }

# A5 : RowKey <sel 00..15>|<request_id>, sel = crc32(request_id) mod 16.
# Une region par valeur de sel (pas de hotspot), filtre de Bloom par ligne pour les get.
vigie_recreate "#{ns}:request_idx",
  { NAME => 'r', VERSIONS => 1, BLOOMFILTER => 'ROW' },
  { SPLITS => (1..15).map { |i| format('%02d', i) } }

list_namespace_tables ns

exit
