conf.verbose = false # execution en script : pas d'echo des lignes lues (IRB)
conf.echo = false

# Chargeur generique TSV -> HBase, execute dans le shell HBase (JRuby).
#
# Usage : VIGIE_NS=vigie VIGIE_LOADS="incident=/tmp/incident.tsv app_health=/tmp/app_health.tsv" \
#           hbase shell -n hbase/load_tsv.rb
#
# Format attendu (produit par spark/vigie/serving.py) :
#   - premiere ligne : rowkey<TAB>famille:qualifier<TAB>...
#   - lignes suivantes : valeurs separees par des tabulations
# Les valeurs vides ne sont pas ecrites (HBase est creux : une cellule absente = pas de valeur).
#
# Les Put sont envoyes par lots avec un BufferedMutator (API Java) : 70 000 lignes
# se chargent en quelques secondes, la ou des "put" un par un prendraient plusieurs minutes.

java_import org.apache.hadoop.hbase.HBaseConfiguration
java_import org.apache.hadoop.hbase.TableName
java_import org.apache.hadoop.hbase.client.BufferedMutatorParams
java_import org.apache.hadoop.hbase.client.ConnectionFactory
java_import org.apache.hadoop.hbase.client.Put

ns = ENV.fetch('VIGIE_NS', 'vigie')
loads = ENV.fetch('VIGIE_LOADS', '').split
raise 'VIGIE_LOADS vide : rien a charger' if loads.empty?

# Spark n'entoure une valeur de guillemets que si elle contient le separateur ou un guillemet
def vigie_unquote(value)
  return value unless value.length >= 2 && value.start_with?('"') && value.end_with?('"')
  value[1..-2].gsub('\\"', '"').gsub('""', '"')
end

conn = ConnectionFactory.createConnection(HBaseConfiguration.create)
begin
  loads.each do |spec|
    table, path = spec.split('=', 2)
    raise "specification invalide : #{spec} (attendu table=fichier)" if path.nil?
    name = "#{ns}:#{table}"
    params = BufferedMutatorParams.new(TableName.valueOf(name)).writeBufferSize(4 * 1024 * 1024)
    mutator = conn.getBufferedMutator(params)
    rows = 0
    cells = 0
    started = Time.now
    begin
      File.open(path, 'r:UTF-8') do |fh|
        header = fh.readline.chomp.split("\t", -1)
        raise "#{path} : la premiere colonne doit etre rowkey" unless header.first == 'rowkey'
        columns = header.drop(1).map do |c|
          family, qualifier = c.split(':', 2)
          raise "#{path} : colonne #{c} sans famille" if qualifier.nil?
          [family.to_java_bytes, qualifier.to_java_bytes]
        end
        fh.each_line do |line|
          values = line.chomp.split("\t", -1).map { |v| vigie_unquote(v) }
          next if values.empty? || values.first.empty?
          if values.length != header.length
            raise "#{path}:#{fh.lineno} : #{values.length} colonnes au lieu de #{header.length}"
          end
          put = Put.new(values.first.to_java_bytes)
          columns.each_with_index do |(family, qualifier), i|
            value = values[i + 1]
            next if value.empty?
            put.addColumn(family, qualifier, value.to_java_bytes)
            cells += 1
          end
          mutator.mutate(put)
          rows += 1
        end
      end
      mutator.flush
    ensure
      mutator.close
    end
    printf("  %-24s %8d lignes %9d cellules  %5.1f s\n", name, rows, cells, Time.now - started)
  end
ensure
  conn.close
end

exit
