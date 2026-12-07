"""Acces au systeme de fichiers Hadoop via la JVM de Spark.

Fonctionne a l'identique sur HDFS (Docker, cluster) et en local (file://) pour les tests.
"""


class HadoopFS:
    def __init__(self, spark):
        self._jvm = spark.sparkContext._jvm
        self._conf = spark.sparkContext._jsc.hadoopConfiguration()

    def _path(self, path):
        return self._jvm.org.apache.hadoop.fs.Path(path)

    def _fs(self, path):
        return self._path(path).getFileSystem(self._conf)

    def exists(self, path):
        return self._fs(path).exists(self._path(path))

    def list_dirs(self, path):
        if not self.exists(path):
            return []
        statuses = self._fs(path).listStatus(self._path(path))
        return sorted(s.getPath().getName() for s in statuses if s.isDirectory())

    def data_files(self, path):
        """Fichiers de donnees (hors _SUCCESS, fichiers caches .crc...)."""
        if not self.exists(path):
            return []
        fs = self._fs(path)
        it = fs.listFiles(self._path(path), True)
        files = []
        while it.hasNext():
            st = it.next()
            name = st.getPath().getName()
            if not name.startswith("_") and not name.startswith("."):
                files.append((st.getPath().toString(), st.getLen()))
        return files

    def first_line(self, path):
        fs = self._fs(path)
        stream = fs.open(self._path(path))
        reader = self._jvm.java.io.BufferedReader(
            self._jvm.java.io.InputStreamReader(stream, "UTF-8"))
        try:
            return reader.readLine()
        finally:
            reader.close()

    def write_text(self, path, content):
        fs = self._fs(path)
        out = fs.create(self._path(path), True)
        try:
            out.write(bytearray(content.encode("utf-8")))
        finally:
            out.close()

    def delete(self, path):
        if self.exists(path):
            self._fs(path).delete(self._path(path), True)
