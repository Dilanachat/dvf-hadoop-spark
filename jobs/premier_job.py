from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("premier_job").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.csv("/dvf/brut/", header=True)
print("Partition : ", df.rdd.getNumPartitions())
print("nombbre de lignes ", df.count())
print(" ventes distinctes : ", df.select("id_mutation").distinct().count())

df.select ("id_mutation", "valeur_fonciere", "type_local", "surface_reelle_bati").show(10)

spark.stop()