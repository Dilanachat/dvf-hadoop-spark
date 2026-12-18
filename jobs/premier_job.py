from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("premier_job").getOrCreate()

df = spark.read.csv("/dvf/brut/dvf_2024.csv.gz", header=True)
print("Partition : ", df.rdd.getNumPartitions())
print("nombbre de lignes ", df.count())
print(" ventes distinctes : ", df.select("id_mutation").distinct().count())

df.select ("id_mutation", "valeur_fonciere", "type_local", "surface_reelle_bati").show(10)

spark.stop()