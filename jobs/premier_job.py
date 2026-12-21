from pyspark.sql import SparkSession

from pyspark.sql import functions as F

spark = SparkSession.builder.appName("premier_job").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.csv("/dvf/brut/", header=True)
print("Partition : ", df.rdd.getNumPartitions())
print("nombbre de lignes ", df.count())
print(" ventes distinctes : ", df.select("id_mutation").distinct().count())

df.select ("id_mutation", "valeur_fonciere", "type_local", "surface_reelle_bati").show(10)

df.printSchema()
df.groupBy("nature_mutation").count().orderBy("count", ascending=False).show(truncate=False)

# comparaison du maximum en texte, puis en nombre
df.select(
    F.max("valeur_fonciere").alias("max_texte"),
    F.max(F.col("valeur_fonciere").cast("double")).alias("max_nombre")
).show()


df.withColumn("prix", F.col("valeur_fonciere").cast("double")) \
  .orderBy(F.desc("prix")) \
  .select("id_mutation", "date_mutation", "nom_commune", "prix", "type_local", "nature_mutation") \
  .show(10, truncate=False)
  
df.groupBy("nature_mutation").count().orderBy("count", ascending=False).show(truncate=False)

# une vente qui a plusieurs lignes
multi = df.groupBy("id_mutation").count().filter("count > 3").first()["id_mutation"]
df.filter(F.col("id_mutation") == multi) \
  .select("id_mutation", "date_mutation", "valeur_fonciere", "type_local", "surface_reelle_bati", "nombre_pieces_principales") \
  .show(truncate=False)
   
spark.stop()