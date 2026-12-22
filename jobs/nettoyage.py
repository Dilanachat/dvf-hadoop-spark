from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("nettoyage").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("/dvf/brut/", header=True)

#  garder seulement les ventes classiques
df = df.filter(F.col("nature_mutation") == "Vente")

# une ligne est un logement si c'est une maison ou un appartement
est_logement = F.col("type_local").isin("Maison", "Appartement")

#  une ligne par vente
ventes = df.groupBy("id_mutation").agg(
    F.first("date_mutation").alias("date"),
    F.first(F.col("valeur_fonciere").cast("double")).alias("prix"),
    F.first("code_departement").alias("departement"),
    F.first("nom_commune").alias("commune"),
    F.first(F.when(est_logement, F.col("type_local")), ignorenulls=True).alias("type_logement"),
    F.sum(F.when(est_logement, F.col("surface_reelle_bati").cast("double"))).alias("surface"),
    F.sum(F.when(est_logement, 1).otherwise(0)).alias("nb_logements"),
)

#  garder les ventes d'un seul logement, avec un prix et une surface
ventes = ventes.filter(
    (F.col("nb_logements") == 1)
    & F.col("prix").isNotNull()
    & (F.col("surface") > 0)
)

#  prix au m², vraie date et année
ventes = ventes \
    .withColumn("prix_m2", F.round(F.col("prix") / F.col("surface"), 0)) \
    .withColumn("date", F.to_date("date")) \
    .withColumn("annee", F.year("date"))

#  bornes fixes contre les valeurs aberrantes
ventes = ventes.filter(
    F.col("prix_m2").between(100, 25000)
    & F.col("surface").between(9, 1000)
)

#  écriture en Parquet dans HDFS, un dossier par année
ventes.drop("nb_logements") \
    .write.mode("overwrite") \
    .partitionBy("annee") \
    .parquet("/dvf/propre/ventes")

#  vérification : on relit le Parquet (beaucoup plus rapide que le CSV)
propre = spark.read.parquet("/dvf/propre/ventes")
propre.printSchema()
print("Nombre de ventes propres :", propre.count())
propre.groupBy("annee").count().orderBy("annee").show()
propre.select("prix_m2").summary("min", "1%", "50%", "99%", "max").show()

spark.stop()