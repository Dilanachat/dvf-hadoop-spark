from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("analyses").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# on lit les données propres : typées, rapides
ventes = spark.read.parquet("/dvf/propre/ventes")

# 1. prix au m² médian par département et par type de logement
par_dep = ventes.groupBy("departement", "type_logement").agg(
    F.count("*").alias("nb_ventes"),
    F.percentile_approx("prix_m2", 0.5).alias("prix_m2_median"),
    F.round(F.avg("prix_m2"), 0).alias("prix_m2_moyen"),
)

print("=== Les 10 départements les plus chers (appartements) ===")
par_dep.filter(F.col("type_logement") == "Appartement") \
    .orderBy(F.desc("prix_m2_median")) \
    .show(10)

print("=== Les 10 départements les moins chers (maisons) ===")
par_dep.filter(F.col("type_logement") == "Maison") \
    .orderBy("prix_m2_median") \
    .show(10)




# 2. évolution par année : volume et prix médian
print("=== Évolution en France ===")
ventes.groupBy("annee", "type_logement").agg(
    F.count("*").alias("nb_ventes"),
    F.percentile_approx("prix_m2", 0.5).alias("prix_m2_median"),
).orderBy("type_logement", "annee").show()

print("=== Évolution à Paris ===")
ventes.filter(F.col("departement") == "75") \
    .groupBy("annee").agg(
        F.count("*").alias("nb_ventes"),
        F.percentile_approx("prix_m2", 0.5).alias("prix_m2_median"),
    ).orderBy("annee").show()
    
    
    
# 3. prix au m² médian par ville (appartements), en 2025
villes = ventes.filter(
    (F.col("annee") == 2025) & (F.col("type_logement") == "Appartement")
).groupBy("departement", "commune").agg(
    F.count("*").alias("nb_ventes"),
    F.percentile_approx("prix_m2", 0.5).alias("prix_m2_median"),
).filter(F.col("nb_ventes") >= 200)

print("=== Villes les plus chères en 2025 (appartements, au moins 200 ventes) ===")
villes.orderBy(F.desc("prix_m2_median")).show(15, truncate=False)

print("=== Villes les moins chères en 2025 (appartements, au moins 200 ventes) ===")
villes.orderBy("prix_m2_median").show(15, truncate=False)

spark.stop()




git add Readme.md
git commit -m "README : pipeline, choix de nettoyage, résultats et lancement"

git push -u origin analyses
gh pr create --base main --title "Analyses du prix au m²" --body "Prix médian par département, évolution 2021-2025 (France et Paris), classement des villes en 2025. À relire après la PR #2."