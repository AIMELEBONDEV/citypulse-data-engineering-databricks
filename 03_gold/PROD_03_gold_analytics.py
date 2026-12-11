# Databricks notebook source
import json
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC **Étape 1**

# COMMAND ----------


# Je définis les tables sources et les tables cibles de ma couche Gold

SILVER_TABLE = "workspace.default.citypulse_silver_311_requests"

GOLD_REQUESTS_TABLE = "workspace.default.citypulse_gold_311_requests"
GOLD_DAILY_TABLE = "workspace.default.citypulse_gold_311_daily_metrics"
GOLD_CATEGORY_TABLE = "workspace.default.citypulse_gold_311_category_metrics"
GOLD_BACKLOG_TABLE = "workspace.default.citypulse_gold_311_backlog"

# Je charge ma source Silver
silver_df = spark.table(SILVER_TABLE)

# Je vérifie le volume et la structure de ma source
#print(f"Source Silver : {SILVER_TABLE}")
#print(f"Nombre de lignes : {silver_df.count()}")
#print(f"Nombre de colonnes : {len(silver_df.columns)}")


# COMMAND ----------

# MAGIC %md
# MAGIC **Étape 2 : construire la vue métier des demandes**

# COMMAND ----------

# MAGIC %md
# MAGIC Avant le code, nous allons définir deux règles importantes :
# MAGIC
# MAGIC * Une demande est considérée comme clôturée si closed_date est renseignée. On ne se fie pas uniquement à status, qui peut contenir des valeurs hétérogènes. 
# MAGIC
# MAGIC * Pour une demande non clôturée, le délai de résolution n'est pas encore connu. On ne lui attribue donc pas artificiellement une durée de résolution.

# COMMAND ----------

# MAGIC %md
# MAGIC Ce qui nous amène à calculer :
# MAGIC * resolution_hours : délai entre création et clôture, en heures.
# MAGIC * resolution_days : même délai en jours.
# MAGIC
# MAGIC * is_closed : indicateur de clôture.
# MAGIC
# MAGIC * request_age_days : ancienneté d'une demande encore ouverte.
# MAGIC
# MAGIC * open_age_bucket : tranche d'ancienneté des demandes ouvertes.

# COMMAND ----------


# Je construis une vue métier enrichie à partir de ma couche Silver.

from pyspark.sql import functions as F

gold_requests_df = (
    silver_df

    # Je conserve uniquement les demandes disposant de leurs identifiants et dates essentiels.
    .filter(
        F.col("unique_key").isNotNull()
        & F.col("created_date").isNotNull()
    )

    # Je détermine si la demande possède une date de clôture.
    .withColumn(
        "is_closed",
        F.col("closed_date").isNotNull()
    )

    # Je calcule le délai de résolution uniquement pour les demandes clôturées.
    .withColumn(
        "resolution_hours",
        F.when(
            F.col("is_closed")
            & (F.col("closed_date") >= F.col("created_date")),
            (
                F.round(
                    F.col("closed_date").cast("long")
                - F.col("created_date").cast("long")
                )
            ) / 3600.0
        )
    )

    .withColumn(
        "resolution_days",
        F.round(
            F.col("resolution_hours") / 24.0
        )
    )

    # Je calcule l'ancienneté des demandes encore ouvertes.
    .withColumn(
        "request_age_days",
        F.when(
            ~F.col("is_closed"),
            F.datediff(F.current_date(), F.to_date("created_date"))
        )
    )

    # Je classe les demandes ouvertes par ancienneté.
    .withColumn(
        "open_age_bucket",
        F.when(~F.col("is_closed") & (F.col("request_age_days") < 7), "0-6 days")
         .when(~F.col("is_closed") & (F.col("request_age_days") < 30), "7-29 days")
         .when(~F.col("is_closed") & (F.col("request_age_days") < 90), "30-89 days")
         .when(~F.col("is_closed"), "90+ days")
    )

    # Je crée une colonne de date pour faciliter les analyses temporelles.
    .withColumn(
        "created_date_day",
        F.to_date("created_date")
    )

    .withColumn(
        "closed_date_day",
        F.to_date("closed_date")
    )
)

#display(gold_requests_df.limit(10))

# COMMAND ----------


# Je contrôle la cohérence des indicateurs calculés dans ma table métier Gold.

gold_requests_df.select(
    F.count("*").alias("total_requests"),
    F.countDistinct("unique_key").alias("distinct_requests"),
    F.sum(F.col("is_closed").cast("int")).alias("closed_requests"),
    F.sum((~F.col("is_closed")).cast("int")).alias("open_requests"),
    F.count("resolution_hours").alias("requests_with_valid_resolution_time"),
    F.avg("resolution_hours").alias("average_resolution_hours")
)

#.show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC Deux éléments méritent notre attention :
# MAGIC - 46 873 demandes possèdent une date de clôture, mais seulement 46 818 ont un délai de résolution valide. La différence de 55 demandes correspond exactement aux dates de clôture antérieures à la création que nous avions détectées dans Silver.
# MAGIC - Le délai moyen de 55,11 heures est calculé uniquement sur les délais valides. Il ne faut pas le présenter comme le délai moyen de toutes les demandes.

# COMMAND ----------

# MAGIC %md
# MAGIC **Matérialiser la table Gold en Delta Lake**

# COMMAND ----------

# MAGIC %md
# MAGIC Nous allons maintenant enregistrer cette transformation dans une vraie table Delta. Pour cette partie nous allons utiliser un overwrite contrôlé plutôt qu'un MERGE.

# COMMAND ----------

# MAGIC %md
# MAGIC Parce que request_age_days dépend de current_date(). Si une demande reste ouverte, son ancienneté augmente même si aucune donnée Silver ne change. Un MERGE qui ne met à jour que les lignes dont le hash a changé laisserait cette ancienneté devenir obsolète.

# COMMAND ----------

# MAGIC %md
# MAGIC L'overwrite garantit que la table reflète les calculs de la dernière exécution. C'est un recalcul complet, pas encore un traitement incrémental : nous optimiserons ce point lorsque nous construirons la stratégie de production.

# COMMAND ----------


# Je matérialise ma table métier Gold au format Delta Lake

(
    gold_requests_df
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_REQUESTS_TABLE)
)

#print(f"Table Gold créée ou actualisée : {GOLD_REQUESTS_TABLE}")


# COMMAND ----------

gold_requests_table_df = spark.table(GOLD_REQUESTS_TABLE)
#print(f"Nombre de lignes : {gold_requests_df.count()}")
#print(f"Nombre de clés distinctes : {gold_requests_table_df.select("unique_key").distinct().count()}")



# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC --DESCRIBE HISTORY workspace.default.citypulse_gold_311_requests;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Construire citypulse_gold_311_daily_metrics**

# COMMAND ----------

# MAGIC %md
# MAGIC Nous allons maintenant produire notre première table d'agrégation. Une ligne par date et par borough.
# MAGIC Il faut respecter une distinction essentielle :
# MAGIC - requests_created : demandes enregistrées à cette date, selon created_date.
# MAGIC - requests_closed : demandes clôturées à cette date, selon closed_date.
# MAGIC - avg_resolution_hours et median_resolution_hours : calculés sur les demandes clôturées ce jour-là, avec un délai valide.
# MAGIC
# MAGIC Nous allons donc effectuer deux agrégations indépendantes, puis les réunir. C'est plus juste métier que de grouper toutes les demandes uniquement par date de création.

# COMMAND ----------

# MAGIC %md
# MAGIC **Agrégation des demandes créées**

# COMMAND ----------

# Je calcule le volume de demandes créées par jour et par borough
daily_created_df = (
    gold_requests_table_df
    .groupBy(
        F.col("created_date_day").alias("metric_date"),
        F.coalesce(F.col("borough"), F.lit("UNKNOWN")).alias("borough")
    ).agg(
        F.countDistinct("unique_key").alias("requests_created")
    )
)

#display(daily_created_df)

# COMMAND ----------

# MAGIC %md
# MAGIC **Agrégation des demandes clôturées**

# COMMAND ----------


# Je calcule le volume et les délais de résolution des demandes clôturées par jour et par borough.

daily_closed_df = (
    gold_requests_table_df
    .filter(
        F.col("closed_date_day").isNotNull()
        & F.col("is_closed")
    )
    .groupBy(
        F.col("closed_date_day").alias("metric_date"),
        F.coalesce(F.col("borough"), F.lit("UNKNOWN")).alias("borough")
    )
    .agg(
        F.countDistinct("unique_key").alias("requests_closed"),
        F.round(
            F.avg("resolution_hours"), 2
        ).alias("avg_resolution_hours"),
        F.round(
            F.expr("percentile_approx(resolution_hours, 0.5, 10000)"), 2
        ).alias("median_resolution_hours")
    )
)
#display(daily_closed_df)

# COMMAND ----------

# MAGIC %md
# MAGIC La médiane est intéressante : elle est moins sensible aux demandes exceptionnellement longues que la moyenne. **``percentile_approx``** permet de la calculer efficacement sur des volumes distribués, avec une précision réglable.

# COMMAND ----------

# MAGIC %md
# MAGIC **Réunir les deux agrégations**

# COMMAND ----------

# Je réunis les indicateurs de création et de clôture dans une table quotidienne
gold_daily_df = (
    daily_created_df
    .join(
        daily_closed_df, 
        on = ["metric_date", "borough"],
        how = "full_outer"
    )
    .fillna({
        "requests_created": 0,
        "requests_closed": 0
    })
    .withColumn(
        "requests_created",
        F.col("requests_created").cast("long")
    )
    .withColumn(
        "requests_closed",
        F.col("requests_closed").cast("long")
    )
    .withColumn(
        "year",
        F.year("metric_date")
    )
    .withColumn(
        "month",
        F.month("metric_date")
    )
    .withColumn(
        "day",
        F.dayofmonth("metric_date")
    )
    .withColumn(
        "year_month",
        F.date_format("metric_date", "yyyy-MM")
    )
)

#display(gold_daily_df.orderBy(F.col("metric_date").desc()).limit(20))

# COMMAND ----------


# Je vérifie que les volumes agrégés correspondent aux volumes de ma table de référence.

gold_daily_df.agg(
    F.sum("requests_created").alias("total_created"),
    F.sum("requests_closed").alias("total_closed"),
    F.count("*").alias("daily_borough_combinations"),
    F.countDistinct("borough").alias("boroughs")
)
#.show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC On a utilisé un full_outer join parce qu'on veut conserver toutes les dates et tous les boroughs qui apparaissent dans au moins l'une des deux sources de métriques : les créations de demandes et les clôtures de demandes.
# MAGIC
# MAGIC C'est un choix lié à la signification métier des données, pas simplement une préférence technique.

# COMMAND ----------

# Je vérifie que la table Gold conserve une ligne par date et borough

gold_daily_df.groupBy("metric_date", "borough") \
    .count() \
    .filter(F.col("count") > 1) \
#.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Matérialiser la table quotidienne en Delta**

# COMMAND ----------

# MAGIC %md
# MAGIC Enregistrer gold_daily_df dans une table Delta persistante.

# COMMAND ----------

# Je matérialise les métriques quotidiennes dans une table Delta Gold
gold_daily_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_DAILY_TABLE)

# COMMAND ----------

# Je vérifie le contenu de la table quotidienne Gold.

gold_daily_table_df = spark.table(GOLD_DAILY_TABLE)

#print("Nombre de lignes :", gold_daily_table_df.count())

gold_daily_table_df.orderBy(
    F.col("metric_date").desc(),
    F.col("borough")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DESCRIBE HISTORY workspace.default.citypulse_gold_311_daily_metrics;

# COMMAND ----------

# MAGIC %md
# MAGIC **Prochaine étape : les métriques par catégorie**
# MAGIC
# MAGIC Nous allons maintenant construire : ``workspace.default.citypulse_gold_311_category_metrics``

# COMMAND ----------

# J'examine les catégories de demandes présentes dans la table Gold
gold_requests_table_df.groupBy(
    F.coalesce(F.col("complaint_type"), F.lit("UNKNOWN")).alias("complaint_type")
).agg(
    F.countDistinct("unique_key").alias("total_requests")
).orderBy(
    F.col("total_requests").desc()
)
#.show(30, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Une observation mérite notre attention : les catégories ne suivent pas toutes la même convention de casse (Illegal Parking, HEAT/HOT WATER, PLUMBING, etc.). Pour l'instant, nous allons conserver les libellés de la source. Nous ne devons pas fusionner des catégories simplement parce que leurs noms se ressemblent.

# COMMAND ----------

# MAGIC %md
# MAGIC Construire les métriques par catégorie et borough
# MAGIC
# MAGIC Nous allons calculer :
# MAGIC - le nombre total de demandes ;
# MAGIC - le nombre de demandes ouvertes ;
# MAGIC - le nombre de demandes clôturées ;
# MAGIC - la moyenne et la médiane des délais de résolution valides ;
# MAGIC - la part de chaque catégorie dans son borough ;
# MAGIC - le classement de chaque catégorie dans son borough.

# COMMAND ----------

# Je construis les indicateurs par mois, borough et catégorie
gold_category_base_df = (
    gold_requests_table_df
    .withColumn(
        "year_month",
        F.date_format("created_date_day", "yyyy-MM")
    )
    .withColumn(
        "complaint_type",
        F.coalesce(F.col("complaint_type"), F.lit("UNKNOWN"))
    )
    .withColumn(
        "borough",
        F.coalesce(F.col("borough"), F.lit("UNKNOWN"))
    )
    .groupBy("year_month", "borough", "complaint_type")
    .agg(
        F.countDistinct("unique_key").alias("total_requests"),

        F.countDistinct(
            F.when(~F.col("is_closed"), F.col("unique_key"))
        ).alias("open_requests"),

        F.countDistinct(
            F.when(F.col("is_closed"), F.col("unique_key"))
        ).alias("closed_requests"),

        F.round(
            F.avg("resolution_hours"), 2
        ).alias("avg_resolution_hours"),

        F.round(
            F.expr("percentile_approx(resolution_hours, 0.5, 10000)"), 2
        ).alias("median_resolution_hours")
    )
)

# COMMAND ----------

# Je définis les fenêtres de calcul des parts et des classements
borough_month_window = (
    Window.partitionBy("year_month", "borough")
)

ranking_window = (
    Window
    .partitionBy("year_month", "borough")
    .orderBy(
        F.col("total_requests").desc(),
        F.col("complaint_type").asc()
    )
)

gold_category_df = (
    gold_category_base_df
    .withColumn(
        "borough_month_total_requests",
        F.sum("total_requests").over(borough_month_window)
    )
    .withColumn(
        "category_share_pct",
        F.round(
            F.col("total_requests")
            / F.col("borough_month_total_requests") * 100,
            2
        )
    )
    .withColumn(
        "category_rank",
        F.row_number().over(ranking_window)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC La fenêtre partitionBy("borough") permet de calculer le total de demandes de chaque borough sans regrouper les lignes entre elles. Chaque catégorie conserve sa propre ligne.

# COMMAND ----------

# Je vérifie les volumes et les classements par catégorie.

gold_category_df.orderBy(
    "borough", "year_month",
    F.col("category_rank").asc()
)
##.show( truncate=False)

# COMMAND ----------

# Je contrôle que les volumes agrégés correspondent au nombre de demandes Gold.

gold_category_df.agg(
    F.sum("total_requests").alias("total_requests"),
    F.sum("open_requests").alias("total_open_requests"),
    F.sum("closed_requests").alias("total_closed_requests"),
    F.count("*").alias("category_borough_combinations")
)
#.show(truncate=False)

# COMMAND ----------

# Je vérifie que les parts des catégories couvrent le volume de chaque borough.

gold_category_df.groupBy("year_month", "borough").agg(
    F.round(F.sum("category_share_pct"), 2).alias("total_share_pct"),
    F.sum("total_requests").alias("total_requests")
).orderBy("year_month", "borough")

##.show(100, truncate=False)

# COMMAND ----------

# Je vérifie la période réellement couverte par les demandes
gold_requests_table_df.agg(
    F.min("created_date_day").alias("first_request_date"),
    F.max("created_date_day").alias("last_request_date"),
    F.countDistinct("unique_key").alias("total_requests")
)
#.show(truncate=False)

# COMMAND ----------

#GOLD_CATEGORY_TABLE = "workspace.default.citypulse_gold_311_category_metrics"

(
    gold_category_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_CATEGORY_TABLE)
)

# COMMAND ----------

#spark.table(GOLD_CATEGORY_TABLE).count()

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DESCRIBE  workspace.default.citypulse_gold_311_category_metrics;

# COMMAND ----------

# MAGIC %md
# MAGIC **Construire la vue des demandes ouvertes**

# COMMAND ----------

# Je récupère les demandes qui sont encore ouvertes
gold_backlog_df = (
    gold_requests_table_df
    .filter(~F.col("is_closed"))
    .withColumn(
        "complaint_type",
        F.coalesce(F.col("complaint_type"), F.lit("UNKNOWN"))
    ).withColumn(
        "borough",
        F.coalesce(F.col("borough"), F.lit("UNKNOWN"))
    )
    .withColumn(
        "backlog_age_bucket",
        F.when(F.col("request_age_days") < 7, "0-6 days")
        .when(F.col("request_age_days") < 30, "7-29 days")
        .when(F.col("request_age_days") < 90, "30-89 days")
        .otherwise("90+ days")
    ).withColumn("snapshot_date",
                 F.current_date())
)
#gold_backlog_df.show(30, truncate=False)

# COMMAND ----------

gold_backlog_df.groupBy(
    "borough",
    "complaint_type",
    "backlog_age_bucket"
).agg(
    F.countDistinct("unique_key").alias("open_requests")
).orderBy(F.col("open_requests").desc()
          )

#.show(30, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC On va matérialiser le backlog sous forme d'une table Gold agrégée, avec une date de photographie pour savoir à quel moment les chiffres ont été calculés.

# COMMAND ----------

# Je construis la photographie du backlog actuel
gold_backlog_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_BACKLOG_TABLE)
