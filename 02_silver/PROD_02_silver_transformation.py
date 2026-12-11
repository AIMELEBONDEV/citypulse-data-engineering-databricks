# Databricks notebook source
import json
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
BRONZE_TABLE = "workspace.default.citypulse_bronze_311_raw"
SILVER_TABLE = "workspace.default.citypulse_silver_311_requests"

# COMMAND ----------

# MAGIC %md
# MAGIC **Découverte du schéma source**

# COMMAND ----------

# DBTITLE 1,Découverte du schéma source
# Je récupère un échantillon représentatif des payloads Bronze
sample_payload = (
    spark.table(BRONZE_TABLE).select("raw_payload").filter(F.col("raw_payload").isNotNull()).limit(100).collect()
)
# J'identifie les champs présents dans les données sources
source_fields = set()
for row in sample_payload:
    record = json.loads(row["raw_payload"])
    source_fields.update(record.keys())

for field in sorted(source_fields):
    print(field)


# COMMAND ----------

# MAGIC %md
# MAGIC Nous avons maintenant identifié 38 champs métier dans les payloads Bronze. C'est une bonne base pour construire notre schéma Silver explicite.

# COMMAND ----------

# MAGIC %md
# MAGIC Je remarque notamment trois éléments à traiter correctement :
# MAGIC - Les dates : created_date, closed_date, resolution_action_updated_date.
# MAGIC - Les coordonnées : latitude, longitude, x_coordinate_state_plane, y_coordinate_state_plane.
# MAGIC - Le champ location : c'est un objet géographique imbriqué, et non une simple colonne texte.

# COMMAND ----------

# MAGIC %md
# MAGIC Je veux vérifier la structure réelle de cet objet. C'est important pour ne pas perdre d'information pendant le parsing JSON.

# COMMAND ----------

# Je récupère un payload Bronze pour examiner sa structure complète 
sample = (
    spark.table(BRONZE_TABLE).select("raw_payload").where(F.col("raw_payload").isNotNull()).limit(1).first()
)

# J'affiche le contenu JSON avec une indentation lisible
payload = json.loads(sample["raw_payload"])
print(json.dumps(payload, indent=2, ensure_ascii=False))

# COMMAND ----------

# MAGIC %md
# MAGIC **Étape 2 : définir le schéma explicite**

# COMMAND ----------

# MAGIC %md
# MAGIC La sortie nous apporte plusieurs informations importantes :
# MAGIC
# MAGIC - unique_key doit rester une chaîne de caractères : c'est un identifiant, pas une mesure.
# MAGIC - Les dates sont au format yyyy-MM-dd'T'HH:mm:ss.SSS.
# MAGIC - Les coordonnées géographiques sont des nombres décimaux.
# MAGIC location contient un objet GeoJSON de type Point, avec les coordonnées dans l'ordre longitude, latitude.
# MAGIC - Certains champs absents de cet exemple peuvent être présents dans d'autres enregistrements. Nous conservons donc les 38 champs identifiés.

# COMMAND ----------

# MAGIC %md
# MAGIC # Section 1 : Cleaning & Typing

# COMMAND ----------

# Je définis explicitement le schéma des données 311 reçues depuis l'API
# Je conserve les identifiants sous forme de chaînes pour éviter toute perte de précision
location_schema = StructType([
    StructField("type", StringType(), True),
    StructField("coordinates", ArrayType(DoubleType(), True))
])

silver_schema = StructType([
    StructField("address_type", StringType(), True),
    StructField("agency", StringType(), True),
    StructField("agency_name", StringType(), True),
    StructField("bbl", StringType(), True),
    StructField("borough", StringType(), True),
    StructField('city', StringType(), True),
    StructField('closed_date', TimestampType(), True),
    StructField('community_board', StringType(), True),
    StructField("complaint_type", StringType(), True),
    StructField("council_district", StringType(), True),
    StructField("created_date", TimestampType(), True),
    StructField("cross_street_1", StringType(), True),
    StructField("cross_street_2", StringType(), True),
    StructField("descriptor", StringType(), True),
    StructField("descriptor_2", StringType(), True),
    StructField("facility_type", StringType(), True),
    StructField("incident_address", StringType(), True),
    StructField("incident_zip", StringType(), True),
    StructField("intersection_street_1", StringType(), True),
    StructField("intersection_street_2", StringType(), True),
    StructField("landmark", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("location", location_schema, True),
    StructField("location_type", StringType(), True),
    StructField("longitude", StringType(), True),
    StructField("open_data_channel_type", StringType(), True),
    StructField("park_borough", StringType(), True),
    StructField("park_facility_name", StringType(), True),
    StructField('police_precinct', StringType(), True),
    StructField("resolution_action_updated_date", TimestampType(), True),
    StructField("resolution_description", StringType(), True),
    StructField("status", StringType(), True),
    StructField("street_name", StringType(), True),
    StructField("unique_key", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("x_coordinate_state_plane", LongType(), True),
    StructField("y_coordinate_state_plane", LongType(), True)
])

# COMMAND ----------

# Je transforme le JSON brut en colonnes typées à partir du schéma défini
bronze_df = spark.table(BRONZE_TABLE)
silver_parsed_df = (
    bronze_df.withColumn("parsed", F.from_json(
        F.col("raw_payload"),
        silver_schema,
        {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSS"}
    )
 ).select(
     "parsed.*",
     "batch_id",
     'ingestion_date',
     "source_name"
 )
)

# Je convertis les coordonnées géographiques en valeurs numériques
silver_parsed_df = (
    silver_parsed_df
    .withColumn("latitude", F.col("latitude").cast("double"))
    .withColumn("longitude", F.col("longitude").cast("double"))
)

# COMMAND ----------

# Affichons les résultats 
silver_parsed_df.printSchema()
display(silver_parsed_df.select(
    "unique_key",
        "created_date",
        "closed_date",
        "complaint_type",
        "status",
        "latitude",
        "longitude",
        "location"
).limit(10)
        )

# COMMAND ----------

# MAGIC %md
# MAGIC # 02 — Data Cleaning & Standardization

# COMMAND ----------

# MAGIC %md
# MAGIC **Normalisation et préparation qualité**

# COMMAND ----------

# MAGIC %md
# MAGIC L'objectif :
# MAGIC - Normaliser les chaînes de caractères.
# MAGIC - Harmoniser les statuts et les catégories géographiques.
# MAGIC - Créer des indicateurs de qualité.
# MAGIC - Ne pas supprimer prématurément les données imparfaites.

# COMMAND ----------

# Je normalise les champs textuels pour obtenir des valeurs cohérentes
text_columns = [
    "agency",
    "agency_name",
    "borough",
    "city",
    "complaint_type",
    "descriptor",
    "descriptor_2",
    "location_type",
    "status",
    "open_data_channel_type",
    "park_borough",
    "park_facility_name",
    "resolution_description"
]
for column in text_columns:
    silver_parsed_df = silver_parsed_df.withColumn(column, F.when(
        F.trim(F.col(column)) == "",
        None
    ).otherwise(F.trim(F.col(column))
                )
    )
    
# Je normalise les statuts et les champs géographiques en majuscules

for column in ["borough", "city", "park_borough", "status"]:
    silver_parsed_df = silver_parsed_df.withColumn(
        column, 
        F.upper(F.col(column))
        )
                                                    


# COMMAND ----------

# MAGIC %md
# MAGIC **Ajouter les indicateurs de qualité**
# MAGIC
# MAGIC Les premières règles métier :
# MAGIC
# MAGIC * Si _unique_key_ absent : 	**Enregistrement invalide**
# MAGIC * Si _created_date_ absent :	**Enregistrement invalide**
# MAGIC * Si _closed_date_ antérieure à _created_date_ : 	**Anomalie**
# MAGIC * Si _Latitude_ hors [-90, 90] : 	**Coordonnée invalide**
# MAGIC * Si _Longitude_ hors [-180, 180] : 	**Coordonnée invalide**
# MAGIC * Si _Statut_ absent :	**Anomalie**
# MAGIC * Si Demande ouverte avec date de clôture :	**Anomalie à examiner**

# COMMAND ----------

# Je contrôle la cohérence des identifiants et des dates.
silver_parsed_df = (
    silver_parsed_df
    .withColumn(
        "is_valid_record",
        F.col("unique_key").isNotNull()
        & F.col("created_date").isNotNull()
    )
    .withColumn(
        "has_invalid_closure_date",
        F.col("closed_date").isNotNull()
        & (F.col("closed_date") < F.col("created_date"))
    )
    .withColumn(
        "has_invalid_latitude",
        F.col("latitude").isNotNull()
        & ~F.col("latitude").between(-90, 90)
    )
    .withColumn(
        "has_invalid_longitude",
        F.col("longitude").isNotNull()
        & ~F.col("longitude").between(-180, 180)
    )
    .withColumn(
        "has_missing_status",
        F.col("status").isNull()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Nous calculons des indicateurs plutôt qu'une suppression immédiate car une demande sans coordonnées géographiques peut rester parfaitement exploitable pour analyser les délais de résolution. On ne veut pas perdre des données métier utiles pour une anomalie secondaire.

# COMMAND ----------

# MAGIC %md
# MAGIC **Examiner la qualité**

# COMMAND ----------

# Je mesure les principaux indicateurs de qualité de mon jeu de données
quality_summary = silver_parsed_df.agg(
F.count("*").alias("total_records"),
    F.sum(F.col("is_valid_record").cast("int")).alias("valid_records"),
    F.sum(F.col("has_invalid_closure_date").cast("int")).alias("invalid_closure_dates"),
    F.sum(F.col("has_invalid_latitude").cast("int")).alias("invalid_latitudes"),
    F.sum(F.col("has_invalid_longitude").cast("int")).alias("invalid_longitudes"),
    F.sum(F.col("has_missing_status").cast("int")).alias("missing_status")
    
)

display(quality_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC **Comprendre les anomalies et les doublons**

# COMMAND ----------

# MAGIC %md
# MAGIC Avant d'appliquer le SCD Type 1, nous devons répondre à deux questions :
# MAGIC 1. Pourquoi certaines demandes ont-elles une date de clôture antérieure à leur création ?
# MAGIC 2. Combien de demandes apparaissent plusieurs fois dans Bronze ?

# COMMAND ----------

# J'examine les demandes dont la date de clôture est incohérente
invalid_closures = (
silver_parsed_df.filter(F.col("has_invalid_closure_date"))
.select(
    "unique_key",
        "created_date",
        "closed_date",
        "status",
        "agency",
        "batch_id",
        "ingestion_date"
)
.orderBy("created_date")

)
display(invalid_closures)

# COMMAND ----------

# Je mesure les répétitions des demandes dans les données Bronze.
duplicate_profile = (
    silver_parsed_df
    .groupBy("unique_key")
    .agg(
        F.count("*").alias("occurrences"),
        F.countDistinct("batch_id").alias("distinct_batches")
    )
    .filter(F.col("occurrences") > 1)
)

duplicate_summary = duplicate_profile.agg(
    F.count("*").alias("duplicated_keys"),
    F.sum("occurrences").alias("rows_in_duplicated_keys"),
    F.max("occurrences").alias("max_occurrences_per_key")
)

display(duplicate_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Bronze est une couche d'historisation des extractions, pas une table dans laquelle on garantit une seule ligne par demande. Si une extraction récupère plusieurs fois la même demande, Bronze peut conserver plusieurs occurrences. C'est justement à Silver de rendre ces données exploitables.
# MAGIC
# MAGIC Les résultats nous donnent deux informations :
# MAGIC - 51 900 lignes Bronze analysées.
# MAGIC - 100 identifiants présents plusieurs fois, avec 400 lignes appartenant à ces groupes et jusqu'à 4 occurrences par identifiant.
# MAGIC Cela ne signifie pas nécessairement 400 doublons inutiles : certaines occurrences peuvent représenter des versions successives d'une demande. D'autres peuvent être de simples répétitions dues aux extractions en mode append.
# MAGIC
# MAGIC Autre observation : les 55 dates incohérentes sont concentrées sur les agences DEP et DOT dans l'extrait. Les écarts de quelques secondes ou de plusieurs jours méritent une analyse métier, mais nous ne devons pas supposer qu'ils proviennent tous de la même cause.

# COMMAND ----------

# MAGIC %md
# MAGIC **Les vrais doublons**

# COMMAND ----------

# MAGIC %md
# MAGIC Il faut distinguer trois situations :
# MAGIC
# MAGIC Même identifiant, mêmes données métier;	Répétition technique :	Une seule occurrence
# MAGIC Même identifiant, données différentes;	Versions successives possibles :	Conserver la version la plus récente
# MAGIC Même identifiant, données différentes sans ordre fiable;	Évolution impossible à départager :	À examiner

# COMMAND ----------

# MAGIC %md
# MAGIC **Identifier les répétitions techniques et les évolutions**

# COMMAND ----------

# Je distingue les répétitions techniques des versions métier différentes
business_columns = [
    column
    for column in silver_parsed_df.columns
    if column not in ["batch_id", "ingestion_date", "source_name"]
]

silver_hashed_df = silver_parsed_df.withColumn(
    "record_hash",
    F.sha2(
        F.to_json(
            F.struct(*[F.col(column) for column in business_columns])
        ),
        256
    )
)

# Je mesure le nombre d'identifiants et de versions métier distinctes

duplicate_analysis = (
    silver_hashed_df
    .groupBy("unique_key")
    .agg(
        F.count("*").alias("occurences"),
        F.countDistinct("record_hash").alias("distinct_versions"),
        F.countDistinct("batch_id").alias("distinct_batches"),
        F.min("ingestion_date").alias("first_ingestion"),
        F.max("ingestion_date").alias("last_ingestion")
    )
    .filter(F.col("occurences") > 1)

)

display(duplicate_analysis
        .groupBy("distinct_versions")
        .agg(
            F.count("*").alias("number_keys"),
            F.sum("occurences").alias("total_occurences")
        )
        .orderBy("distinct_versions")
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Cela confirme que, sur cet échantillon, les répétitions proviennent de collectes multiples en mode append, et non de modifications des données métier.

# COMMAND ----------

# MAGIC %md
# MAGIC **La règle simple pour le silver :**
# MAGIC
# MAGIC - Une seule ligne par unique_key.
# MAGIC
# MAGIC - On conserve la dernière occurrence ingérée (ingestion_date).
# MAGIC
# MAGIC - On garde les données métier telles quelles.
# MAGIC
# MAGIC - On conserve les indicateurs de qualité, notamment les 55 dates de clôture incohérentes.
# MAGIC
# MAGIC - On ne présente pas ingestion_date comme une date de modification métier : elle indique uniquement quand nous avons collecté la donnée.

# COMMAND ----------

from pyspark.sql.window import Window

# Je conserve une seule occurrence de chaque demande.
# En cas de collecte répétée, je privilégie la dernière occurrence ingérée.

deduplication_window = (
    Window
    .partitionBy("unique_key")
    .orderBy(
        F.col("ingestion_date").desc(),
        F.col("batch_id").desc()
    )
)

silver_deduplicated_df = (
    silver_hashed_df
    .withColumn(
        "deduplication_rank",
        F.row_number().over(deduplication_window)
    )
    .filter(F.col("deduplication_rank") == 1)
    .drop("deduplication_rank")
)

# COMMAND ----------

deduplication_summary = silver_deduplicated_df.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("unique_key").alias("distinct_keys")
)

display(deduplication_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Le résultat est validé : 51 600 demandes, 51 600 clés distinctes. On peut avancer.
# MAGIC
# MAGIC Notre objectif est maintenant de mettre en œuvre concrètement :
# MAGIC 1. Delta Lake : stockage de la table Silver au format Delta.
# MAGIC 2. MERGE INTO : insertion et mise à jour des enregistrements.
# MAGIC 3. SCD Type 1 : conservation de la dernière version connue, sans historique des anciennes versions.
# MAGIC 4. Idempotence : pouvoir relancer le traitement sans créer de doublons.
# MAGIC 5. Data Quality : conservation des indicateurs qualité.
# MAGIC 6. Monitoring : vérifier les résultats et consulter l'historique Delta.

# COMMAND ----------


# Je crée la table Delta vide si elle n'existe pas encore.
# Si elle existe déjà, je conserve son contenu.

(
    silver_deduplicated_df
    .limit(0)
    .write
    .format("delta")
    .mode("ignore")
    .saveAsTable(SILVER_TABLE)
)

# Je crée une vue temporaire locale, compatible avec Serverless.
silver_deduplicated_df.createOrReplaceTempView("silver_source")

# Je synchronise Silver avec ma source dédupliquée en SCD Type 1.
spark.sql(f"""
    MERGE INTO {SILVER_TABLE} AS target
    USING silver_source AS source
    ON target.unique_key = source.unique_key

    WHEN MATCHED
      AND source.ingestion_date > target.ingestion_date
      AND source.record_hash <> target.record_hash
    THEN UPDATE SET *

    WHEN NOT MATCHED
    THEN INSERT *
""")


# COMMAND ----------

# MAGIC %md
# MAGIC **MERGE INTO** réalise un upsert : UPDATE si la clé existe, INSERT sinon.
# MAGIC
# MAGIC **record_hash** permet de détecter un changement dans les données métier.
# MAGIC
# MAGIC **ingestion_date** permet de privilégier une observation collectée plus récemment.
# MAGIC
# MAGIC **SCD Type 1** remplace l'ancienne valeur : il ne conserve pas l'historique des versions.

# COMMAND ----------

# MAGIC %md
# MAGIC **Vérification finale**

# COMMAND ----------


silver_final_df = spark.table(SILVER_TABLE)

silver_final_df.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("unique_key").alias("distinct_keys"),
    F.sum(
        F.col("has_invalid_closure_date").cast("int")
    ).alias("invalid_closure_dates")
).display()


# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.citypulse_silver_311_requests;

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # Bilan technique : choix d'architecture et concepts Databricks
# MAGIC
# MAGIC Cette étape Silver m'a permis de transformer les données brutes issues de l'API NYC 311 en données structurées, nettoyées, contrôlées et dédupliquées.
# MAGIC
# MAGIC Voici les principaux choix techniques effectués, les concepts mobilisés et les limites que je dois prendre en compte.
# MAGIC
# MAGIC | Choix technique | Définition et intérêt | Apport dans CityPulse | Limites et points de vigilance |
# MAGIC |---|---|---|---|
# MAGIC | **Schéma explicite avec `from_json`** | La définition d'un schéma explicite consiste à préciser à l'avance le nom, le type et la structure des colonnes attendues. `from_json` permet de convertir une chaîne JSON en colonnes Spark typées. | Je maîtrise la structure des données dès leur lecture : chaînes de caractères, dates, coordonnées numériques et structures imbriquées comme `location`. Cela évite de travailler avec un schéma imprécis. | Le schéma doit évoluer si la source ajoute ou modifie des champs. Les champs absents ou incompatibles avec les types définis peuvent produire des valeurs nulles. |
# MAGIC | **Nettoyage et typage** | La transformation des données consiste à corriger les formats, harmoniser les valeurs et convertir les colonnes vers les types adaptés à leur utilisation. | J'ai notamment normalisé certaines valeurs textuelles, converti les dates et les coordonnées géographiques et remplacé les chaînes vides par des valeurs nulles. | Un nettoyage trop agressif peut supprimer une information métier. Il faut distinguer une valeur incorrecte d'une valeur simplement inhabituelle. |
# MAGIC | **Indicateurs de qualité** | La Data Quality consiste à définir des règles permettant d'évaluer la cohérence, la complétude et la validité des données. | J'ai créé des indicateurs pour détecter les identifiants manquants, les dates de clôture incohérentes, les coordonnées invalides et les statuts absents. Les 55 anomalies de dates ont été conservées et signalées. | Les indicateurs ne corrigent pas automatiquement les données. Ils ne remplacent pas encore les Data Quality Expectations déclaratives de Lakeflow. |
# MAGIC | **`unique_key` comme clé métier** | Une clé métier est un identifiant permettant de reconnaître de manière unique un enregistrement dans le contexte métier. | J'utilise `unique_key` comme clé de rapprochement entre les enregistrements Bronze et Silver. Elle permet de détecter les demandes déjà présentes. | Cette stratégie dépend de la stabilité et de l'unicité de l'identifiant fourni par la source. Une clé technique ne doit pas être confondue avec une clé métier. |
# MAGIC | **Déduplication avec `row_number()`** | Les Window Functions permettent d'effectuer des calculs sur des groupes de lignes sans les agréger. `row_number()` attribue un rang aux lignes selon un ordre défini dans chaque partition. | Je partitionne les données par `unique_key` et conserve la dernière occurrence ingérée. Cela évite de multiplier les demandes lorsque Bronze collecte plusieurs fois les mêmes données en mode append. | Le classement dépend de l'ordre choisi. `ingestion_date` représente la date de collecte, pas nécessairement la date de modification réelle de la demande dans le système source. |
# MAGIC | **Hash SHA-256** | Le hachage transforme un ensemble de valeurs en une empreinte de taille fixe. Deux enregistrements identiques produisent normalement la même empreinte. | J'utilise `sha2` pour comparer le contenu métier des enregistrements et identifier les différences entre deux versions d'une même demande. | Un hash permet de détecter une différence, mais pas de connaître la nature de la modification. Il ne remplace pas une véritable date de mise à jour source. |
# MAGIC | **Table Delta Lake** | Delta Lake est une couche de stockage transactionnelle construite sur des fichiers Parquet. Elle apporte notamment la cohérence transactionnelle ACID, le contrôle du schéma et l'historique des opérations. | Ma table Silver est stockée au format Delta. Je peux consulter les opérations réalisées et suivre les différentes versions de la table avec `DESCRIBE HISTORY`. | L'historique Delta concerne les modifications de la table, pas automatiquement toutes les anciennes versions métier de chaque demande. Sa conservation dépend notamment des politiques de rétention. |
# MAGIC | **`MERGE INTO`** | `MERGE INTO` permet de synchroniser une table cible avec une source en combinant des opérations d'insertion, de mise à jour et éventuellement de suppression selon des conditions. | Je l'utilise pour insérer les nouvelles demandes et mettre à jour les demandes existantes lorsque leur contenu métier diffère et que leur date de collecte est plus récente. | La source doit être dédupliquée avant le MERGE pour éviter les correspondances ambiguës. La date de collecte ne constitue pas une preuve de modification métier. |
# MAGIC | **SCD Type 1** | Slowly Changing Dimension Type 1 est une stratégie de gestion des changements qui remplace directement l'ancienne valeur par la nouvelle, sans conserver l'historique des versions précédentes dans la table courante. | J'applique cette logique pour maintenir une représentation courante des demandes dans Silver, tout en évitant de conserver plusieurs versions d'une même demande. | Les anciennes valeurs sont perdues dans la table courante. Pour analyser l'évolution historique des attributs, une stratégie SCD Type 2 serait plus adaptée. |
# MAGIC
# MAGIC ## Résultats obtenus
# MAGIC
# MAGIC | Indicateur | Résultat |
# MAGIC |---|---:|
# MAGIC | Enregistrements Silver | 51 600 |
# MAGIC | Identifiants distincts | 51 600 |
# MAGIC | Doublons restants | 0 |
# MAGIC | Dates de clôture incohérentes conservées et signalées | 55 |
# MAGIC | Insertion lors du premier MERGE | 51 590 |
# MAGIC | Mise à jour lors du premier MERGE | 0 |
# MAGIC | Insertion lors de la seconde exécution | 0 |
# MAGIC | Mise à jour lors de la seconde exécution | 0 |
# MAGIC
# MAGIC ## Conclusion
# MAGIC
# MAGIC Cette étape m'a permis de mettre en pratique plusieurs concepts essentiels de Databricks et de Delta Lake : transformations PySpark, Window Functions, détection des changements, MERGE, SCD Type 1 et historique Delta.
# MAGIC
# MAGIC J'ai également vérifié le caractère idempotent de mon traitement : la seconde exécution du MERGE n'a entraîné aucune nouvelle insertion ni mise à jour.
# MAGIC
# MAGIC Une limite reste importante : mon mécanisme de synchronisation repose sur la date d'ingestion. Il ne constitue pas un CDC exhaustif des modifications effectuées dans la source NYC 311.
# MAGIC
# MAGIC La couche Silver est maintenant prête à alimenter les transformations analytiques.
# MAGIC
# MAGIC **Prochaine étape : construire la couche Gold afin de produire des indicateurs métier et des agrégations exploitables pour l'analyse de l'activité des services de la ville.**
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC