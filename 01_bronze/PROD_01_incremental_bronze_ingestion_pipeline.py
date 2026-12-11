# Databricks notebook source
# MAGIC %md
# MAGIC ## Imports et configuration

# COMMAND ----------

# Je prépare les bibliothèques nécessaires au pipeline Bronze
import json
import time
import builtins
import requests

from uuid import uuid4
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    LongType
)

from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC **Configuration du pipeline**

# COMMAND ----------

# MAGIC %md
# MAGIC Cette cellule définit l'environnement, les paramètres d'extraction, les tables Delta et les informations de connexion. Même si le notebook porte le préfixe PROD, nous allons d'abord le tester avec DEV pour éviter de lancer une extraction massive.

# COMMAND ----------

# Je définis l'environnement d'exécution du pipeline
ENVIRONMENT = "DEV"

ENVIRONMENTS = {
    "DEV": {
        "initial_lookback_days": 30,
        "rolling_window_days": 7,
        "page_size": 1000,
        "max_records": 20000
    },
    "TEST": {
        "initial_lookback_days": 90,
        "rolling_window_days": 7,
        "page_size": 1000,
        "max_records": 10000
    },
    "PROD": {
        "initial_lookback_days": None,
        "rolling_window_days": 7,
        "page_size": 5000,
        "max_records": None
    }
}

config = ENVIRONMENTS[ENVIRONMENT]

# Je définis les paramètres de la source Socrata
API_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
SOURCE_NAME = "nyc_311_api"
SECRET_CATALOG = "main"
SECRET_SCHEMA = "default"
SECRET_KEY = "socrata_app_token"

# Je définis les tables Delta utilisées par le pipeline
BRONZE_TABLE = "workspace.default.citypulse_bronze_311_raw"
CONTROL_TABLE = "workspace.default.citypulse_ingestion_control"
RUNS_TABLE = "workspace.default.citypulse_ingestion_runs"
CHECKPOINT_TABLE = "workspace.default.citypulse_ingestion_checkpoints"

# Je définis l'identité de cette ingestion
PIPELINE_NAME = "citypulse_311_incremental"

# Je définis la stratégie de reprise
OVERLAP_DAYS = 1
REQUEST_TIMEOUT = 60

# Je vérifie la configuration sans afficher de secret
assert ENVIRONMENT in ENVIRONMENTS
assert config["page_size"] > 0

#print(f"Pipeline : {PIPELINE_NAME}")
#print(f"Environnement : {ENVIRONMENT}")
#print(f"Source : {SOURCE_NAME}")
#print(f"Taille des pages : {config['page_size']}")
#print(f"Limite d'extraction : {config['max_records']}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Connexion sécurisée à Socrata**
# MAGIC
# MAGIC On récupère le secret depuis Unity Catalog et on prépare une session HTTP réutilisable. On ajoute une gestion simple des erreurs temporaires (429, 500, 502, 503, 504) avec des tentatives espacées.

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC Ce que cette cellule apporte au futur Job :
# MAGIC - Le secret reste dans Unity Catalog.
# MAGIC - La session HTTP est réutilisable pour toutes les pages.
# MAGIC - Les erreurs temporaires sont retentées automatiquement.
# MAGIC - Une erreur persistante remonte et pourra faire échouer le Job.

# COMMAND ----------

# Je récupère le token depuis Unity Catalog
api_token = dbutils.secrets.get(
    catalog=SECRET_CATALOG,
    schema=SECRET_SCHEMA,
    key=SECRET_KEY
)

if not api_token:
    raise ValueError("Le token Socrata est absent.")

# Je prépare une session HTTP avec des tentatives automatiques
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

retry_strategy = Retry(
    total=5,
    connect=3,
    read=3,
    status=5,
    backoff_factor=1,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=frozenset(["GET"]),
    respect_retry_after_header=True
)

adapter = HTTPAdapter(max_retries=retry_strategy)

session = requests.Session()
session.headers.update({
    "X-App-Token": api_token,
    "Accept": "application/json"
})

session.mount("https://", adapter)

# Je vérifie l'accès à l'API sans charger de données dans Bronze
response = session.get(
    API_URL,
    params={"$limit": 1},
    timeout=REQUEST_TIMEOUT
)

response.raise_for_status()

api_sample = response.json()

if not isinstance(api_sample, list):
    raise ValueError("La réponse API n'a pas le format attendu.")

#print("Connexion Socrata : OK")
#print(f"Code HTTP : {response.status_code}")
#print(f"Accès aux données : {'OK' if api_sample else 'Aucune donnée retournée'}")

# COMMAND ----------

# MAGIC %md
# MAGIC Lecture de l'état d'ingestion
# MAGIC
# MAGIC On va maintenant lire les deux informations qui pilotent notre ingestion :
# MAGIC - Watermark : dernière date jusqu'à laquelle une extraction a été intégralement terminée.
# MAGIC - Checkpoint : dernière clé traitée dans une extraction encore en cours.
# MAGIC On doit aussi empêcher le pipeline de démarrer si plusieurs lignes de contrôle existent pour le même pipeline et le même environnement : ce serait ambigu.

# COMMAND ----------

# MAGIC %md
# MAGIC Pourquoi rechercher uniquement IN_PROGRESS ? Parce que notre futur pipeline devra enregistrer ce statut avant de commencer l'extraction, puis le faire évoluer après chaque page. Une extraction interrompue pourra ainsi être reprise.

# COMMAND ----------

# Je récupère l'état de progression du pipeline
df_control = (
    spark.table(CONTROL_TABLE)
    .filter(
        (F.col("pipeline_name") == PIPELINE_NAME)
        & (F.col("environment") == ENVIRONMENT)
    )
)

control_rows = df_control.limit(2).collect()

if len(control_rows) > 1:
    raise ValueError(
        "Plusieurs watermarks existent pour ce pipeline et cet environnement."
    )

control_exists = len(control_rows) == 1

# Je récupère le watermark uniquement s'il existe
last_watermark = (
    control_rows[0]["last_successful_created_date"]
    if control_exists
    else None
)

# Je recherche un checkpoint de reprise réel
df_checkpoints = (
    spark.table(CHECKPOINT_TABLE)
    .filter(
        (F.col("pipeline_name") == PIPELINE_NAME)
        & (F.col("environment") == ENVIRONMENT)
        & (F.col("status") == "IN_PROGRESS")
    )
    .orderBy(F.col("updated_at").desc())
)

checkpoint_rows = df_checkpoints.limit(2).collect()

if len(checkpoint_rows) > 1:
    raise ValueError(
        "Plusieurs checkpoints actifs existent pour ce pipeline."
    )

checkpoint_exists = len(checkpoint_rows) == 1

saved_checkpoint = (
    checkpoint_rows[0]
    if checkpoint_exists
    else None
)

#print("État du pipeline chargé.")
#print(f"Watermark disponible : {control_exists}")
#print(f"Checkpoint actif : {checkpoint_exists}")

# COMMAND ----------

# MAGIC %md
# MAGIC Définir la fenêtre d'extraction
# MAGIC
# MAGIC Cette cellule gère les trois situations :
# MAGIC 1. Première ingestion : on prend les 30 derniers jours en DEV.
# MAGIC 2. Exécution suivante : on repart du watermark avec un chevauchement d'un jour.
# MAGIC 3. Reprise : on réutilise exactement la fenêtre et le batch_id du checkpoint actif.

# COMMAND ----------

# Je définis une fenêtre fixe pour cette exécution
execution_time = datetime.now(timezone.utc)

if checkpoint_exists:
    # Je reprends la fenêtre déjà ouverte
    batch_id = saved_checkpoint["batch_id"]

    extraction_start = saved_checkpoint["extraction_start"]
    extraction_end = saved_checkpoint["extraction_end"]

    last_created_date = saved_checkpoint["last_created_date"]
    last_unique_key = saved_checkpoint["last_unique_key"]

    records_already_extracted = saved_checkpoint["records_extracted"]

    print("Reprise d'une extraction interrompue.")

else:
    # Je crée un nouvel identifiant d'exécution
    batch_id = str(uuid4())

    if control_exists:
        # Je reprends depuis le watermark avec un chevauchement
        extraction_start = (
            last_watermark - timedelta(days=OVERLAP_DAYS)
        )

    else:
        # Je démarre sur la période initiale définie pour l'environnement
        initial_lookback = config["initial_lookback_days"]

        if initial_lookback is None:
            raise ValueError(
                "La date de départ historique doit être définie "
                "avant de lancer la première ingestion PROD."
            )

        extraction_start = (
            execution_time - timedelta(days=initial_lookback)
        )

    extraction_end = execution_time

    last_created_date = None
    last_unique_key = None
    records_already_extracted = 0

    # Je crée le checkpoint initial de cette extraction
    initial_checkpoint = [(
        PIPELINE_NAME,
        ENVIRONMENT,
        batch_id,
        extraction_start,
        extraction_end,
        None,
        None,
        0,
        "IN_PROGRESS",
        execution_time
    )]

    checkpoint_schema = StructType([
        StructField("pipeline_name", StringType(), False),
        StructField("environment", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("extraction_start", TimestampType(), False),
        StructField("extraction_end", TimestampType(), False),
        StructField("last_created_date", StringType(), True),
        StructField("last_unique_key", StringType(), True),
        StructField("records_extracted", LongType(), False),
        StructField("status", StringType(), False),
        StructField("updated_at", TimestampType(), False)
    ])

    df_initial_checkpoint = spark.createDataFrame(
        initial_checkpoint,
        schema=checkpoint_schema
    )

    df_initial_checkpoint.write.format("delta").mode("append").saveAsTable(
        CHECKPOINT_TABLE
    )

    print("Nouvelle extraction initialisée.")

# Je prépare les bornes de la requête Socrata
extraction_start_str = extraction_start.strftime(
    "%Y-%m-%dT%H:%M:%S"
)

extraction_end_str = extraction_end.strftime(
    "%Y-%m-%dT%H:%M:%S"
)

#print(f"Batch : {batch_id}")
#print(f"Début : {extraction_start_str}")
#print(f"Fin : {extraction_end_str}")
#print(f"Curseur disponible : {last_created_date is not None}")
#print(f"Lignes déjà extraites : {records_already_extracted}")

# COMMAND ----------

# MAGIC %md
# MAGIC On passe maintenant au cœur du notebook : extraire une page, l'écrire dans Bronze, puis sauvegarder le curseur. Chaque page sera validée avant de passer à la suivante. Si le Job s'arrête entre l'écriture et le checkpoint, le rejeu de la page sera sans doublon grâce au même batch_id

# COMMAND ----------

# MAGIC %md
# MAGIC **Extraction, chargement Bronze et checkpoint**

# COMMAND ----------

# Je prépare l'extraction incrémentale et son chargement Bronze
records_this_run = 0
extraction_complete = False
page_number = 0

while True:

    # Je respecte la limite d'extraction de l'environnement
    if (
        config["max_records"] is not None
        and records_this_run >= config["max_records"]
    ):
        break

    if config["max_records"] is None:
        current_limit = config["page_size"]
    else:
        remaining = config["max_records"] - records_this_run
        current_limit = builtins.min(
            config["page_size"],
            remaining
        )

    # Je construis le filtre chronologique
    base_where = (
        f"created_date >= '{extraction_start_str}' "
        f"AND created_date <= '{extraction_end_str}'"
    )

    # Je reprends après le dernier enregistrement validé
    if last_created_date is not None:
        cursor_clause = (
            f"(created_date > '{last_created_date}' "
            f"OR (created_date = '{last_created_date}' "
            f"AND unique_key > '{last_unique_key}'))"
        )

        where_clause = f"({base_where}) AND {cursor_clause}"
    else:
        where_clause = base_where

    # J'interroge l'API Socrata
    page_params = {
        "$where": where_clause,
        "$limit": current_limit,
        "$order": "created_date ASC, unique_key ASC"
    }

    response = session.get(
        API_URL,
        params=page_params,
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()
    page_records = response.json()

    # Je détecte la fin de l'extraction
    if not page_records:
        extraction_complete = True
        break

    # Je vérifie les identifiants de la page
    request_ids = [
        record.get("unique_key")
        for record in page_records
    ]

    missing_ids = builtins.sum(
        request_id is None for request_id in request_ids
    )

    distinct_ids = builtins.len(
        builtins.set(
            request_id
            for request_id in request_ids
            if request_id is not None
        )
    )

    if missing_ids > 0 or distinct_ids != len(page_records):
        raise ValueError(
            "Page rejetée : identifiants manquants ou dupliqués."
        )

    # Je prépare les lignes Bronze en conservant le JSON original
    ingestion_timestamp = datetime.now(timezone.utc)

    page_rows = [
        (
            json.dumps(record, ensure_ascii=False),
            SOURCE_NAME,
            batch_id,
            ingestion_timestamp,
            str(record["unique_key"])
        )
        for record in page_records
    ]

    page_schema = StructType([
        StructField("raw_payload", StringType(), False),
        StructField("source_name", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingestion_date", TimestampType(), False),
        StructField("unique_key", StringType(), False)
    ])

    df_page = spark.createDataFrame(
        page_rows,
        schema=page_schema
    )

    # J'insère uniquement les observations absentes de ce batch
    bronze_delta = DeltaTable.forName(spark, BRONZE_TABLE)

    merge_condition = """
        target.batch_id = source.batch_id
        AND get_json_object(
            target.raw_payload,
            '$.unique_key'
        ) = source.unique_key
    """

    (
        bronze_delta.alias("target")
        .merge(
            df_page.alias("source"),
            merge_condition
        )
        .whenNotMatchedInsert(
            values={
                "raw_payload": "source.raw_payload",
                "source_name": "source.source_name",
                "batch_id": "source.batch_id",
                "ingestion_date": "source.ingestion_date"
            }
        )
        .execute()
    )

    # Je sauvegarde le curseur après l'écriture Bronze
    last_record = page_records[-1]

    last_created_date = last_record["created_date"]
    last_unique_key = str(last_record["unique_key"])

    records_this_run += len(page_records)
    page_number += 1

    checkpoint_delta = DeltaTable.forName(
        spark,
        CHECKPOINT_TABLE
    )

    checkpoint_delta.update(
        condition=F.col("batch_id") == batch_id,
        set={
            "last_created_date": F.lit(last_created_date),
            "last_unique_key": F.lit(last_unique_key),
            "records_extracted": (
                F.col("records_extracted") + F.lit(len(page_records))
            ),
            "updated_at": F.current_timestamp()
        }
    )

    print(
        f"Page {page_number} chargée | "
        f"{len(page_records)} lignes | "
        f"Total de cette exécution : {records_this_run}"
    )

    # Une page plus petite que la limite signifie que la fenêtre est terminée
    if len(page_records) < current_limit:
        extraction_complete = True
        break


# Je finalise le statut du checkpoint
if extraction_complete:
    checkpoint_delta.update(
        condition=F.col("batch_id") == batch_id,
        set={
            "status": F.lit("COMPLETED"),
            "updated_at": F.current_timestamp()
        }
    )

#print("\n--- RÉSULTAT DE L'EXTRACTION ---")
#print(f"Batch : {batch_id}")
#print(f"Pages traitées : {page_number}")
#print(f"Lignes extraites pendant ce run : {records_this_run}")
#print(f"Extraction complète : {extraction_complete}")

# COMMAND ----------

# MAGIC %md
# MAGIC print("\n--- RÉSULTAT DE L'EXTRACTION ---")
# MAGIC print(f"Batch : {batch_id}")
# MAGIC print(f"Pages traitées : {page_number}")
# MAGIC print(f"Lignes extraites pendant ce run : {records_this_run}")
# MAGIC print(f"Extraction complète : {extraction_complete}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Journalisation et mise à jour du watermark**
# MAGIC
# MAGIC Ajoute cette cellule juste après l'extraction. Elle enregistre cette tentative dans citypulse_ingestion_runs. Comme l'extraction est partielle, elle ne touche pas à la table de contrôle.

# COMMAND ----------

# Je journalise le résultat de cette exécution
execution_end = datetime.now(timezone.utc)

run_status = (
    "SUCCESS"
    if extraction_complete
    else "PARTIAL_LIMIT_REACHED"
)

run_schema = StructType([
    StructField("batch_id", StringType(), False),
    StructField("pipeline_name", StringType(), False),
    StructField("environment", StringType(), False),
    StructField("extraction_start", TimestampType(), False),
    StructField("extraction_end", TimestampType(), False),
    StructField("records_extracted", LongType(), False),
    StructField("records_loaded", LongType(), False),
    StructField("extraction_complete", __import__(
        "pyspark.sql.types", fromlist=["BooleanType"]
    ).BooleanType(), False),
    StructField("status", StringType(), False),
    StructField("execution_start", TimestampType(), False),
    StructField("execution_end", TimestampType(), False)
])

run_row = [(
    batch_id,
    PIPELINE_NAME,
    ENVIRONMENT,
    extraction_start,
    extraction_end,
    records_this_run,
    records_this_run,
    extraction_complete,
    run_status,
    execution_time,
    execution_end
)]

df_run = spark.createDataFrame(
    run_row,
    schema=run_schema
)

df_run.write.format("delta").mode("append").saveAsTable(
    RUNS_TABLE
)

# Je mets à jour le watermark uniquement si la fenêtre est terminée
if extraction_complete:

    control_schema = StructType([
        StructField("pipeline_name", StringType(), False),
        StructField("environment", StringType(), False),
        StructField("last_successful_created_date", TimestampType(), False),
        StructField("last_batch_id", StringType(), False),
        StructField("last_successful_run", TimestampType(), False),
        StructField("status", StringType(), False),
        StructField("updated_at", TimestampType(), False)
    ])

    control_row = [(
        PIPELINE_NAME,
        ENVIRONMENT,
        extraction_end,
        batch_id,
        execution_end,
        "SUCCESS",
        execution_end
    )]

    df_control_update = spark.createDataFrame(
        control_row,
        schema=control_schema
    )

    (
        DeltaTable.forName(spark, CONTROL_TABLE)
        .alias("target")
        .merge(
            df_control_update.alias("source"),
            """
            target.pipeline_name = source.pipeline_name
            AND target.environment = source.environment
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("Watermark mis à jour.")

else:
    print("Watermark conservé : extraction incomplète.")
    print("Le prochain lancement reprendra au dernier curseur.")

print(f"Statut du run : {run_status}")
print(f"Lignes traitées : {records_this_run}")

# COMMAND ----------

# Je vérifie l'état de mon extraction et de son checkpoint

spark.sql(f"""
SELECT
    batch_id,
    status,
    records_extracted,
    last_created_date,
    last_unique_key
FROM {CHECKPOINT_TABLE}
WHERE batch_id = '{batch_id}'
""")
#.show(truncate=False)

spark.sql(f"""
SELECT
    batch_id,
    status,
    records_extracted,
    records_loaded,
    extraction_complete
FROM {RUNS_TABLE}
WHERE batch_id = '{batch_id}'
""")
#.show(truncate=False)

# COMMAND ----------

# Je contrôle le volume réellement conservé pour ce batch

spark.sql(f"""
SELECT
    batch_id,
    COUNT(*) AS bronze_rows,
    COUNT(DISTINCT get_json_object(raw_payload, '$.unique_key'))
        AS distinct_requests,
    MIN(ingestion_date) AS first_ingestion,
    MAX(ingestion_date) AS last_ingestion
FROM {BRONZE_TABLE}
WHERE batch_id = '{batch_id}'
GROUP BY batch_id
""")
#.show(truncate=False)

# Je contrôle le compteur et le curseur du checkpoint
spark.sql(f"""
SELECT
    status,
    records_extracted,
    last_created_date,
    last_unique_key
FROM {CHECKPOINT_TABLE}
WHERE batch_id = '{batch_id}'
""")
#.show(truncate=False)

# Je vérifie les tentatives enregistrées
spark.sql(f"""
SELECT
    status,
    records_extracted,
    records_loaded,
    extraction_complete,
    execution_start,
    execution_end
FROM {RUNS_TABLE}
WHERE batch_id = '{batch_id}'
ORDER BY execution_start
""")
#.show(truncate=False)