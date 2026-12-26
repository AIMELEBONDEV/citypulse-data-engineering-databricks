# CityPulse – Data Engineering avec Databricks

## Présentation du projet

CityPulse est un projet personnel de Data Engineering que j'ai réalisé avec Databricks à partir des données publiques NYC 311 Service Requests.

Ces données regroupent les demandes adressées aux services municipaux de New York. Elles contiennent notamment des informations sur les demandes, leur catégorie, leur localisation, leur date de création et leur date de clôture.

L'objectif de ce projet était de construire un pipeline de données permettant de récupérer ces données depuis une API, de les transformer, de les nettoyer et de produire des tables exploitables pour l'analyse.

Pour cela, j'ai mis en place **une architecture Medallion** composée de trois couches : Bronze, Silver et Gold.

## Source des données

- Source : NYC Open Data
- Dataset : NYC 311 Service Requests
- Identifiant du dataset : `erm2-nwe9`
- API : https://data.cityofnewyork.us/resource/erm2-nwe9.json

## Architecture du projet

```text
          NYC 311 Open Data API
                    |
                    v
                 BRONZE
             Données brutes
                    |
                    v
                  SILVER
       Parsing, nettoyage et qualité
             Déduplication
              Delta MERGE
                    |
                    v
                   GOLD
                    |
        +-----------+-----------+
        |           |           |
        v           v           v
     Requests     Daily      Category
      Table      Metrics     Metrics
        |
        v
      Backlog

        Orchestration :
       Databricks Jobs
```

## 1. Bronze : ingestion des données

J'ai commencé par mettre en place l'ingestion des données depuis l'API NYC 311.

Les données récupérées sont conservées sous leur forme JSON brute dans une table Delta :

`workspace.default.citypulse_bronze_311_raw`

La table contient quatre colonnes :

- `raw_payload` : contenu JSON de la demande.
- `source_name` : nom de la source.
- `batch_id` : identifiant du lot d'ingestion.
- `ingestion_date` : date d'ingestion.

L'ingestion utilise une pagination avec un curseur basé sur `created_date` et `unique_key`.

J'ai également mis en place des mécanismes de reprise, de suivi des lots et une logique de chargement permettant de gérer les réexécutions.

J'ai conservé une limite sur le volume récupéré pendant la phase de développement. Elle devra être adaptée pour les exécutions complètes du pipeline.

## 2. Silver : transformation et qualité des données

Dans cette couche, j'ai travaillé sur la transformation des données brutes en données structurées.

Les principales opérations réalisées sont :

- Lecture et parsing des données JSON avec un schéma défini.
- Conversion des types de données.
- Transformation des dates.
- Nettoyage des champs textuels.
- Normalisation de certaines valeurs.
- Conversion des coordonnées géographiques.
- Création d'indicateurs de qualité.

J'ai notamment ajouté des contrôles permettant d'identifier les enregistrements incomplets, les dates de clôture antérieures aux dates de création et les coordonnées géographiques invalides.

Les anomalies sont conservées et signalées à travers des indicateurs de qualité plutôt que systématiquement supprimées.

### Gestion des doublons

Une même demande peut être présente plusieurs fois dans les données récupérées.

Pour éviter de conserver plusieurs lignes pour une même demande, j'ai utilisé `unique_key` comme clé de déduplication.

J'ai également créé une empreinte avec `SHA-256` à partir des données transformées afin de détecter les changements dans le contenu des enregistrements.

La déduplication repose sur une fenêtre permettant de conserver l'enregistrement le plus récent selon les métadonnées d'ingestion.

### Mise à jour avec Delta MERGE

J'ai utilisé Delta Lake MERGE pour gérer les insertions et les mises à jour dans la table Silver :

`workspace.default.citypulse_silver_311_requests`

La logique mise en place permet :
- D'insérer les nouvelles demandes.
- De mettre à jour une demande lorsque son contenu change et que sa date d'ingestion est plus récente.
- D'éviter de réécrire inutilement des données identiques.

J'ai effectué une seconde exécution avec les mêmes données afin de vérifier le comportement idempotent du traitement.

## 3. Gold : préparation des données analytiques

La couche Gold contient quatre tables. Chacune répond à un besoin analytique différent.

### `citypulse_gold_311_requests`

Cette table contient le détail des demandes après transformation.

J'y ai ajouté plusieurs indicateurs :

- `is_closed` pour distinguer les demandes ouvertes et clôturées.
- `resolution_hours` pour calculer le délai de résolution en heures.
- `resolution_days` pour exprimer ce délai en jours.
- `request_age_days` pour calculer l'ancienneté des demandes encore ouvertes.
- `open_age_bucket` pour classer les demandes ouvertes par tranche d'ancienneté.
- Les dates de création et de clôture au format jour.

Les durées de résolution invalides, notamment lorsque la date de clôture est antérieure à la date de création, ne sont pas calculées.

### `citypulse_gold_311_daily_metrics`

Cette table regroupe les indicateurs quotidiens par date et par borough.

J'ai calculé notamment :
- Le nombre de demandes créées.
- Le nombre de demandes clôturées.
- Le délai moyen de résolution.
- Le délai médian de résolution.

J'ai utilisé une jointure full outer entre les agrégations des demandes créées et celles des demandes clôturées afin de conserver les combinaisons de dates et de boroughs présentes dans l'une ou l'autre des agrégations.

### `citypulse_gold_311_category_metrics`

Cette table regroupe les indicateurs par mois, borough et catégorie de demande.

Elle contient :
- Le nombre total de demandes.
- Le nombre de demandes ouvertes.
- Le nombre de demandes clôturées.
- Le délai moyen de résolution.
- Le délai médian de résolution.
- La part de chaque catégorie dans son borough et son mois.
- Le classement des catégories.

Les indicateurs d'ouverture et de clôture représentent l'état des demandes créées pendant le mois concerné. Ils ne correspondent pas au nombre d'événements d'ouverture ou de clôture survenus pendant ce mois.

### `citypulse_gold_311_backlog`

Cette table contient les demandes qui sont encore ouvertes.

J'y ai conservé les informations permettant d'analyser leur ancienneté, notamment :
- La catégorie de demande.
- Le borough.
- L'ancienneté en jours.
- La tranche d'ancienneté.
- La date du snapshot.

La table représente l'état courant du backlog. Elle ne conserve pas encore l'historique des snapshots précédents.

## 4. Orchestration

Une fois les différentes couches mises en place, j'ai utilisé Databricks Jobs pour orchestrer l'exécution du pipeline.

Le Job permet de faire fonctionner les traitements et d'actualiser les tables du projet.

Il tourne depuis une semaine au moment de la dernière mise à jour de ce README.

## 5. Résultats observés

Lors d'une vérification récente, j'ai obtenu les résultats suivants :

| Indicateur | Résultat |
|---|---:|
| Demandes dans la table détaillée Gold | 291 900 |
| Demandes distinctes | 291 900 |
| Demandes ouvertes | 28 158 |
| Demandes clôturées | 263 742 |
| Lignes dans les métriques quotidiennes | 338 |
| Lignes dans les métriques catégorielles | 1 498 |
| Demandes dans le backlog | 28 158 |

J'ai également vérifié :
- L'unicité des demandes dans la table détaillée.
- L'unicité du grain de la table quotidienne : date et borough.
- L'unicité du grain de la table catégorielle : mois, borough et catégorie.
- La correspondance entre le nombre de demandes ouvertes et le nombre de demandes présentes dans le backlog.

Ces résultats correspondent à l'état des tables au moment des vérifications. Ils peuvent évoluer avec les prochaines exécutions du pipeline.

## 6. Technologies utilisées

- Databricks
- Python
- PySpark
- SQL
- Apache Spark
- Delta Lake
- Unity Catalog
- Databricks Jobs
- Git et GitHub

## 7. Limites et améliorations possibles

Ce projet m'a aussi permis d'identifier plusieurs points qui pourraient être améliorés.

L'ingestion incrémentale utilise principalement `created_date` comme curseur. Une demande ancienne dont le statut change ultérieurement peut donc ne pas être récupérée par cette logique. Le pipeline ne constitue pas une solution complète de Change Data Capture.

Les contrôles de qualité sont réalisés avec des règles PySpark et des indicateurs. Je n'ai pas utilisé de mécanisme déclaratif d'expectations.

La table de backlog présente uniquement le dernier état disponible. La conservation de snapshots historiques pourrait permettre d'étudier l'évolution du volume des demandes ouvertes dans le temps.

Enfin, la logique actuelle de mise à jour ne permet pas de conserver l'historique des différentes versions d'un enregistrement comme le ferait une approche SCD Type 2.

## 8. Organisation du projet

Le code et les notebooks du projet sont disponibles dans ce dépôt GitHub.

**Projet :** CityPulse – Data Engineering avec Databricks

**Auteur :** AIMELEBONDEV