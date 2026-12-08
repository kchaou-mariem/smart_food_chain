# Partie Databricks : plateforme décisionnelle (Bronze → Silver → Gold)

Ce dossier contient la partie **Databricks** du projet **Smart Food Chain** (supervision de la chaîne du froid). Il réalise le projet « Data Intelligence Platform » : une architecture **Medallion** sur **Delta Lake**, avec des transformations **PySpark**, une orchestration automatique par **Databricks Workflows** et une restitution analytique.

> **En une phrase :** les mesures de température de 4 camions frigorifiques sont déposées sous forme de fichiers dans Databricks, nettoyées et enrichies avec la météo, puis organisées en schéma en étoile pour répondre à des questions comme « quel camion est le plus souvent hors plage ? » ou « quelle expédition est la plus à risque ? ».

---

## 1. Le sujet et les trois sources de données

Quatre camions transportent des produits sensibles (lait, viande, vaccins, poisson). Chaque produit a une plage de température à respecter. Une panne de froid, une porte ouverte ou une canicule peuvent la dépasser.

| Source | Nature | Rôle | Qualité |
|---|---|---|---|
| **Capteurs de température** | Fichiers Parquet (messages JSON bruts) | **Source principale** | **Dégradée volontairement** : doublons, casse (`trk-01`), dates invalides, valeurs manquantes, températures en °F |
| **API Open-Meteo** | Fichiers Parquet | **Source complémentaire** : température extérieure par ville | Propre, quelques nulls |
| **Référentiels CSV** | `products.csv`, `vehicles.csv`, `shipments.csv` | Produits (plages de température), camions, expéditions | Propre |

Deux autres flux enrichissent le modèle : les positions **GPS** (itinéraires OSRM) et les **alertes** produites par la couche temps réel (Spark Streaming). Elles sont ingérées de la même façon.

Cette combinaison (une source principale de mauvaise qualité, une API et des CSV) prouve que le pipeline gère des sources **hétérogènes**.

---

## 2. Architecture

```
 PC local (Docker)                          DATABRICKS
┌───────────────────────┐   envoi    ┌──────────────────────────────────────────────┐
│ capteurs simulés      │  (script)  │ Volume raw_landing  (fichiers bruts)         │
│ Kafka ► Spark         │ ─────────▶ │        │                                     │
│ ► dossier landing/    │            │        ▼  notebook 01 (Auto Loader)          │
│   (fichiers Parquet)  │            │   BRONZE : données brutes + traçabilité      │
└───────────────────────┘            │        │                                     │
                                     │        ▼  notebook 02 (PySpark)              │
                                     │   SILVER : nettoyé, typé, enrichi            │
                                     │        │                                     │
                                     │        ▼  notebook 03 (PySpark)              │
                                     │   GOLD : schéma en étoile                    │
                                     │        │                                     │
                                     │        ▼                                     │
                                     │   SQL Warehouse ► Dashboard                  │
                                     └──────────────────────────────────────────────┘
        Workflow : Ingestion_Bronze ► Transformation_Silver ► Aggregation_Gold
```

### Les trois couches en bref

| Couche | Contenu | Idée |
|---|---|---|
| **Bronze** | Données **telles que reçues**, plus 3 colonnes de traçabilité | On ne perd rien et on garde l'origine de chaque ligne |
| **Silver** | Données **nettoyées, typées, dédoublonnées, enrichies** | Une version fiable des données |
| **Gold** | Données **organisées pour l'analyse** (faits et dimensions) | Prêtes pour les tableaux de bord |

---

## 3. Contenu du dossier

| Fichier | Rôle |
|---|---|
| `notebooks/00_setup_unity_catalog.py` | Crée le catalogue, les trois schémas et le volume |
| `notebooks/01_ingestion_bronze.py` | Ingestion des fichiers vers les tables Bronze |
| `notebooks/02_transformation_silver.py` | Nettoyage, dédoublonnage, enrichissement |
| `notebooks/03_aggregation_gold.py` | Dimensions, faits, relations, optimisation |
| `workflow_job.json` | Définition du workflow (3 tâches, e-mail, planification) |
| `dashboard_queries.sql` | Six requêtes SQL pour le tableau de bord |
| `../tools/upload_to_databricks.py` | Envoie les fichiers locaux vers Databricks |
| `../docs/GUIDE_DATABRICKS.md` | Guide pas à pas avec captures à produire |

---

## 4. Comment les fichiers arrivent dans Databricks

Databricks Free Edition ne peut pas lire le Kafka qui tourne sur le PC. La solution est donc de passer par des **fichiers**.

1. La couche temps réel (Spark) ou le générateur d'historique dépose des fichiers **Parquet** dans le dossier local `landing/`.
2. Le script `tools/upload_to_databricks.py` les copie dans le **Volume** Unity Catalog `raw_landing`.
3. Le notebook 01 les lit depuis ce volume.

### Que fait le script d'envoi, étape par étape ?

1. **Il lit sa configuration** dans `tools/databricks.env` : adresse du workspace, jeton d'accès et nom du catalogue. Il s'arrête avec un message clair si l'un manque ou si le catalogue contient encore `XX`.
2. **Il se connecte à Databricks** avec le SDK officiel et le jeton.
3. **Il dresse la liste des fichiers à envoyer** : tout ce qui se trouve dans `landing/` (sauf les fichiers cachés, ceux qui commencent par `_` et les `.crc`) et les trois CSV de `data/ref/`.
4. **Il envoie seulement ce qui est nouveau.** Il tient un petit carnet (`landing/.uploaded.json`) qui retient, pour chaque fichier déjà envoyé, sa taille. Un fichier de même taille n'est pas renvoyé. On peut donc relancer le script sans risque.
5. **Il garde la même arborescence** dans le volume (`kafka/topic=temperature/…`, `ref/…`).
6. **Il sauvegarde sa progression** tous les 20 fichiers, puis affiche un bilan (`N envoyés, M déjà à jour`).

```
python tools/upload_to_databricks.py
```

Si le script ne fonctionne pas, on peut déposer les fichiers à la main : *Catalog > bronze > raw_landing > Upload to this volume*, en conservant les sous-dossiers.

### Générer l'historique

Pour obtenir assez de données (au moins 1 000 lignes de faits), on génère un historique avec le même modèle de simulation que le direct :

```
docker compose run --rm --no-deps producers python generate_history.py --days 3
```

Par défaut : une mesure toutes les 30 secondes, par camion, sur 3 jours. Cela produit environ 34 000 mesures brutes, soit environ 17 000 lignes dans la table de faits (une ligne par camion et par minute).

---

## 5. Unity Catalog (notebook 00)

Nommage imposé : minuscules, chiffres et `_` uniquement.

```
tp_decisionnel_dbx_Groupe_02            ← catalogue (XX = numéro de groupe)
├── bronze
│   └── raw_landing                     ← volume (fichiers sources)
├── silver
└── gold
```

Le notebook vérifie aussi que le nom du catalogue respecte la règle de nommage. Un **SQL Warehouse** dédié aux requêtes décisionnelles est démarré séparément dans l'interface.

---

## 6. Bronze : ingestion (notebook 01)

**Outil choisi : Auto Loader** (`cloudFiles`). Il lit seulement les **nouveaux fichiers** à chaque exécution, grâce à un point de reprise (checkpoint). Avec `trigger(availableNow=True)`, il traite tout ce qui est arrivé puis s'arrête, ce qui convient à un workflow quotidien. Si Auto Loader n'est pas disponible sur le calcul, le widget `use_autoloader = false` relit tout (idempotent).

| Table Bronze | Origine |
|---|---|
| `sensor_raw` | Capteurs (source principale) |
| `weather_raw` | API Open-Meteo |
| `gps_raw` | GPS |
| `alert_raw` | Alertes de la couche temps réel |
| `ref_products`, `ref_vehicles`, `ref_shipments` | CSV de référence |
| `date_raw` | Calendrier 2026-2027 généré, avec `date_key` volontairement en **texte** `yyyyMMdd` |

### Les 3 colonnes techniques (obligatoires)

| Colonne | Contenu |
|---|---|
| `_ingestion_date` | Date et heure de l'ingestion |
| `_source_file` / `_source_api` | Fichier d'origine, et nom de l'API (`open-meteo`, `osrm`) quand il y en a une |
| `_batch_id` | Identifiant de l'exécution (le numéro de run du workflow) |

Elles permettent de savoir **d'où vient chaque ligne et quand elle est arrivée**.

---

## 7. Silver : nettoyage et enrichissement (notebook 02)

Silver est **reconstruit en entier** à chaque exécution depuis Bronze : relancer le notebook donne le même résultat.

### Transformations obligatoires

| Exigence | Ce qui est fait |
|---|---|
| **DateKey texte en date** | `date_key` (`20261205`) devient une vraie date (`2026-12-05`), dans `dim_date` et dans `sensor_measurement` |
| **Dédoublonnage** | Sur les clés : (`vehicle_id`, `event_ts`) pour les mesures, (`location`, `event_ts`) pour la météo, (`vehicle_id`, `event_ts`) pour le GPS, `alert_id` (dernière version) pour les alertes |
| **Valeurs manquantes à 0.0** | `wind_speed` (météo) et `speed_kmh` (GPS) |
| **Enrichissement par l'API** | Chaque mesure reçoit la **température extérieure** d'Open-Meteo, pour la ville du camion et l'heure de la mesure |

> **Cas particulier justifié :** une température manquante n'est **pas** remplacée par 0.0, car 0 °C est une vraie mesure (un faux zéro fausserait les alertes). La ligne est donc **rejetée** et conservée à part.

### Correction de la source de mauvaise qualité (capteurs)

| Défaut | Correction |
|---|---|
| Casse (`trk-01`) | Majuscules et suppression des espaces |
| Date invalide | La conversion échoue sans erreur, la ligne est rejetée |
| Température en Fahrenheit | Conversion `(T − 32) × 5 / 9` |
| Température manquante | Ligne rejetée |
| Valeur aberrante (hors de −50 à 80 °C) | Ligne rejetée |
| Porte manquante | Considérée fermée |
| Doublons | Un seul exemplaire gardé |

### Tables Silver

| Table | Contenu |
|---|---|
| `sensor_measurement` | Mesures propres, avec camion, expédition, produit, plage, température extérieure et indicateur hors plage |
| `sensor_rejected` | Lignes écartées, avec le **motif** (`invalid_date`, `temperature_null`, `out_of_bounds`, `vehicle_null`) |
| `weather_observation`, `gps_position`, `alert` | Météo, GPS et alertes nettoyés |
| `product`, `vehicle`, `shipment`, `dim_date` | Référentiels nettoyés |
| `dq_report` | **Rapport de qualité** : lignes brutes, rejetées, doublons supprimés, lignes finales, détail par motif |

La table `dq_report` sert de preuve que la gestion de la qualité fonctionne.

---

## 8. Gold : schéma en étoile (notebook 03)

### Tables

| Type | Table | Contenu |
|---|---|---|
| **Fait central** | `fact_temperature_minute` | 1 ligne = **un camion × une minute** : température moyenne, min, max, nombre de mesures, mesures hors plage, porte ouverte, température extérieure |
| Second fait | `fact_alert` | 1 ligne = une alerte (type, gravité, durée en minutes) |
| Dimension | `dim_vehicle` | Camions |
| Dimension | `dim_product` | Produits et plages de température |
| Dimension | `dim_shipment` | Expéditions |
| Dimension | `dim_date` | Calendrier (avec indicateur de week-end) |
| Dimension | `dim_severity` | Niveaux de gravité : AUCUNE, INFORMATION, AVERTISSEMENT, CRITIQUE |
| Agrégat | `agg_shipment_risk` | Risque par expédition |
| Vue | `v_kpi_vehicle_day` | Indicateurs par camion et par jour |

### Relations

```
                         dim_date
                            │ date_key
 dim_vehicle ── vehicle_id ─┤
 dim_product ── product_id ─┼── fact_temperature_minute
 dim_shipment ─ shipment_id ┘

 dim_vehicle, dim_shipment, dim_date, dim_severity ──▶ fact_alert
```

Le notebook déclare des **clés primaires et étrangères** Unity Catalog. Elles sont informatives (non imposées), mais visibles dans *Catalog Explorer > Relationships* et reconnues par Power BI.

### Risque par expédition (`agg_shipment_risk`)

On compare le nombre de minutes hors plage à la **tolérance** du produit :

| % de la tolérance consommée | Niveau |
|---|---|
| plus de 75 % | CRITIQUE |
| de 25 % à 75 % | AVERTISSEMENT |
| moins de 25 % mais au moins une minute hors plage | INFORMATION |
| aucune minute hors plage | NORMAL |

### Optimisation

- `OPTIMIZE … ZORDER BY` sur les tables de faits (regroupement des données par camion et par minute) ;
- `ANALYZE TABLE` pour fournir des statistiques à l'optimiseur ;
- un contrôle qui vérifie que le fait contient **au moins 1 000 lignes**.

---

## 9. Orchestration : Databricks Workflows

| Paramètre | Valeur |
|---|---|
| Nom | `Workflow_SmartFoodChain_ETL_Groupe_02` |
| Tâche 1 | `Ingestion_Bronze` (notebook 01) |
| Tâche 2 | `Transformation_Silver` (notebook 02), après la tâche 1 |
| Tâche 3 | `Aggregation_Gold` (notebook 03), après la tâche 2 |
| Planification | Tous les jours à **00:00 UTC** (`0 0 0 * * ?`) |
| Alerte | **E-mail en cas d'échec** d'une tâche |
| Paramètre | `catalog` (nom du catalogue), transmis aux trois notebooks |

Chaque tâche ne démarre que si la précédente a réussi. Le numéro d'exécution du workflow devient le `_batch_id` du Bronze.

---

## 10. Restitution : tableau de bord

Outil : **Databricks SQL Dashboards**, alimenté par un SQL Warehouse. Les six requêtes de `dashboard_queries.sql` répondent à :

| Requête | Question | Visualisation conseillée |
|---|---|---|
| Q1 | Quelle est la température moyenne par camion et par jour ? | Courbe |
| Q2 | Quel pourcentage de relevés est hors plage, par camion ? | Barres |
| Q3 | Combien d'alertes par type et par gravité ? | Barres ou camembert |
| Q4 | Quelles expéditions sont les plus à risque ? | Tableau coloré |
| Q5 | Comment la température extérieure (API) se compare-t-elle à la température intérieure ? | Courbes |
| Q6 | Quelle est la durée moyenne des alertes par type ? | Barres |

---

## 11. Exécution pas à pas

1. **Préparer l'accès** : créer un jeton Databricks, remplir `tools/databricks.env`, installer `pip install -r tools/requirements.txt`.
2. **Importer** les 4 notebooks dans le workspace.
3. **Lancer le notebook 00** (catalogue, schémas, volume) et **démarrer le SQL Warehouse**.
4. **Générer l'historique** et **envoyer les fichiers** (section 4).
5. **Lancer les notebooks 01, 02, 03** dans l'ordre, avec le widget `catalog` renseigné.
6. **Créer le workflow** (section 9) et cliquer sur *Run now*.
7. **Créer le dashboard** à partir des requêtes (section 10).

### Contrôles rapides

```sql
SELECT * FROM <catalogue>.silver.dq_report;                       -- qualité des données
SELECT COUNT(*) FROM <catalogue>.gold.fact_temperature_minute;    -- au moins 1 000
SELECT * FROM <catalogue>.gold.agg_shipment_risk;                 -- risque par expédition
```

---

## 12. Conformité avec l'énoncé

| Exigence | Réponse |
|---|---|
| Databricks pour le stockage et la transformation | Delta Lake, notebooks PySpark |
| Catalogue `tp_decisionnel_dbx_Groupe_02`, schémas `bronze`, `silver`, `gold` | Notebook 00 |
| Volume `raw_landing` dans `bronze` | Notebook 00 |
| SQL Warehouse dédié | Démarré dans l'interface |
| 1 fait de plus de 1 000 lignes et 2 dimensions | 2 faits et 5 dimensions |
| 2 sources différentes (principale et complémentaire) | Capteurs, API Open-Meteo, CSV (et GPS) |
| Source avec problèmes de qualité | Capteurs : doublons, casse, dates invalides, nulls, °F |
| Bronze : tables Delta et 3 colonnes techniques | Notebook 01 |
| Silver : DateKey, dédoublonnage, nulls à 0.0, enrichissement | Notebook 02 |
| Gold : dimensions, fait et relations | Notebook 03 |
| Orchestration en 3 tâches, e-mail en cas d'échec, 00:00 UTC | `workflow_job.json` |
| Restitution analytique | Dashboard Databricks SQL |

---

## 13. Limites et remarques

- **Compte Free Edition** : calcul serverless uniquement, un seul SQL Warehouse et accès internet sortant limité. C'est pourquoi les appels aux API se font en local et que Databricks ingère des **fichiers**.
- **Envoi des fichiers non automatique par défaut** : le workflow lit ce qui est déjà dans le volume. Les nouvelles données doivent être envoyées avant l'exécution (le script d'envoi peut être planifié sur le PC).
- **Températures manquantes** rejetées plutôt que mises à 0.0 (voir section 7).
- **Relations informatives** : les clés étrangères documentent le modèle mais ne sont pas contrôlées par Databricks.

---

## Glossaire

| Terme | Signification |
|---|---|
| **Medallion** | Organisation des données en trois niveaux de qualité : Bronze, Silver, Gold |
| **Delta Lake** | Format de table fiable (transactions, historique) utilisé par Databricks |
| **Unity Catalog** | Système de gouvernance : catalogues, schémas, tables, volumes |
| **Volume** | Espace de stockage de fichiers dans Unity Catalog |
| **Auto Loader** | Outil qui lit uniquement les nouveaux fichiers d'un dossier |
| **Schéma en étoile** | Un fait central entouré de dimensions |
| **Fait / dimension** | Le fait contient les mesures chiffrées ; les dimensions décrivent le contexte (qui, quoi, quand) |
| **Workflow (DAG)** | Enchaînement automatique de tâches avec dépendances |
