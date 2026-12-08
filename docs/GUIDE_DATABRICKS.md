# Guide Databricks (Data Intelligence Platform)

Compte utilisé : **Databricks Free Edition** (https://www.databricks.com/learn/free-edition). Contraintes à connaître :
calcul *serverless* uniquement, un seul SQL Warehouse (2X-Small), accès internet sortant restreint. C'est pourquoi les appels
API (Open-Meteo, OSRM) sont faits **en local** et que Databricks ingère des fichiers déposés dans un Volume.

## Étape 1 — Compte, jeton, notebooks
1. Créer le compte Free Edition et ouvrir le workspace.
2. Jeton d'accès : avatar > *Settings* > *Developer* > *Access tokens* > *Generate new token*. Copier l'URL du workspace
   (ex. `https://dbc-xxxx.cloud.databricks.com`) et le jeton dans `tools/databricks.env`.
3. Importer les 4 notebooks : *Workspace* > *Create/Import* > sélectionner les fichiers de `databricks/notebooks/*.py`
   (format « source » Databricks reconnu). Placez-les dans un dossier `smartfoodchain`.

## Étape 2 — Partie 1 : Unity Catalog (notebook `00_setup_unity_catalog`)
* Widget `catalog` = `tp_decisionnel_dbx_Groupe_02` (remplacer XX, ex. `_groupe_03`).
* Crée le catalogue, les schémas `bronze`, `silver`, `gold` et le Volume `bronze.raw_landing`.
* Si `CREATE CATALOG` est refusé : créer le catalogue dans l'interface (*Catalog > + > Add a catalog*), relancer.
* **Capture d'écran 1** : arborescence Unity Catalog (Catalog Explorer).

## Étape 3 — SQL Warehouse
*SQL Warehouses* : démarrer le warehouse « Serverless Starter Warehouse » (2X-Small) fourni. **Capture** de son état « Running ».

## Étape 4 — Envoyer les données (depuis Windows)
```powershell
docker compose run --rm --no-deps producers python generate_history.py --days 3   # historique (>= 1 000 lignes de faits)
.\.venv\Scripts\Activate.ps1
python tools\upload_to_databricks.py
```
Ce script copie `landing\kafka\topic=*\*.parquet`, `landing\alerts\...` et `data\ref\*.csv` vers
`/Volumes/<catalogue>/bronze/raw_landing/`. Repli manuel : *Catalog > bronze > raw_landing > Upload to this volume*
(conserver les sous-dossiers `kafka/topic=temperature`, `kafka/topic=weather`, `ref`).

## Étape 5 — Notebooks (ordre 01 → 02 → 03), widget `catalog` à renseigner à chaque fois
| Notebook | Rôle | Exigence couverte |
|---|---|---|
| `01_ingestion_bronze` | Auto Loader → tables Delta Bronze + colonnes `_ingestion_date`, `_source_file`/`_source_api`, `_batch_id` | Partie 2 |
| `02_transformation_silver` | DateKey STRING→DATE, dédoublonnage, nulls→0.0, nettoyage, enrichissement météo, rapport qualité `silver.dq_report` | Partie 3 |
| `03_aggregation_gold` | `fact_temperature_minute` (≥ 1 000 lignes), `fact_alert`, 5 dimensions, `agg_shipment_risk`, vue KPI, `OPTIMIZE` | Partie 4 |

Si Auto Loader pose problème sur votre compute : widget `use_autoloader = false` (relecture complète, idempotente).
Contrôles utiles : `SELECT * FROM <catalogue>.silver.dq_report` et `SELECT count(*) FROM <catalogue>.gold.fact_temperature_minute`.

## Étape 6 — Partie 5 : Workflow
*Jobs & Pipelines* > *Create job* — nom **`Workflow_SmartFoodChain_ETL_Groupe_02`** :
1. Tâche `Ingestion_Bronze` → notebook 01 (paramètres `catalog`, `batch_id = {{job.run_id}}`)
2. Tâche `Transformation_Silver` → notebook 02, *Depends on* `Ingestion_Bronze`
3. Tâche `Aggregation_Gold` → notebook 03, *Depends on* `Transformation_Silver`
4. *Notifications* : e-mail **On failure** (votre adresse).
5. *Schedule* : Cron `0 0 0 * * ?`, fuseau **UTC** (quotidien 00:00 UTC).
Alternative : `databricks/workflow_job.json` (adapter e-mail et chemins) avec l'API Jobs / CLI.
Lancez un *Run now* et faites la **capture du graphe d'exécution** (3 tâches vertes enchaînées).

## Étape 7 — Partie 6 : Dashboard (Databricks SQL Dashboards)
*Dashboards* > *Create* : créer un dataset par requête de `databricks/dashboard_queries.sql` (Q1 à Q6, remplacer le catalogue),
puis des visualisations : courbe (Q1, Q5), barres (Q2, Q6), camembert ou barres (Q3), table colorée (Q4). **Capture du dashboard**.
Pour le schéma en étoile : *Catalog Explorer > gold > fact_temperature_minute > Lineage / Relationships* ou le diagramme du rapport.

## Livrables Databricks
Captures : (1) arborescence Unity Catalog, (2) graphe d'exécution du Workflow, (3) modèle en étoile + dashboard ; + rapport de synthèse.

## Différence de volume « live » vs « historique »
Les mesures live (Spark → `landing/`) et l'historique (`generate_history.py`) ont **le même format** : Bronze, Silver et Gold
les traitent identiquement. Relancez `upload_to_databricks.py` puis le Workflow pour intégrer les nouvelles données live.
