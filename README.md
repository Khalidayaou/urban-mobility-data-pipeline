# urban-mobility-data-pipeline

# Urban Mobility Data Pipeline (End-to-End)

Pipeline Data Engineering local, modulaire et entièrement automatisé pour l'ingestion, le stockage, la transformation et la visualisation des données de mobilité urbaine **NYC CitiBike**.

## Architecture du Pipeline

```text
[NYC CitiBike S3]
       │  (1. Kestra Python Extract)
       ▼
[Local Data Lake (CSV)]
       │  (2. dltHub Chunked Ingestion)
       ▼
[PostgreSQL DW - Schema: raw_citibike]
       │  (3. dbt Staging & Marts + Data Quality Tests)
       ▼
[PostgreSQL Analytics - Schemas: analytics_staging / analytics_analytics]
       │  (4. BI Visualization)
       ▼
[Streamlit Interactive Dashboard]


Stack Technique
Orchestration : Kestra (Docker) — workflow maître paramétrable (year, month)

Ingestion (EL) : dltHub (Data Load Tool) + pandas (chargement par lots de 100k lignes)

Data Warehouse : PostgreSQL 15 (Docker)

Transformation & Qualité (T) : dbt-postgres (modèles Staging/Marts + tests unique et not_null)

Visualisation BI : Streamlit & Plotly

Structure du Projet:

urban-mobility-data-pipeline/
├── 01-infrastructure/      # Configuration Docker PostgreSQL
├── 02-orchestration/       # Docker Compose Kestra & workflows YAML (urban_mobility_e2e.yml)
├── 03-ingestion/           # Pipeline d'ingestion dltHub (load_citibike_to_postgres.py)
├── 04-transformation/      # Projet dbt (models/staging, models/marts, sources & tests)
├── 05-dashboard/           # Application BI interactive Streamlit (app.py)
└── data-lake/              # Zone d'atterrissage locale des fichiers bruts (ignorée par Git)


Démarrage Rapide
Démarrer l'infrastructure (PostgreSQL & Kestra) :

Bash
docker compose -f 01-infrastructure/docker-compose.yml up -d
docker compose -f 02-orchestration/docker-compose.yml up -d
Exécuter le pipeline de bout en bout dans Kestra :

Ouvrir http://localhost:8080

Sélectionner le flow urban_mobility.urban_mobility_e2e

Cliquer sur Execute en choisissant year (ex. 2024) et month (ex. 01)

Lancer le dashboard analytique Streamlit :

Bash
streamlit run 05-dashboard/app.py
Accessible sur http://localhost:8501

Lance ton Dashboard Streamlit (http://localhost:8501) :
& "$env:USERPROFILE\anaconda3\envs\mobility-env\Scripts\streamlit.exe" run 05-dashboard/app.py
