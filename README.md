# Intégration des courses Yellow Taxi et HVFHV (New York, mars 2022 et mars 2025)

Audit et intégration de 46 763 566 courses publiées par la NYC Taxi and Limousine Commission (TLC).

## Exécution

Prérequis : Python 3.13 (testé avec 3.13.5 sous Windows 11, 16 Go de RAM), environ 2 Go d'espace disque.

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python src\run.py
```

`src/run.py` exécute les douze étapes ci-dessous dans l'ordre, deux fois, puis compare toutes les sorties octet par octet. Il s'arrête à la première erreur. `src\run.py 1` fait une seule exécution. Durée mesurée : 249 à 278 s par exécution, hors premier téléchargement. Chaque exécution commence par effacer les sorties précédentes (`data/integrated/` et les CSV générés dans `results/`).

1. `src/download.py` télécharge 4 fichiers Parquet et la table des zones (1,05 Go) dans `data/raw/`, puis vérifie taille, SHA-256, nombre de lignes et colonnes avec `sources.lock.json`. Toute différence arrête le script avec un message.
2. `tests/test_rules.py` vérifie les règles R1 à R14 sur 19 cas construits à la main.
3. `tests/test_quality.py` vérifie les métriques de qualité sur 8 lignes construites à la main.
4. `tests/test_ai.py` vérifie l'estimation des durées sur des courses construites à la main, et que les durées masquées ne servent pas à l'apprentissage.
5. `tests/test_discussion.py` vérifie le comptage des petits groupes sur deux cas construits à la main.
6. `src/audit.py` mesure les défauts sur les données complètes et écrit un CSV par question dans `results/`.
7. `src/transform.py` applique les règles, écrit le modèle en étoile dans `data/integrated/` et s'arrête si un contrôle échoue.
8. `src/quality.py` mesure la qualité avant et après le pipeline.
9. `src/questions.py` répond aux questions Q1 à Q6.
10. `src/official.py` compare le modèle aux indicateurs mensuels de la TLC, conservés dans `reference/`.
11. `src/ai_impute.py` estime les durées Yellow manquantes, mesure l'erreur sur 200 000 durées connues et masquées (graine 42), et écrit les estimations dans une table séparée, `data/integrated/duration_estimates.parquet`.
12. `src/discussion.py` mesure le risque de ré-identification et l'effet d'un échantillon, et écrit la table publiable `data/integrated/public_flows.parquet` (groupes d'au moins 5 courses).

Chaque étape peut aussi être lancée seule, par exemple `.venv\Scripts\python src\questions.py`.

## Outils facultatifs

`src/benchmark.py` compare le modèle stocké à des vues virtuelles, `src/lineage.py` retrace une course jusqu'à sa ligne source.

`spark/compare.py` construit le même modèle avec DuckDB et avec Spark dans le même conteneur, puis compare toutes les lignes. Il demande Docker (testé avec la version 29.1.2, 7,6 Gio de mémoire disponible), une image de 1,55 Go et environ huit minutes. À lancer depuis le dossier du projet, dans PowerShell, une fois les sources téléchargées :

```powershell
docker build -t tlc-spark -f spark/Dockerfile .
docker run --rm -v "${PWD}/data/raw:/data/raw:ro" -v "${PWD}/results:/work/results" tlc-spark
```

La liste exacte des sources, avec leur date de téléchargement, est dans `sources.lock.json`. Les données ne sont pas versionnées.

## Contenu

| Fichier | Rôle |
|---|---|
| `reference/tlc_monthly_indicators.csv` | Quatre lignes du rapport mensuel officiel de la TLC |
| `results/B*.csv` | Mesures, générées par `src/audit.py` |
| `results/C*.csv` | Effet des règles, généré par `src/transform.py` |
| `results/D1*.csv` | Temps de réponse, générés par `src/benchmark.py` |
| `results/E1*` | Journal, durées et comparaison des exécutions, générés par `src/run.py` |
| `results/E3*.csv`, `results/E4*.csv` | Bilan des lignes et qualité avant/après, générés par `src/quality.py` |
| `results/E5*.csv` | Résultats des questions Q1 à Q6, générés par `src/questions.py` |
| `results/E6*.csv` | Écarts avec le rapport officiel, générés par `src/official.py` |
| `results/F*.csv` | Performances et erreurs de l'estimation des durées, générées par `src/ai_impute.py` |
| `results/G1*.csv` | DuckDB et Spark, générés par `spark/compare.py` |
| `results/G2*.csv`, `results/G3*.csv`, `results/G4*.csv` | Vie privée et échantillonnage, générés par `src/discussion.py` |
| `sources.lock.json` | URL, empreintes, effectifs et schémas des sources |
