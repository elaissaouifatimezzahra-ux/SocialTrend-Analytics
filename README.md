# SocialTrend Analytics

Plateforme académique Big Data d’analyse de publications Bluesky : collecte bornée, HDFS/Parquet, Spark, intelligence artificielle et application locale de consultation.

## État du projet

Les phases 0–5 et leurs preuves sont conservées, dernier commit utilisateur `6c69712`. Infrastructure qualifiée par groupes : **122/123 critères**, simultanéité complète non démontrée.

Run réel `bluesky-20261205-b` : **1 000 événements, 958 publications Silver, 554 hashtags distincts**. Phase 6 validée fonctionnellement par groupes : **912 textes analysés, 46 vides ignorés, zéro échec ; 410 neutres, 266 négatifs, 236 positifs**. MLlib TF-IDF/KMeans : cinq groupes exploratoires, 522 publications assignées, 436 non assignées, silhouette faible **0,030783**. Les 958 lignes enrichies et deux Gold sont relus ; persistance après redémarrage HDFS, permissions 700, cohérence et upserts MongoDB vérifiés. **1 124 documents MongoDB**, dont quatre agrégats de sentiment et cinq de sujets. Aucun modèle retéléchargé ni inférence complète répétée. Voir [les preuves NLP](docs/nlp-setup.md).

Phase 7 : API et huit pages React implémentées, TypeScript/build Vite et **49 tests automatisés PASS**. Les résultats réels HTTP/graphique et l’état final des services sont distingués dans [le guide web](docs/web-setup.md). Un build ou un test en mémoire ne suffit pas à prouver le fonctionnement avec MongoDB.

La supervision Prometheus/Grafana, la nouvelle CI/CD et les livrables académiques sont explicitement exclus de cette mission finale. Aucun commit/push automatique.

## Architecture et technologies

```text
Bluesky Jetstream → Kafka → Spark Streaming → HDFS Bronze/Silver
                                  ↓
                         Spark Batch → Gold Parquet
Silver → transfert privé → Transformers CPU hors ligne → Spark MLlib
                                  ↓
                       Silver enrichi + Gold NLP
                                  ↓
                    Publication PyMongo par groupes
                                  ↓
               MongoDB reader → FastAPI → React / ECharts
```

Python 3.11, Hadoop HDFS 3.4.3, Kafka KRaft 4.3.2, Spark/PySpark 3.5.10, Scala 2.12, MongoDB 8.0.38, Transformers/PyTorch CPU existants, FastAPI 0.165.0, React 19.3.1, TypeScript 7.0.2, Vite 8.4.0, ECharts 6.1.0, Docker Compose. [Versions, digests et réserves](docs/compatibility-matrix.md), [décisions](docs/technical-decisions.md). Aucun fonctionnement continu simultané ni haute disponibilité revendiqué.

## Fonctionnalités

- Collecte réelle bornée, confirmations Kafka, nettoyage, déduplication et checkpoints HDFS.
- Batch : hashtags, périodes UTC, langues, qualité et alertes lorsque l’historique est suffisant.
- Sentiments hors ligne, statuts explicites pour les textes vides/langues inconnues, sujets exploratoires MLlib.
- API MongoDB reader, pagination, sélection de run, filtres temporels sur les buckets, CSV agrégés.
- Huit pages Navy Blue Premium : Overview, Trending Hashtags, Sentiment Analysis, Topic Discovery, Timeline Analytics, Alerts, Reports, Data Quality and Pipeline Statistics.
- Graphiques ECharts, tableaux, filtres, pagination, actualisation, états de chargement, vides et erreurs ; interface responsive.

Aucun texte, identifiant de publication ou secret exposé. Groupes de moins de cinq masqués : le classement public peut contenir peu de hashtags. Aucune tendance émergente fabriquée sur l’échantillon court. Pipeline présente des statistiques métier, pas un monitoring d’infrastructure.

## Prérequis et installation reproductible

Windows 11/WSL 2, Python 3.11, Docker Desktop, images/volumes SocialTrend qualifiés et secrets MongoDB existants. Les dépendances sont déjà installées sur ce poste : **aucune réinstallation pour une démonstration normale**.

```powershell
Set-Location C:\Users\ep\Documents\SocialTrend-Analytics
# Uniquement si reproduction de l’environnement web nécessaire :
python scripts/setup-web.py
$NodeDir=(Resolve-Path infrastructure/runtime/web/node-v24.22.3-win-x64).Path
$env:PATH="$NodeDir;$env:PATH" # session courante seulement
& "$NodeDir/node.exe" "$NodeDir/node_modules/npm/bin/npm-cli.js" --prefix frontend run build
```

Locks : `services/api/requirements.lock` (versions et SHA-256 PyPI), `frontend/package-lock.json` (intégrités npm). API/Node portable dans le répertoire privé ignoré `infrastructure/runtime/web/`. Maximum cumulé web **1 Gio**, NLP existant inventorié séparément ; baselines et réserve disque de 12 Gio conservées. Aucun changement Windows/WSL ni image reconstruite.

## Démarrage et arrêt

```powershell
.\scripts\start-web.ps1
python scripts/web.py status
Start-Process 'http://localhost:15173'
Start-Process 'http://localhost:18000/docs'
# Après consultation :
.\scripts\stop-web.ps1
```

- Dashboard : **http://localhost:15173**.
- Swagger : **http://localhost:18000/docs** ; schéma `/openapi.json`.
- API : **http://localhost:18000/api/overview** ; santé réelle `/health`.

Exposition uniquement sur 127.0.0.1. MongoDB conserve son relais local 27018. Le démarrage consulte le dernier run publié non expiré, **sans collecte ni inférence**. Admission à froid : **3 072 Mio Windows / 2 112 Mio Docker**, puis contrôles progressifs et surveillance. Aucun traitement SocialTrend concurrent ; ne pas contourner un refus. Le détail des routes et de la sécurité est dans [le guide web](docs/web-setup.md).

## Traitements par groupes

Les résultats actuels sont déjà calculés. Pour une **nouvelle collecte explicitement souhaitée**, utiliser un nouveau run, maximum 1 000 événements / 300 secondes. Arrêter le web avant les calculs ; chaque groupe s’arrête ensuite proprement.

```powershell
.\scripts\stop-web.ps1
$RunId='bluesky-'+(Get-Date -Format 'yyyyMMdd-HHmmss')
.\scripts\socialtrend.ps1 -Action collect -RunId $RunId -Maximum 1000 -Seconds 300
.\scripts\socialtrend.ps1 -Action stream -RunId $RunId
.\scripts\socialtrend.ps1 -Action batch -RunId $RunId
.\scripts\socialtrend.ps1 -Action publish -RunId $RunId
.\scripts\socialtrend.ps1 -Action nlp-export -RunId $RunId
.\scripts\socialtrend.ps1 -Action nlp-infer -RunId $RunId
.\scripts\socialtrend.ps1 -Action nlp-topics -RunId $RunId
.\scripts\socialtrend.ps1 -Action nlp-enrich -RunId $RunId
.\scripts\socialtrend.ps1 -Action nlp-publish -RunId $RunId
.\scripts\socialtrend.ps1 -Action show -RunId $RunId
.\scripts\start-web.ps1
```

Les lanceurs réutilisent la logique qualifiée et les gardes existantes. Corriger une étape échouée avant la suivante. Inférence : 4,5 Gio Windows à froid, services arrêtés ; une preuve complète intègre est réutilisée sans charger le modèle. Les petits corpus peuvent manquer de vocabulaire partagé pour MLlib ; aucun sujet fictif créé. Ce workflow complet sur un nouveau run n’a pas été rejoué par une nouvelle collecte pendant cette mission ; les étapes finales utilisent le run réel conservé.

## Tests et démonstration

```powershell
& infrastructure/runtime/web/venv/Scripts/python.exe -m unittest tests.test_api tests.test_nlp_runtime tests.test_sentiment tests.test_business -v
python -m compileall -q services scripts tests
# Web démarré sous garde :
python tests/verify_web_live.py --run-id bluesky-20261205-b
git status --short --untracked-files=all
git diff --check
```

Tests Python exécutés via unittest ; Pytest n’a pas été installé uniquement pour cette validation. Les fixtures synthétiques sont réservées aux tests, jamais à l’application. [Checklist des huit pages et interactions](docs/web-setup.md#pages-et-démonstration-manuelle).

## Limites et documentation

Le PC de 16 Go impose les groupes de services. Refus mémoire et essais échoués archivés. Silhouette faible, qualité NLP non évaluée sur un corpus humain représentatif, confiance différente de précision, biais multilingues ; licence de redistribution du modèle non qualifiée. Réserves JVM/JAR/OS et connecteur Spark conservées, aucun JAR remplacé. Pas de transaction atomique HDFS/MongoDB ni garantie sur tous les crashs. Expiration physique des nouvelles sorties NLP HDFS à qualifier ; aucun effacement. Swagger UI utilise ses ressources CDN par défaut ; le dashboard est compilé localement.

Guides : [collecte](docs/collector-setup.md), [Streaming](docs/streaming-pipeline.md), [Batch](docs/batch-analytics.md), [NLP](docs/nlp-setup.md), [web](docs/web-setup.md), [contrats](docs/data-contracts.md), [gouvernance](docs/data-governance.md), [ressources](docs/infrastructure-sizing.md), [roadmap](docs/roadmap.md). Les bilans historiques restent dans les guides par composant. Données, modèles, binaires, caches, secrets et preuves privées sont exclus de Git.
