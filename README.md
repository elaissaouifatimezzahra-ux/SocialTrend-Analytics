# SocialTrend Analytics

Projet académique d’ingénierie Big Data pour analyser les tendances des réseaux sociaux en temps quasi réel à partir de publications réelles de Bluesky Jetstream.

## État du projet

**Phase 0 validée**, commit `236f44f`. La **phase 1 de compatibilité et dimensionnement est validée sur les plans documentaire et architectural**. Les versions étudiées sont retenues comme références initiales, sous réserve des tests d’intégration et de la qualification de sécurité de chaque composant. Toutes les réserves identifiées restent ouvertes ; les problèmes bloquants devront être traités avant le démarrage du composant concerné. Aucun collecteur, pipeline, modèle, service API, dashboard ou environnement Docker n’est implémenté ni testé. Aucun démarrage n’est disponible à ce stade.

## Objectifs

- Collecter des publications réelles et les ingérer avec Kafka.
- Stocker les données dans HDFS au format Parquet.
- Nettoyer et dédupliquer les données en Batch et en Streaming avec Spark.
- Détecter les tendances, hashtags populaires et pics de popularité.
- Analyser les sentiments et classifier les thèmes.
- Produire des alertes, un dashboard interactif et des rapports.
- Observer les traitements et l’infrastructure avec Prometheus et Grafana.

## Architecture prévisionnelle

```text
Bluesky Jetstream -> Collector -> Kafka -> Spark Structured Streaming
                                              |            |
                                              v            v
                                         HDFS / Parquet   MongoDB
                                              |            ^
                                              v            |
                                         Spark Batch ------+
                                              |
                                         NLP (à intégrer)

MongoDB -> FastAPI -> React / TypeScript / Vite / ECharts
Services et infrastructure -> Prometheus -> Grafana
```

L’intégration NLP, les contrats de données et les chemins précis d’écriture seront validés avant implémentation. Les rapports et alertes seront exposés via l’API selon des modalités à définir ; aucun envoi externe n’est prévu à ce stade.

## Technologies validées

| Domaine | Technologies |
| --- | --- |
| Langage des services et traitements | Python 3.11 |
| Ingestion | Apache Kafka, Bluesky Jetstream |
| Stockage analytique | Apache Hadoop HDFS 3.4.3, Apache Parquet |
| Traitements | Apache Spark, PySpark, Spark Structured Streaming |
| Apprentissage et NLP | Spark MLlib, Hugging Face Transformers |
| Stockage de consultation | MongoDB 8 |
| API | FastAPI |
| Interface | React, TypeScript, Vite, Apache ECharts |
| Exécution locale | Docker Compose, Windows 11 avec WSL 2 |
| Supervision | Prometheus, Grafana |
| Qualité et CI | Pytest, GitHub Actions |

Les versions exactes de [la matrice de compatibilité](docs/compatibility-matrix.md) sont retenues comme références initiales, sans modification de leurs valeurs ni levée des réserves. Aucun remplacement de technologie validée n’est autorisé sans accord ; les dépendances transitives devront être verrouillées et testées lors d’une phase ultérieure autorisée.

## Contraintes de conception

La machine dispose d’un Intel Core i7-13650HX (14 cœurs, 20 threads), de 16 Go de RAM, de 7,61 Go alloués à Docker et d’environ 31 Go de disque libre au cadrage. Les images `apache/hadoop:3.4.3` et `mongo:8` sont signalées comme déjà disponibles ; leur présence et leur fonctionnement n’ont pas été vérifiés lors de cette initialisation.

Le [diagnostic finalisé du 30 novembre 2026](docs/infrastructure-sizing.md) relève **34,361 Gio de disque libre**, **1,367 Gio de RAM physique libre** et **7,611 Gio de mémoire totale Docker**. Docker Desktop est actif et les anciens conteneurs, images, volumes et réseaux ont été inventoriés sans modification. Un écart persiste entre les compteurs de `docker info` et les états `ps`/`inspect` ; les chiffres du cadrage ci-dessus sont historiques.

Le développement privilégiera un débit borné, des rétentions limitées et des scénarios d’exécution par phases. Les deux topologies sont retenues : **A pour le développement quotidien**, **B pour la démonstration avec deux DataNodes/deux workers Spark, sous condition de ressources disponibles**. Les ressources mesurées ne permettent pas encore de valider leur démarrage, et l’audit de dépendances conserve des réserves de sécurité. Faire fonctionner simultanément toute la plateforme n’est pas un critère acquis. Aucun ancien conteneur, volume ou jeu de données d’un autre projet ne doit être modifié ou supprimé.

## Organisation

| Chemin | Responsabilité |
| --- | --- |
| `docs/` | Architecture, roadmap, décisions et gouvernance |
| `infrastructure/` | Futurs fichiers Docker Compose et configurations de services |
| `services/collector/` | Collecte Bluesky Jetstream et publication Kafka |
| `services/stream-processing/` | Traitements Spark Structured Streaming |
| `services/batch-processing/` | Traitements Spark Batch et reporting |
| `services/nlp/` | Sentiment et classification thématique |
| `services/api/` | API FastAPI de consultation |
| `frontend/` | Dashboard React et visualisations ECharts |
| `monitoring/` | Métriques, Prometheus et Grafana |
| `scripts/` | Futurs outils de développement et d’exploitation |
| `tests/` | Futurs tests automatisés |
| `data/` | Emplacement local de données, exclues de Git |

## Documentation et méthode

- [Instructions permanentes](AGENTS.md)
- [Architecture technique](docs/architecture.md)
- [Roadmap et critères de validation](docs/roadmap.md)
- [Décisions techniques](docs/technical-decisions.md)
- [Gouvernance des données](docs/data-governance.md)
- [Matrice de compatibilité et sources](docs/compatibility-matrix.md)
- [Diagnostic et dimensionnement des deux topologies](docs/infrastructure-sizing.md)
- [Plan réseau, volumes et rétentions](docs/network-and-storage.md)

`.env.example` contient uniquement des exemples fictifs, sans effet tant qu’aucun composant ne les lit. Ne jamais y placer de vrais identifiants. Les fichiers `.env` locaux sont ignorés par Git ; cette protection ne remplace pas une vérification avant publication.

Travailler tâche par tâche. La validation documentaire et architecturale de la phase 1 n’autorise pas l’implémentation : attendre une autorisation explicite de la phase 2. Aucun commit ni push automatique.
