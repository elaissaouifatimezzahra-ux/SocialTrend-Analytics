# SocialTrend Analytics

Projet académique d’ingénierie Big Data pour analyser les tendances des réseaux sociaux en temps quasi réel à partir de publications réelles de Bluesky Jetstream.

## État du projet

**Phase 0 validée**, commit `236f44f`. La **phase 1 est validée sur les plans documentaire et architectural** ; ses réserves restent à traiter par composant. Le **4 décembre 2026, les 18 critères techniques de la mission 2.1 HDFS A sont PASS** : persistance et absence de reformatage vérifiées, JVM arrêtées proprement et reprises, interface disponible sur [localhost:19870](http://localhost:19870) via le proxy Nginx optionnel. Les trois services sont healthy au dernier contrôle ; les démons restent sur le réseau interne. Seuils conservés : **1,875 Gio pour HDFS seul, 1,9375 Gio avec administration**. L’image Hadoop et les volumes sont conservés. Les réserves OS/JAR, les alertes de paquets du proxy et l’incident Docker intermédiaire sont explicités dans [les résultats et limites](docs/hdfs-setup.md).

La tâche **2.2 Kafka** a obtenu **22/22 critères techniques PASS** ; voir [configuration et réserves](docs/kafka-setup.md). La tâche **2.3 Spark obtient 27/27 critères techniques PASS le 5 décembre**, les 17 preuves antérieures étant conservées : Parquet HDFS, Streaming Kafka avec reprise et UI complète validés **séquentiellement**. L’image existante est réutilisée et la garde disque historique est de nouveau satisfaite sans réinitialisation. L’essai simultané Spark/HDFS/Kafka reste **NON EXÉCUTÉ**, refusé sous le seuil de 4,4375 Gio. HDFS, son proxy et Kafka sont repris ; Spark/proxy UI arrêtés après démonstration. Voir [les preuves, réserves de sécurité et commandes](docs/spark-setup.md). Cette validation de la tâche 2.3 ne clôt pas la phase 2 ; collecte, pipelines métier, modèles, API et dashboard restent non implémentés.

La tâche **2.4 MongoDB est clôturée : 26/26 critères PASS** en standalone, dont la consultation Compass confirmée manuellement par l’utilisateur, sans test graphique automatisé. Les 25 preuves techniques précédentes sont conservées. L’extension exceptionnelle du budget MongoDB à **3 Gio**, garde prudente **2,9 Gio**, est vérifiée avec la baseline historique inchangée ; l’origine de la variation globale disque reste non déterminée. Aucun budget des autres composants n’est modifié. Le test Spark–MongoDB est reporté à la tâche 2.5, sous réserve de qualification de sécurité du connecteur. Voir [le guide MongoDB et ses réserves](docs/mongodb-setup.md).

La tâche **2.5 est clôturée sur le plan fonctionnel local par groupes : 29 critères PASS, 1 NON EXÉCUTÉ**. Kafka a persisté les six événements ; Spark/HDFS ont validé **6 reçus, 5 uniques, 1 doublon**, Parquet et reprise du checkpoint HDFS ; le groupe HDFS/Spark/MongoDB a validé **AI=2, Morocco=2, Football=1**, avec trois documents après replay des upserts. **La simultanéité complète des quatre technologies reste non démontrée.** Les 93 critères individuels, cinq PASS antérieurs et 17 tests préparatoires sont conservés ; **28 tests d’intégration/préparation PASS** au total. MongoDB utilise exceptionnellement 1 024 Mio pour les groupes ; budget disque d’intégration porté à 4 Gio sur autorisation, baselines inchangées. Profil normal conservé, tous les services actuellement arrêtés, aucun téléchargement/rebuild ni réserve de sécurité levée. Les essais lite refusés restent archivés. Voir [les preuves, les 30 critères et la démonstration PowerShell/Compass](docs/integration-setup.md). Le pipeline métier et la phase 3 ne sont pas commencés.

**Première version métier phases 3–5 réalisée et vérifiée localement par groupes, le 5 décembre 2026 :** run `bluesky-20261205-b`, **1 000 événements réels Kafka confirmés puis relus après redémarrage en 78,77 s** (959 créations, une modification, 40 suppressions). **1 000 lignes Bronze, 958 Silver, 554 hashtags distincts**, six datasets Gold et **1 115 documents MongoDB** cohérents après deux passes d’upserts. Reprise du checkpoint HDFS avec mêmes offsets et identifiant, aucune nouvelle entrée ; rétention vérifiée sur quatre snapshots, aucun expiré. La validation croisée des preuves est PASS ; les erreurs intermédiaires restent archivées. Aucune simultanéité des quatre technologies revendiquée.

**27 tests métier et 19 tests ciblés de non-régression PASS via unittest** ; Pytest n’est pas installé sur l’hôte et n’a pas été installé hors autorisation. Dépendances limitées aux deux clients autorisés, images et profil normal conservés. Exceptions disque expressément autorisées : Spark **4 Gio/garde3,9**, MongoDB **5 Gio/garde4,9** pour les commandes métier explicites ; baselines, réserve de 12 Gio et gardes mémoire intactes. Les réserves de sécurité, d’expiration physique et de reprise après crash demeurent ; pas de transaction atomique globale. Voir [collecte](docs/collector-setup.md), [Streaming et incidents](docs/streaming-pipeline.md), [Batch et démonstration](docs/batch-analytics.md), [contrats](docs/data-contracts.md). **API, frontend et NLP ne sont pas commencés.**

Les mentions d’absence de collecte ou de phases suivantes dans les comptes rendus des phases 0–2 ci-dessus décrivent leur état historique, complété par ce bilan métier.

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
| `infrastructure/` | Configuration Docker Compose HDFS A et futurs composants autorisés |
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

Travailler dans le périmètre autorisé : phases 3, 4 et 5, par groupes qualifiés et sous les gardes existantes. Les phases NLP/API/frontend restent hors périmètre. Aucun commit ni push automatique.
