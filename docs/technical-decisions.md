# Décisions techniques

## Statuts

**Validé** : contrainte fournie par le cahier des charges. **Proposé** : orientation à confirmer. **À déterminer** : choix non réalisé. Aucune décision ci-dessous ne constitue une preuve d’exécution.

| ID | Statut | Décision | Justification et conséquence |
| --- | --- | --- | --- |
| TD-001 | Validé | Initialiser uniquement la structure et la documentation | Établir une base lisible avant développement ; aucune dépendance ni fonctionnalité à cette étape |
| TD-002 | Validé | Python 3.11, Hadoop HDFS 3.4.3 et MongoDB 8 | Versions imposées ; leur compatibilité avec les autres composants devra être vérifiée |
| TD-003 | Validé | Kafka, Spark/PySpark, Structured Streaming et Parquet | Ingestion découplée, calcul Batch/Streaming et stockage analytique |
| TD-004 | Validé | Bluesky Jetstream pour les publications réelles | Source du projet ; protocole, filtrage, limites et reprise à étudier avant collecte |
| TD-005 | Validé | Spark MLlib et Hugging Face Transformers | Apprentissage distribué et NLP ; rôles exacts, modèles et intégration à déterminer |
| TD-006 | Validé | FastAPI ; React, TypeScript, Vite et ECharts | API et dashboard interactif ; aucun squelette applicatif dans cette phase |
| TD-007 | Validé | Docker Compose ; Prometheus/Grafana ; Pytest/GitHub Actions | Exécution locale, supervision et qualité ; fichiers d’exécution à créer dans les phases autorisées |
| TD-008 | Proposé | Topologie locale minimale et exécution par phases | Respecter 7,61 Go de RAM Docker et environ 31 Go de disque libre ; limites à mesurer, aucune haute disponibilité annoncée |
| TD-009 | Proposé | Zones HDFS brute minimisée, nettoyée et agrégée ; MongoDB pour les résultats | Séparer historique analytique et consultation, limiter les copies de contenu personnel |
| TD-010 | Proposé | Déduplication par identifiant stable, fenêtres temporelles et sorties idempotentes | Rendre les reprises maîtrisables ; pas de garantie exactement une fois avant tests |
| TD-011 | Validé | Documentation principale en français, noms techniques et code en anglais | Cohérence du projet et lisibilité du code |
| TD-012 | Validé | UTF-8, LF par défaut ; CRLF pour `.bat` et `.cmd` | Conventions Windows/WSL cohérentes via `.editorconfig` et `.gitattributes` |
| TD-013 | Validé | Données, secrets, caches et poids de modèles hors Git | Dépôt public ; seuls les modèles de configuration fictifs et la documentation sont partageables |
| TD-014 | À déterminer | Versions restantes et matrice de compatibilité | Vérifier officiellement Python/JVM/Spark, connecteurs, images et dépendances avant de les figer |
| TD-015 | À déterminer | Rétentions, quotas, débit et critères de performance | Dépendent des mesures sur le poste et des usages des autres projets |
| TD-016 | À déterminer | NLP en Streaming ou Batch, modèles et licences | Arbitrer latence, mémoire, qualité multilingue et conditions de redistribution |

## Processus de modification

Avant une décision supplémentaire, consulter les fichiers existants et les contraintes de la phase autorisée. Documenter le contexte, les options, la justification, les risques, les preuves de compatibilité et la validation obtenue. Ne pas installer, démarrer ou remplacer une technologie au seul motif qu’elle apparaît dans une proposition.

Les valeurs de `.env.example` sont indicatives : elles ne figent ni le déploiement, ni les ports, ni les paramètres finaux. Les images Hadoop et MongoDB déjà présentes ne sont pas inspectées dans cette phase.
