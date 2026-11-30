# Instructions permanentes pour Codex

## Périmètre et méthode

- Travailler tâche par tâche, selon la demande explicitement validée.
- Ne jamais anticiper une tâche non validée. Après l’initialisation, attendre la validation de l’utilisateur avant de commencer une autre tâche.
- Respecter le cahier des charges et consulter le README ainsi que la documentation pertinente avant toute intervention.
- Vérifier les fichiers existants et l’état Git avant toute modification ; préserver le travail de l’utilisateur.
- Éviter les duplications de code ; écrire du code maintenable, modulaire et testé.
- Utiliser l’anglais pour les noms techniques et le code ; rédiger la documentation principale en français.
- Signaler clairement les erreurs, limites, hypothèses et décisions techniques.
- Ne pas présenter une fonctionnalité comme opérationnelle sans test ; distinguer ce qui est prévu, implémenté et vérifié.
- Ne jamais effectuer automatiquement un commit ou un push.

## Technologies à respecter

Python 3.11 ; Apache Kafka ; Apache Hadoop HDFS 3.4.3 ; Apache Spark et PySpark ; Spark Structured Streaming ; Spark MLlib ; Apache Parquet ; MongoDB 8 ; Hugging Face Transformers ; Bluesky Jetstream ; FastAPI ; React, TypeScript et Vite ; Apache ECharts ; Docker Compose ; Prometheus et Grafana ; Pytest ; GitHub Actions.

Ne pas remplacer une technologie validée sans autorisation. Les versions non précisées doivent faire l’objet d’une étude de compatibilité puis être consignées dans `docs/technical-decisions.md` avant adoption. Ne pas inventer de garantie de compatibilité.

## Sécurité et ressources

- Ne jamais publier de secrets ni de données personnelles, même issues de publications publiques. Appliquer `docs/data-governance.md`.
- Ne pas mettre de données collectées, de modèles téléchargés ou de fichiers générés dans Git. Vérifier les nouveaux fichiers non suivis avant tout bilan.
- Ne jamais supprimer des données ou ressources Docker existantes. Ne jamais modifier ou supprimer les anciens conteneurs et volumes des autres projets.
- Ne pas exécuter de nettoyage global Docker (`prune`, suppression globale de conteneurs, volumes ou images).
- Pour les futures configurations, isoler les ressources du projet avec des noms explicites et éviter toute collision avec les autres projets. Toute suppression éventuelle requiert une demande explicite et un périmètre vérifié.
- Concevoir pour Windows 11 avec WSL 2, 16 Go de RAM, 7,61 Go de mémoire Docker et environ 31 Go de disque libre au cadrage. Mesurer les ressources disponibles avant les futurs déploiements.
- Préférer des traitements bornés et des exécutions par phases ; ne pas supposer que tous les services peuvent tourner simultanément.

## Restrictions de l’initialisation

Tant que seule la mission d’initialisation est autorisée : ne pas installer de dépendances, télécharger d’images Docker, démarrer de conteneurs, implémenter de fonctionnalités métier ou créer de données fictives. Ne pas lancer les phases suivantes de la roadmap.

## Validation d’une tâche

Effectuer les vérifications pertinentes au périmètre réellement modifié. Pour l’initialisation : afficher l’arborescence, expliquer les responsabilités des fichiers, vérifier la cohérence des liens et des documents, tester les exclusions Git avec `git check-ignore`, exécuter `git status` et `git diff --check`, et contrôler également les nouveaux fichiers non suivis, que `git diff` ne couvre pas par défaut. Signaler les anomalies et les contrôles non réalisés. Ne pas installer des outils uniquement pour valider la documentation.
