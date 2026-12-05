# Code métier partagé

Contrats, minimisation et parsing (`contracts.py`), collecte réelle (`collector.py`), vérification Kafka privée (`verify_kafka.py`), traitements Spark (`spark_job.py`), méthode de tendance (`analytics.py`), publication PyMongo (`mongo.py`) et expiration strictement bornée (`retention.py`).

Les services utilisent ce package commun pour éviter des validations divergentes et des duplications. Aucun accès réseau à l’import. Les fonctions de collecte et de traitement ne s’exécutent que via les commandes explicites. Voir les guides phases 3–5 dans `docs/`.
