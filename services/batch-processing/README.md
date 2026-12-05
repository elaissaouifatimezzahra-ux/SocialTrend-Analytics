# Batch processing

Implémentation métier partagée dans `../socialtrend/spark_job.py` et méthode explicable dans `../socialtrend/analytics.py`. Modes `batch` et `publish` de `../stream-processing/pipeline.py` : statistiques UTC, Parquet Gold, publication PyMongo bornée et contrôle d’idempotence.

Voir [méthode, commandes et statut réel](../../docs/batch-analytics.md). Aucun sentiment ou thème inventé ; un historique insuffisant est explicitement signalé. La référence Python de validation ne doit pas être présentée comme un calcul Spark validé.
