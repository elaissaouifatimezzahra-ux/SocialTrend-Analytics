# Stream processing

`pipeline.py` est l’entrée spark-submit du traitement métier partagé dans `../socialtrend/spark_job.py` : validation stricte, nettoyage, Bronze minimisé, Silver dédupliqué, checkpoint HDFS et contrôle de reprise. Exécution et statut réel dans [le guide Streaming](../../docs/streaming-pipeline.md).

L’existence du code et les tests unitaires ne constituent pas une validation réelle Kafka/Spark/HDFS ; conserver les gardes des groupes qualifiés et distinguer les preuves de phase 2 des nouveaux résultats métier.
