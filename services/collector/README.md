# Collector

Collecteur Python réel implémenté dans `../socialtrend/collector.py`, contrat exécutable partagé et schéma `post-v1.schema.json`. Première collecte Jetstream v2 : 1 000 événements confirmés puis relus dans Kafka après redémarrage, sans contenu brut dans les journaux.

Voir [le guide et les limites](../../docs/collector-setup.md). Données, curseurs, clé HMAC et preuves privées exclus de Git.
