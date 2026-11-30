# Collector

Futur service Python 3.11 de collecte de publications réelles depuis Bluesky Jetstream et de publication dans Kafka. Il devra borner le débit, appliquer la minimisation, gérer reconnexions et erreurs et respecter un contrat de données versionné.

Aucun collecteur ni accès réseau n’est implémenté. Les schémas, filtres et modalités de reprise restent à valider selon [la roadmap](../../docs/roadmap.md).
