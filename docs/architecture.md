# Architecture technique prévisionnelle

## Statut et périmètre

**Complément réalisé au 6 décembre 2026 :** les descriptions au futur ci-dessous conservent la cible initiale. Les phases 3–6 fonctionnent réellement par groupes : Jetstream/Kafka, Spark Streaming/HDFS, Batch/Gold, inférence CPU hors ligne séparée, MLlib seul puis enrichissement HDFS et publication PyMongo/MongoDB. Les neuf nouveaux agrégats NLP portent le total du run à 1 124 documents MongoDB. L’API FastAPI reader et le dashboard React/ECharts consultent ces snapshots, sans déclencher les calculs. [Résultats NLP](nlp-setup.md), [architecture web, contrôles et routes](web-setup.md). Prometheus/Grafana et toute nouvelle CI/CD sont explicitement retirés du périmètre final ; la page Pipeline expose seulement la qualité métier.

Ce document décrit une cible, sans service implémenté ou démarré. La phase 0 est validée ; la phase 1 fournit des versions, ports et budgets proposés dans les documents spécialisés liés ci-dessous, sans validation d’exécution. Les schémas, débits et latences doivent encore être contractualisés et mesurés. « Temps quasi réel » est un objectif ; aucun engagement chiffré n’est encore établi.

## Flux de données

1. Le collecteur Python se connectera à une source Bluesky Jetstream réelle. Il appliquera une sélection bornée du flux et publiera les événements retenus dans Kafka. Les modalités de reconnexion, de reprise et de limitation seront étudiées avec le protocole réel.
2. Kafka découplera la collecte et le traitement. Topics, partitions, rétention, quotas et format d’enveloppe seront définis avant développement du pipeline.
3. Spark Structured Streaming lira Kafka, validera les événements, séparera les rejets, nettoiera et dédupliquera les publications selon un identifiant stable et une politique temporelle explicite.
4. Les données nécessaires à la recherche seront écrites dans HDFS sous forme de Parquet. La zone dite brute contiendra uniquement les champs autorisés par la gouvernance ; elle ne sera pas une copie exhaustive du flux public.
5. Une zone nettoyée alimentera les traitements Batch et, selon le contrat retenu, les agrégations Streaming : hashtags, thèmes, sentiments, tendances et détection de pics.
6. Les modules NLP intégreront Hugging Face Transformers pour les inférences et Spark MLlib pour les traitements d’apprentissage adaptés aux données distribuées. La répartition exacte sera validée par des évaluations de qualité et de consommation.
7. MongoDB recevra les agrégats et résultats nécessaires à la consultation. Des clés stables et des écritures idempotentes seront étudiées pour limiter les doublons lors des reprises.
8. FastAPI exposera les résultats, rapports et alertes au dashboard React / TypeScript / Vite, avec des graphiques Apache ECharts.
9. Prometheus collectera les métriques disponibles via une instrumentation ou des exporteurs à sélectionner. Grafana affichera la santé et les performances. Aucun exporteur n’est encore configuré.

## Responsabilités et contrats à définir

| Frontière | Contrat attendu avant implémentation |
| --- | --- |
| Jetstream → collecteur | Types d’événements, langues, filtrage, reprise, suppressions et limites de la source |
| Collecteur → Kafka | Version du schéma, identifiant, temps source/ingestion, champs autorisés, taille maximale |
| Kafka → Spark | Parsing, événements invalides, doublons, événements tardifs, offsets, checkpoint |
| Spark → HDFS | Zones, schémas Parquet, partitions temporelles, compaction, rétention |
| Spark / NLP → MongoDB | Collections, clés d’upsert, fenêtres, version de calcul et de modèle |
| MongoDB → API → UI | Filtres, pagination, fuseaux horaires, fraîcheur, erreurs et droits d’accès |

Les horodatages internes seront exprimés en UTC ; l’affichage pourra les convertir explicitement. La gestion des langues et du contenu multilingue fera partie du contrat NLP.

## Stockage et traitements

- **HDFS / Parquet** : historique analytique minimal, zones brute minimisée, nettoyée et agrégée ; chemins définitifs à valider.
- **MongoDB** : résultats de consultation ; éviter la duplication systématique des publications brutes.
- **Checkpoints Spark** : état de reprise isolé et persistant, hors Git ; emplacement à déterminer selon le mode d’exécution.
- **Rejets** : conservation limitée, sans copie de contenu personnel dans les logs ; règles de correction ou d’expiration à définir.
- **NLP** : point d’intégration à choisir entre enrichissement Streaming borné et enrichissement Batch différé. Le coût CPU/RAM sera mesuré avant choix.

Le pipeline ne garantit pas encore une livraison exactement une fois de bout en bout. Les reprises, sorties multiples HDFS/MongoDB, doublons et recalculs devront être testés explicitement. Une panne entre deux écritures peut nécessiter une réconciliation Batch.

## Exécution adaptée au poste

La capacité Docker mesurée à 7,611 Gio n’est pas une réservation exclusive. Le [dimensionnement](infrastructure-sizing.md) centralise le diagnostic finalisé du 30 novembre 2026, ses limites et les budgets par conteneur : topologie A avec Spark local et un DataNode ; topologie B conditionnelle avec deux DataNodes et deux workers Spark Standalone. Ces topologies sont acceptées en principe, sans validation de démarrage sur la RAM libre actuelle. Les deux conservent un seul broker Kafka et une seule instance MongoDB, sans haute disponibilité physique.

Les profils de consultation, monitoring et NLP différé, les conditions de simultanéité et les garde-fous sont décrits dans ce même document. Les versions et compatibilités conditionnelles sont centralisées dans [la matrice](compatibility-matrix.md) ; ports, DNS, persistance et rétentions dans [le plan réseau et stockage](network-and-storage.md). Tous ces nouveaux choix restent Proposés. Aucun Compose exécutable n’est créé en phase 1.

Utiliser des ressources Docker propres au projet et des ports sans collision. Ne jamais réutiliser, modifier ou supprimer les ressources d’autres projets. Aucun nettoyage global n’est autorisé.

## Sécurité, alertes et reporting

Privilégier l’accès local, les réseaux internes et la publication minimale des ports. Définir les accès, la gestion des secrets et les métriques avant exposition réseau. Les alertes métier (pics) et les alertes d’infrastructure auront des critères distincts. Seuils, canaux et formats de rapport restent à valider.

Consulter [la gouvernance](data-governance.md), [les décisions](technical-decisions.md) et [la roadmap](roadmap.md) pour les conditions de réalisation.
