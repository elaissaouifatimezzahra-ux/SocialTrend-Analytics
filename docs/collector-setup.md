# Collecte réelle Bluesky — phase 3

Collecteur : `services/socialtrend/collector.py`, appelé par le lanceur gardé `scripts/run-business.ps1`. Résultats réels et incidents consignés en fin de guide après exécution. Les tests unitaires injectent un réseau synthétique et ne sont pas une collecte réelle.

## Source et dépendances qualifiées

Sources officielles consultées le 5 décembre 2026 : [dépôt Jetstream](https://github.com/bluesky-social/jetstream), [protocole et instances v2](https://bsky.network/docs/jetstream/), [release websocket-client 1.9.2](https://github.com/websocket-client/websocket-client/releases/tag/v1.9.2), [release kafka-python 3.0.13](https://github.com/dpkp/kafka-python/releases/tag/3.0.13). Le client Kafka retenu est postérieur au correctif 2.3.2 du [parseur de trames CVE-2026-10142](https://github.com/advisories/GHSA-m3px-q5gj-j9x7).

Versions, SHA-256 et contrôle des avis PyPI sont épinglés dans `scripts/install-collector-dependencies.py`. Les seules roues autorisées, universelles sans extras obligatoires, et leurs installations occupent **3 201 737 octets**, sous 100 Mio. PyMongo n’est pas réinstallé. Aucune image reconstruite. Absence d’avis PyPI ne signifie pas absence de vulnérabilité ; conserver les réserves des composants de phase 2.

Mesure après tests et caches Python locaux : **4 942 293 octets** pour archives + installation, toujours sous 100 Mio. Versions effectives vérifiées dans le runtime Linux : Python **3.11.18**, websocket-client **1.9.2**, kafka-python **3.0.13**.

## Fonctionnement borné

Souscription fixe à l’instance officielle US East, TLS avec validation du certificat et du nom, chemin `/xrpc/network.bsky.jetstream.subscribeEvents`, sous-protocole `xrpc.v1.json`, paramètres `collections=app.bsky.feed.post&kinds=commit`. L’enveloppe v2 contient `payload` ; seuls create/update/delete de cette collection sont acceptés. Le curseur utilisé est le `seq` officiel, inclusif à la reprise. Aucun accès privé, profil ou média n’est demandé.

Limites imposées côté code : **1 000 événements acceptés maximum, 300 secondes de boucle maximum, 20 événements/s maximum**, message Kafka 32 Kio, texte 1 000 caractères, 20 hashtags. Les opérations de fermeture/confirmation ont leurs propres délais ; la durée totale peut légèrement dépasser la fenêtre de réception. Tous les événements valides, suppressions comprises, comptent dans la limite de 1 000. La taille du JSON est vérifiée après réception ; la bibliothèque WebSocket peut avoir déjà alloué la trame distante, risque borné par le conteneur et la surveillance, pas par un filtre réseau avant allocation.

Protection complémentaire du code final : au plus 10 000 trames reçues et 16 Mio cumulés avant arrêt, vérifiés après réception. Ces compteurs supplémentaires ont été ajoutés après la première collecte ; ils sont testés sur fixtures et ne sont pas revendiqués comme mesures réelles de cette collecte.

Une seule confirmation Kafka en attente à la fois, `acks=all`, idempotence producteur activée, compression désactivée et topics non créés automatiquement. Le curseur local est remplacé atomiquement **après** chaque confirmation. Si la confirmation ou son stockage devient incertain, arrêt sans progression du curseur. Un crash après confirmation avant remplacement peut créer un doublon ; la reprise inclusive en crée aussi. Le pipeline déduplique par event_id. Les rejets filtrés ne sont pas envoyés à Kafka et ne contiennent aucun texte dans les logs. La continuité au-delà de la fenêtre de reprise Jetstream n’est pas garantie.

## Minimisation et accès

Contrat [version 1.0](data-contracts.md) : HMAC-SHA256 de l’identité du post et de l’événement avec une clé locale privée ; nettoyage NFKC, liens, mentions, DID, e-mails et numéros plausibles. Aucun DID, rkey, CID, profil ou événement brut complet conservé. Le texte libre reste potentiellement réidentifiable et peut encore contenir des noms/adresses : **pseudonymisation, pas anonymisation**.

Clé, curseur, rapports et données restent dans `data/business/` ou `infrastructure/runtime/`, tous ignorés. La clé stable permet les rapprochements entre exécutions ; sa conservation doit rester privée. Le groupe collecteur utilise l’image Spark existante uniquement comme runtime Python, utilisateur 1000:100, lecture seule hors runtime, plafond 256 Mio / 0,5 CPU, réseau backend + edge pour l’accès sortant TLS. Kafka reste interne, sans publication Windows. Le réseau edge permet techniquement d’autres sorties ; ce n’est pas un pare-feu limitant les destinations. Le programme ne contacte que la destination fixe officielle.

## Commandes PowerShell

```powershell
Set-Location C:\Users\ep\Documents\SocialTrend-Analytics
# Seulement si les deux roues ne sont pas déjà installées et vérifiées :
python scripts/install-collector-dependencies.py
$runId = 'bluesky-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
.\scripts\run-business.ps1 -Group all -RunId $runId -Maximum 1000 -Seconds 300 -SparkDiskBudgetGib 4 -MongoDBDiskBudgetGib 5
```

Chaque groupe s’arrête proprement ; un échec arrête l’enchaînement et conserve ses preuves. Ne pas réutiliser un run de collecte déjà tenté ni supprimer son marqueur pour forcer un retry. Les commandes de reprise des groupes suivants sont dans [le guide Streaming](streaming-pipeline.md).

## Résultat réel du 5 décembre 2026

Run `bluesky-20261205-b` : **1 000 événements reçus, acceptés, confirmés**, aucun rejet, aucune erreur/reconnexion pendant la collecte réussie, **78,770 s**, **12,695 événements/s**. Kafka : départ partition 0 à 3 et partition 1 à 2 ; fin **485 / 520**, soit exactement 1 000 messages supplémentaires. Les 1 000 offsets confirmés ont été relus et validés après redémarrage contrôlé du broker, sans journaliser les textes.

Le premier run `bluesky-20261205-a` a échoué avant production : `buffer_memory` n’est plus accepté par kafka-python 3.x. Correction contre `KafkaProducer.DEFAULT_CONFIG` de l’artefact installé et test automatisé dédié ; ce run et ses logs sont conservés. Le nouveau run ne réutilise pas son marqueur. Les avertissements de dépréciation du sérialiseur callable restent non bloquants ; aucune absence d’erreur générale n’est revendiquée pour les essais refusés.

Autres corrections ciblées : nom interne de session trop long refusé avant tout démarrage, remplacé par un identifiant court distinct du run ; affichage des hashtags Unicode rendu compatible avec la console Windows cp1252 par JSON échappé. Aucun changement du paramétrage Windows. Les contrôles finaux de réception évitent aussi de publier une trame arrivée après la limite de durée ; ce cas est testé avec réseau injecté, sans le présenter comme un incident de la collecte réelle.

Les données incluent **959 create, un update et 40 delete** : ne pas annoncer 1 000 nouveaux posts textuels. La référence Python privée de validation retourne **958 posts actifs, 554 hashtags distincts**. Elle n’est pas un calcul Spark Gold validé. Les dix hashtags et langues de référence restent dans `data/business/bluesky-20261205-b/reference.json`, hors Git.

```powershell
python scripts/show-business.py --run-id bluesky-20261205-b
```

Cette consultation affiche les agrégats privés et le statut réel des groupes, sans démarrer de service ni prétendre à une UI Spark active. Les preuves partielles d’un groupe échoué sont affichées **NON QUALIFIÉES**.

La reconnexion automatique est testée avec réseau injecté et réalisée dans le processus en conservant le curseur. Une reprise complète du processus après crash n’est pas automatisée : le manifeste du run empêche une nouvelle collecte silencieuse et exige une réconciliation des confirmations/limites avant toute décision. Ne pas promettre exactly-once ni réinitialiser compteurs ou curseur pour relancer un run terminé.
