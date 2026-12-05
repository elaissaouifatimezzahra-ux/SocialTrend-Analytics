# Intégration technique par groupes — tâche 2.5

## Bilan courant

**Validation fonctionnelle locale clôturée par groupes le 5 décembre 2026 : 29 critères PASS, 1 NON EXÉCUTÉ.** La simultanéité des quatre technologies n’a pas été démontrée et reste une réserve explicite. Aucun pipeline métier, collecteur, modèle, API ou frontend n’est commencé.

Les **93 critères individuels**, les cinq PASS d’intégration antérieurs et les **17 tests préparatoires** restent conservés. Le guide antérieur et ses échecs sont archivés intégralement dans [integration-history.md](integration-history.md) ; le [profil lite initial](integration-lite-proposal.md) à MongoDB 640 Mio reste historiquement non qualifié. Cette validation par groupes n’efface pas ces essais.

Identifiant commun : **`groups-20261205-b`**. Le producteur n’a publié qu’une fois les six événements techniques autorisés, dans `socialtrend.test.integration25`, jamais dans `socialtrend.raw.posts`. Tous les services et conteneurs utilisés sont maintenant arrêtés et conservés, y compris les instances normales MongoDB/relais. Le profil normal est intact ; seule la gestion des signaux du relais existant a été corrigée pour son arrêt gracieux.

## Architecture effectivement exécutée

```text
A : producteur technique -> Kafka -> consommation, redémarrage et relecture
B : Kafka -> Spark local[1] -> HDFS Parquet + checkpoint HDFS -> reprise
C : HDFS Parquet -> Spark local[1] -> PyMongo -> MongoDB -> relecture et replay
```

Kafka est arrêté avant le groupe C. Dans B, Kafka/Spark/HDFS fonctionnent ensemble ; dans C, HDFS/Spark/MongoDB fonctionnent ensemble. Les quatre technologies ne sont jamais présentées comme simultanément validées.

Images existantes inchangées : Hadoop 3.4.3 / Temurin 11.0.33.1+1 ; Kafka 4.3.2 ; Spark/PySpark 3.5.10 / Python 3.11.18 / Scala 2.12.18 / Temurin 17.0.21.1+2 ; MongoDB 8.0.38. Chaque image est inspectée et confrontée à son identifiant épinglé avant démarrage, sans pull ni reconstruction. Certains anciens tags locaux n’étaient plus résolus ; les références des groupes utilisent alors `repo@sha256` du **même artefact local**, sans retaguer les anciennes images.

PyMongo **4.20.2** et dnspython **2.9.2** sont réutilisés depuis le répertoire privé déjà installé et monté en lecture seule. Les deux empreintes restent conformes ; roues + extraction **6 374 063 octets**, sous les **32 Mio autorisés**. Aucun connecteur Java MongoDB n’est installé. La qualification initiale et les sources officielles restent dans l’historique ; aucune étude générale n’est recommencée.

## Budgets et admission

| Phase | Plafonds RAM des conteneurs | Total | Admission Windows et Docker |
| --- | --- | ---: | ---: |
| MongoDB seul | MongoDB 1 024 Mio | 1 024 Mio | **2 Gio** |
| A | Kafka normal validé 768 Mio | 768 Mio | **1,75 Gio** |
| B | NameNode 512, DataNode 384, Kafka 768, Spark 1 024 Mio | 2 688 Mio | **3,625 Gio** |
| C | NameNode 512, DataNode 256, MongoDB 1 024, Spark 1 024 Mio | 2 816 Mio | **3,75 Gio** |

Ces valeurs sont des plafonds complets, pas les seuls heaps. La marge système reste **1 Gio**. Trois mesures stables sur au moins 15 secondes sont nécessaires ; attente bornée sans action sur Windows/WSL. Après admission froide, la garde contrôle les plafonds restant à lancer sans réclamer de nouveau tout le budget déjà engagé. Les métriques anciennes ne sont pas soustraites arbitrairement de la RAM Windows.

Le NameNode réduit à 384 Mio a franchi 85 % lors d’un nouvel essai ; les groupes utilisent son budget normal déjà validé de **512 Mio / heap 256 Mio**. B réutilise le DataNode normal **384 Mio / heap 192 Mio**. C, uniquement en lecture, réutilise le DataNode lite **256 Mio / heap 128 Mio**, qualifié pendant ce groupe. Kafka conserve les limites normales **768 Mio / heap 384 Mio / direct 128 Mio** pour ses CLI et healthchecks. Spark conserve **1 024 Mio / heap configuré 512 Mio / direct 64 Mio**, un thread local, une partition de shuffle et UI désactivée. Le cache WiredTiger reste **0.256**, maximum effectif **262 Mio**.

Alerte **80 %**, qualification seulement avec pics **strictement sous 85 %**, arrêt préventif **90 %**, événements de limite/OOM, perte de santé ou pression mémoire durable. Réserve hôte/VM : alerte 1,25 Gio, arrêt 1,125 Gio, marge de base 1 Gio conservée. Swap exclu du budget. Collecte pendant démarrages, healthchecks et CLI ; pics noyau et événements conservés avant disparition des cgroups.

### Exception disque explicitement autorisée

L’ancienne garde MongoDB à **2,9 Gio** a refusé la soumission Spark à **2,972 Gio de variation globale C:**. L’utilisateur a ensuite autorisé **4 Gio pour l’intégration par groupes**, avec garde prudente **3,9 Gio**, **baseline exacte inchangée**, réserve hôte **12 Gio**, et garde Spark **2,9 Gio inchangée**. L’option explicite `--mongodb-disk-budget-gib 4` porte cette exception uniquement dans les commandes des groupes et leurs consultations ; les lanceurs normaux et l’installation gardent leur politique par défaut.

Baselines conservées : Spark **157 154 578 432**, MongoDB **157 614 321 664 octets libres**. Audit après consultation : C: **154 173 186 048 octets libres**, variations globales **2,776638 Gio Spark / 3,204807 Gio MongoDB**, deux gardes PASS. Contrôle final ultérieur : **145,073 Gio libres**, variations **1,289040 / 1,717209 Gio**, toujours PASS avec les mêmes baselines. Ces fluctuations globales restent d’origine non entièrement déterminée et ne mesurent pas la seule croissance du projet. Aucun nettoyage, reset de baseline ou téléchargement.

## Résultats réels

| Mesure | Attendu | Observé |
| --- | ---: | ---: |
| Événements reçus | 6 | **6** |
| Identifiants uniques | 5 | **5** |
| Doublon retiré | 1 | **1** |
| #AI | 2 | **2** |
| #Morocco | 2 | **2** |
| #Football | 1 | **1** |
| Documents MongoDB après replay des upserts | 3 | **3** |

Groupe A : les six JSON ont été consommés puis relus à l’identique après redémarrage propre du broker. Offsets de départ **0/0**, offsets de fin **4/2**. Topic dédié : deux partitions, RF1, rétention **1 h / 16 Mio par partition**, segments 1 Mio, événement maximum 32 Kio. Les CLI restent bornées et les topics métier sont préservés.

Groupe B : schéma JSON explicite, validation des six contenus, déduplication par identifiant et agrégation SQL. `numInputRows=6` lors du traitement, **0** après reprise. Le DataFrame source est conservé en cache pendant les contrôles afin de ne pas multiplier les lectures physiques et les métriques d’entrée. Parquet relu et comparé exactement : `struct<run_id:string,hashtag:string,count:bigint>`.

```text
hdfs://namenode:9000/socialtrend/checkpoints/technical-integration-2-5/groups-20261205-b/results/batch-0/hashtags
hdfs://namenode:9000/socialtrend/checkpoints/technical-integration-2-5/groups-20261205-b/checkpoint
```

Le checkpoint contient `metadata`, `offsets/0`, `commits/0` : contenus identiques avant/après reprise, offsets **4/2**, query ID stable **`e3e9ee7a-2f7e-4d00-a87a-4a2fb20231e4`**. Deux applications Spark distinctes terminent proprement avec sortie 0. Il s’agit de fin contrôlée/reprise sans nouvelles données, pas d’un crash injecté pendant une écriture.

Groupe C : nouvelle SparkSession, relecture du Parquet déjà calculé, trois lignes seulement remontées au driver, puis deux passages réels d’upserts PyMongo avec clés `_id` et `test_id` stables par run/hashtag. Lecture authentifiée par le compte reader et égalité exacte des valeurs ; trois documents après replay, sans suppression. Collection **`socialtrend_technical.spark_records`**. Les quatre anciens documents dans `records` conservent leurs valeurs **3,5,7,11**.

SHA-256 **logique des trois agrégats en JSON canonique**, identique entre phases B et C :

```text
7e7e816f4c8d39e2b70355037c08512545248ecceb3bf340f200e39a8cfed3e6
```

Ce n’est pas un hash binaire du fichier Parquet. Consultation HDFS après redémarrage : un Parquet Snappy de **1 145 octets** et `_SUCCESS`, propriétaire hadoop, permissions **600**, réplication 1. Le dossier technique reste privé ; les permissions existantes du Data Lake 750/700 ne sont pas relâchées. Un blockSize de métadonnées n’est pas une allocation physique de cette taille.

## Mesures de qualification

| Composant | Limite B / C | Pic B | Pic C |
| --- | --- | ---: | ---: |
| NameNode | 512 / 512 Mio | 354,465 Mio | 360,414 Mio |
| DataNode | 384 / 256 Mio | 168,695 Mio | 176,172 Mio |
| Kafka | 768 Mio / arrêté | 516,395 Mio | — |
| Spark | 1 024 / 1 024 Mio | 647,297 Mio | 545,762 Mio |
| MongoDB | arrêté / 1 024 Mio | — | 782,090 Mio |

MongoDB seul : pic **842,488 Mio**, sous 85 %. Kafka A : pic **505,332 Mio**. Ces pics viennent des cgroups pendant les groupes exécutés ; ils ne constituent pas une mesure d’une charge simultanée des quatre technologies.

Maxima CPU échantillonnés, en pourcentage d’un cœur logique (100 % = un cœur) : B NameNode **57,0 %**, DataNode **52,1 %**, Kafka **121,6 %**, Spark **221,5 %** ; C NameNode **53,5 %**, DataNode **52,2 %**, MongoDB **52,7 %**, Spark **139,7 %**. Les écarts entre relevés et les quotas périodiques peuvent produire un dépassement ponctuel apparent ; ces échantillons ne remplacent pas les limites CPU configurées ni une mesure de charge soutenue.

Minimum Windows/Docker : B **2,435749 / 5,712898 Gio**, C **2,769951 / 5,993744 Gio**. Les séries locales contiennent aussi CPU, pression, événements et diagnostics GC. Aucun OOM-kill, aucun swap, aucune raison de refus dans les quatre groupes réussis. Spark effectif : `local[1]`, Python **3.11.18**, PyMongo **4.20.2**, dnspython **2.9.2** ; heap maximum JVM rapporté **518 979 584 octets** pour le réglage 512m, non-heap utilisé initialement **183 888 160 octets**. Aucun paramètre de test ne contourne la réserve interne Spark.

## Preuves, incidents et préservation

Preuves privées conservées sous `infrastructure/runtime/integration/` :

- `groups/groups-20261205-b-mongo/` : qualification MongoDB seul.
- `groups/groups-20261205-b-a-retry/` : production, consommation et persistance Kafka.
- `groups/groups-20261205-b-b-disk4/` : initial/resume, Parquet et checkpoint HDFS.
- `groups/groups-20261205-b-c-compact/` : relecture et upserts MongoDB.
- `groups/groups-20261205-b-functional-validation.json` : validation croisée des preuves.
- `groups/groups-20261205-b-preservation.json` : ressources, baselines et identités.
- `views/` : consultations séquentielles réelles, sans écriture métier.

Les essais refusés restent conservés : résolution d’un ancien tag local, pollution du parseur d’offsets par les logs GC CLI, pic NameNode réduit, refus de garde disque et attente d’admission C. Aucun message n’avait été produit avant le premier refus du parseur ; le retry du groupe A a donc publié une seule fois. Le parseur contrôle toujours les deux partitions et les codes de sortie ; seuls les diagnostics non-offsets sont ignorés. Une santé Kafka devenue négative pendant un arrêt intentionnel n’est pas qualifiée comme panne du broker ; les autres contrôles mémoire continuent.

Le relais Python existant attendait un arrêt forcé (137, non OOM) lors du premier essai de consultation. Correction ciblée : gestion SIGTERM/SIGINT avec arrêt du serveur dans un autre thread. Le second essai est PASS, lecture authentifiée des trois agrégats après redémarrage et arrêt du relais avec sortie 0. Ports, destination fixe, UID, permissions et image inchangés. Le superviseur Spark relaie aussi SIGTERM ; test réel du même shell avec `sleep` dans l’image locale : sorties **0 / 143**, sans SIGKILL. Garde d’identité hadoop/users et `/work < 256 Mio` conservée.

Après exécution : **35 conteneurs préexistants** à la qualification MongoDB préservés ; **55 conteneurs au total, tous arrêtés**, y compris les contrôles de signaux conservés. Seul le relais normal a été redémarré pour la consultation autorisée. Les **12 images**, **15 volumes** et réseaux SocialTrend/anciens TP sont inchangés ; backend toujours interne et aucun port RPC publié. Le Compose normal reste identique octet pour octet à HEAD. Namespace HDFS **1418481694**, cluster **CID-socialtrend-a-hdfs**, cluster Kafka **4owjIvk-TKOSyAijAvDUcg**, marqueur MongoDB **socialtrend-a-mongodb-v1** conservés. Le fichier HDFS technique initial conserve son SHA-256 `55066bc948dedefdba0d3debb5be824a3f1241420c73c680dd8446b0b35bdbc7`.

Anomalie d’environnement au contrôle final : sur huit réseaux, seul le bridge Docker intégré a changé d’identifiant (`9da29bfb…` vers `11b45a85…`, création rapportée à `2026-12-05T18:58:38Z`). Les sept autres identifiants sont conservés. Aucune commande de modification réseau n’a été exécutée par les scripts de validation ; la cause de cette recréation n’est pas déterminée. Aucune réparation globale tentée. Mesure finale, tous services arrêtés : Windows **5,367 Gio** disponibles ; Docker **7 337,465 Mio** disponibles, swap nul et pression mémoire nulle au relevé.

## Tableau final des 30 critères

| N° | Critère | Statut | Preuve / portée |
| --- | --- | --- | --- |
| 1 | Git et configurations cohérents | PASS | Fichiers audités, profils effectifs exacts, aucun commit/push |
| 2 | Gardes mémoire et disque | PASS | Admissions et surveillance ; exception disque autorisée, baselines conservées |
| 3 | Versions et images | PASS | Images locales épinglées, runtime Spark/Python effectif |
| 4 | Qualification accès Spark–MongoDB | PASS | PyMongo qualifié, SCRAM, rôles minimaux ; réserves conservées |
| 5 | Démarrage HDFS | PASS | B/C et consultation, deux services healthy |
| 6 | Démarrage Kafka | PASS | A/B, healthcheck broker fonctionnel |
| 7 | Démarrage MongoDB | PASS | Seul puis C à 1 024 Mio, pics sous 85 % |
| 8 | Démarrage Spark | PASS | Initial, reprise et lecture Mongo/Parquet, sorties 0 |
| 9 | Quatre technologies simultanées | NON EXÉCUTÉ | Validation par groupes autorisée ; aucune équivalence revendiquée |
| 10 | Six événements produits | PASS | Reçu producteur unique, offsets 0/0 vers 4/2 |
| 11 | Lecture Kafka par Spark | PASS | Six événements, groupe B |
| 12 | Schéma JSON | PASS | Schéma et six contenus exacts contrôlés |
| 13 | Déduplication 6 vers 5 | PASS | Un doublon 001 supprimé |
| 14 | Extraction des hashtags | PASS | AI, Morocco, Football |
| 15 | Agrégations exactes | PASS | 2 / 2 / 1 |
| 16 | Écriture Parquet HDFS | PASS | Chemin technique isolé, Snappy |
| 17 | Relecture et intégrité | PASS | Schéma, valeurs, hash logique ; reprise et C |
| 18 | Écriture MongoDB | PASS | Trois agrégats via PyMongo, groupe C |
| 19 | Lecture authentifiée | PASS | Compte reader, relecture après redémarrage également |
| 20 | Cohérence HDFS/MongoDB | PASS | Égalité exacte et hash canonique commun |
| 21 | Idempotence technique | PASS | Parquet réutilisé après reprise, upserts répétés : trois documents |
| 22 | Checkpoint HDFS créé | PASS | metadata, offsets/0, commits/0 persistants |
| 23 | Arrêt contrôlé | PASS | Fin availableNow, Spark arrêté proprement |
| 24 | Reprise checkpoint HDFS | PASS | Même query ID, nouvelle application |
| 25 | Offsets/résultats après reprise | PASS | 4/2, zéro nouvelle entrée, résultats inchangés |
| 26 | Isolation réseau | PASS | Groupes séparés, backend interne, GUI locale seulement en consultation |
| 27 | Mesures CPU/RAM/disque | PASS | Séries par groupe, pics cgroup et gardes disque finales |
| 28 | Non-régression composants | PASS | Identités HDFS/Kafka, ancien fichier/records, runtime et données persistées |
| 29 | Préservation TP/volumes/images | PASS | Inventaires et empreintes, aucun nettoyage/suppression |
| 30 | Procédure de démonstration | PASS | Kafka/HDFS/Spark et accès Mongo en lecture seule testés ; GUI Compass non automatisée |

**29 PASS / 0 FAIL / 1 NON EXÉCUTÉ.** La clôture porte sur la fonction locale par groupes et sur ces six événements, pas sur une plateforme métier ou une garantie de production.

## Tests automatisés

**28 tests PASS** : les 17 préparatoires conservés, cinq tests des groupes/gardes disque, quatre tests des preuves et de protection des conteneurs, un test ciblé d’arrêt du relais, un test réel du superviseur de signaux. Compilation Python et validation Compose effectives réalisées. Les 93 critères individuels ne sont pas rejoués.

```powershell
python tests/infrastructure/test_integration_preflight.py -v
python tests/infrastructure/test_integration_scenario.py -v
python tests/infrastructure/test_integration_lite.py -v
python tests/infrastructure/test_integration_groups.py -v
python tests/infrastructure/test_integration_evidence.py -v
python tests/infrastructure/test_mongodb_proxy_shutdown.py -v
# Ce dernier test crée deux petits conteneurs de contrôle conservés, aucun dataset.
python tests/infrastructure/test_integration_signal.py -v
```

## Démonstration PowerShell

Exécuter **séquentiellement**, depuis le dépôt, avec les services SocialTrend arrêtés. Chaque consultation admet son budget, surveille les processus démarrés puis les arrête ; aucun message n’est reproduit.

```powershell
Set-Location C:\Users\ep\Documents\SocialTrend-Analytics
$runId = 'groups-20261205-b'
python infrastructure/integration/validate_groups.py --run-id $runId
python infrastructure/integration/view_results.py --run-id $runId --target kafka --mongodb-disk-budget-gib 4
python infrastructure/integration/view_results.py --run-id $runId --target hdfs --mongodb-disk-budget-gib 4
python infrastructure/integration/view_results.py --run-id $runId --target spark
python infrastructure/integration/view_results.py --run-id $runId --target mongo --seconds 180 --launch-compass --mongodb-disk-budget-gib 4
```

Kafka affiche les six JSON, HDFS liste le Parquet et `_SUCCESS` sans lancer une JVM CLI supplémentaire, Spark affiche les preuves du calcul/reprise, et MongoDB est relu avec le compte reader. La consultation MongoDB utilise le relais existant **127.0.0.1:27018**, un serveur qualifié à 1 024 Mio et la connexion Compass privée déjà créée. Admission de consultation : Kafka 1,75 Gio ; HDFS 1,875 Gio ; MongoDB/relais **2,0625 Gio Docker / 2,5625 Gio Windows**, incluant 512 Mio pour Compass.

Dans Compass, sélectionner **`socialtrend_technical.spark_records`**, puis :

```json
{"run_id":"groups-20261205-b"}
```

Trois documents attendus et vérifiés par lecture authentifiée : `hashtag=AI,count=2`, `Morocco,2`, `Football,1`. L’agent a testé le relais, la lecture et l’arrêt ; **il n’a pas automatisé ni revendiqué une observation graphique Compass de ces trois documents**. Le lancement graphique est une commande manuelle utilisant le fichier de connexion protégé, sans mot de passe dans les arguments ou la sortie. La fenêtre serveur dure 180 secondes ; le client Compass n’est pas fermé automatiquement.

Ne pas utiliser `open-compass.ps1` pour cette démonstration : il cible le profil MongoDB normal à 640 Mio. Ne pas lancer un `compose up` global. Les profils dédiés ne sélectionnent que leur groupe (`integration-mongo`, `integration-a`, `integration-b`, `integration-c`) ; le lanceur vérifie en plus l’exclusivité réelle des volumes. Toutes les interfaces restent arrêtées pendant les calculs.

Les messages Kafka ont une rétention technique de **1 h** : leur consultation tardive peut échouer normalement après expiration, tandis que Parquet, checkpoint, documents et preuves restent persistants. Pour reproduire tout le scénario, utiliser un **nouveau run ID** :

```powershell
$newRun = 'demo-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
python infrastructure/integration/run_groups.py --run-id $newRun --group all --mongodb-disk-budget-gib 4
```

Ne pas réutiliser l’identifiant producteur d’un essai déjà tenté ; ne pas supprimer un marqueur, checkpoint ou résultat pour forcer une reprise. Après refus, conserver les preuves et diagnostiquer l’état.

## Réserves conservées

Les réserves JVM/OS/JAR de HDFS, Kafka, Spark et MongoDB ne sont pas corrigées par ces essais. Usage local isolé et entrées synthétiques de confiance seulement ; aucun secret publié ni donnée réelle collectée. Les limites broker unique, MongoDB standalone et traitement Spark local restent présentes.

La cohérence et l’idempotence sont démontrées pour ce scénario borné ; il n’y a pas de transaction atomique ni de garantie exactly-once globale entre HDFS et MongoDB. La simultanéité complète et les essais de charge représentatifs restent non qualifiés. Le profil normal et ses gardes sont conservés ; l’exception MongoDB de mémoire/disque s’applique aux seuls groupes autorisés et consultations associées. La phase 3 attend une autorisation distincte.
