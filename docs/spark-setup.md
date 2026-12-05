# Spark A — tâche 2.3, validation locale séquentielle

## État réel au 5 décembre 2026

**Tâche 2.3 : 27/27 critères techniques PASS en validation locale séquentielle.** Les 17 preuves acquises sont conservées ; les dix critères restants sont exécutés le 5 décembre : HDFS/Parquet, Streaming Kafka/reprise et UI complète. L’essai Parquet initial a échoué puis a été corrigé et rejoué avec succès, sans reconstruction. **L’exécution simultanée Spark/HDFS/Kafka reste NON EXÉCUTÉE**, garde refusée à 3,643196 Gio pour 4,4375 Gio requis. Aucun seuil abaissé. Les états de clôture datés du 4 décembre ci-dessous sont historiques.

Historique du 4 décembre : l’utilisateur a autorisé l’image **`socialtrend/spark:3.5.10-python311`**, dans **3 Gio supplémentaires maximum**, et les arrêts/reprises ciblés des services SocialTrend. Les quatre conteneurs initiaux ont été enregistrés puis arrêtés proprement ; après A, HDFS/proxy ont été restaurés et Kafka laissé arrêté faute de RAM. La reprise du 5 décembre réutilise cette image et les volumes, sans téléchargement, reformatage, suppression, modification WSL/Windows, commit/push ou développement métier.

Le dépôt initial de la première qualification était propre sur **`457bd26`**, synchronisé avec `origin/main`. À l’entrée de cette reprise, README, roadmap, décisions et ce guide contenaient les précontrôles non commités : ces travaux sont conservés et actualisés.

## Reprise du 5 décembre 2026

Précontrôles après redémarrage : premier relevé Windows **5,589 Gio** libres, aucun conteneur actif, Docker **8 172 462 080 octets** totaux et `MemAvailable` **7 181 088 Kio**. Après inventaire, Windows **3,559605 Gio**, C: **148,440422 Gio**. La variation historique est **−2,078815 Gio** : la garde **2,9 Gio** est de nouveau satisfaite, réserve **12 Gio** également. **Baseline historique conservée, aucune protection réinitialisée.** Image attendue retrouvée, même ID et **1 077 413 131 octets** ; aucun téléchargement ni rebuild.

### UI Windows et correction nécessaire pour Parquet

La première soumission HDFS est refusée à **3,142670 Gio**, sous **3,625 Gio**. Validation séquentielle UI autorisée à **3,193222 Gio** pour **2,8125 Gio** : conteneur `socialtrend-a-spark-ui-20261205-a-basic`, fenêtre complète de **180 secondes**, sortie **0**, aucun OOM. Pages et ressources HTTP détaillées dans la section UI ; **3 tests UI PASS**, **3 tests statiques PASS**, **test de preuve du job UI PASS**. Échantillon Spark **553,7 Mio / 1 792 Mio**, **0,23 % CPU**, proxy **5,684 Mio / 64 Mio**, **0 % CPU** ; auparavant Spark **235,9 Mio / 21,25 % CPU** au démarrage. Ce sont des mesures ponctuelles.

Le premier vrai job HDFS `parquet-20261205-a` démarre à **4,075382 Gio**, seuil **3,625 Gio** respecté. Connexion et contrôles de permissions réussis, mais écriture **FAIL** : `UnsatisfiedLinkError`, bibliothèque Snappy extraite sur `/tmp` non exécutable (`failed to map segment from shared object`). Correction ciblée : **`exec` explicite sur le seul tmpfs privé Spark**, en conservant 0700, uid/gid, 64 Mio, `nosuid,nodev`, utilisateur non root et capacités supprimées. Docker applique sinon `noexec` par défaut ; voir la [référence officielle](https://github.com/docker/cli/blob/master/man/docker-run.1.md). Aucun JAR remplacé, compression conservée, pas de reconstruction. Test statique ajouté et contrôle des options réellement montées avant calcul ; les essais Streaming suivants confirment l’absence de `noexec` et la présence de `nosuid,nodev`. Le conteneur et le répertoire de l’essai échoué sont conservés ; aucun écrasement ou nettoyage manuel.

### Kafka : lecture, arrêt propre et reprise vérifiée

HDFS arrêté de manière ciblée ; Kafka repris seul. Topic technique **`socialtrend.test.spark23`**, 2 partitions/RF1, rétention 1 h et 16 Mio/partition, paramètres contrôlés par la procédure existante. Trois messages JSON synthétiques du run **`stream-20261205-a`** produits, puis un seul message supplémentaire. Aucun accès au topic métier ni nouvelle dépendance.

| Preuve | Lecture initiale | Reprise |
| --- | --- | --- |
| RAM Windows à la soumission / seuil | **4,015198 / 3,50 Gio** | **3,803020 / 3,50 Gio** |
| Batch | **0** | **1** |
| Messages lus dans ce batch | **3** | **1** |
| Partition 1, offset de fin | **3** | **4** (départ **3**) |
| Partition 0, offset de fin | **0** | **0** |
| IDs relus dans la sortie Parquet | **0, 1, 2** | **0, 1, 2, 3**, sans doublon |
| Requête active à la fin | **false** | **false** |

Identifiant de requête stable **`c66b5ca0-4f8e-4de2-b4b0-6ed3bad85841`**, run IDs différents. Même checkpoint **`/work/checkpoints/stream-20261205-a/checkpoint`**, même sink **`/work/checkpoints/stream-20261205-a/parquet-output`**, volume nommé `socialtrend-a_spark-work`. Les deux jobs sortent **0**, sans OOM, preuves JSON PASS et test croisé des offsets/identité du checkpoint **PASS**. Ces essais utilisent **`availableNow` avec fin propre et reprise de batches validés** ; ils ne prouvent pas une reprise après panne forcée en plein batch ni un checkpoint HDFS.

Échantillon reprise Spark **611,6 Mio / 1 792 Mio**, **24,51 % CPU** ; Kafka **309,8 Mio / 768 Mio**, **1,62 % CPU**. `/work` **396 Kio** pendant la reprise, inférieur à la garde 256 Mio (pas un quota dur). Le connecteur **3.5.10 `_2.12` / client 3.4.1 / broker 4.3.2** est ainsi vérifié pour cette lecture locale ; ses réserves de sécurité et celles du sink Kafka non testé restent ouvertes. Les preuves de cette reprise sont sous `infrastructure/runtime/spark/resume-20261205/`, exclues de Git.

### Parquet HDFS après correction et simultanéité

La garde refuse plusieurs reprises pendant les fluctuations, notamment **3,624508 Gio**, strictement sous **3,625 Gio** : aucun arrondi ou contournement. Après remontée naturelle de la RAM, le run **`parquet-20261205-b`** est autorisé à **4,041847 Gio**. **PASS**, sortie 0 sans OOM, fichier de preuve conservé dans `/work/results/parquet-20261205-b-hdfs.json` et sa copie locale exclue de Git.

Chemin réel : **`hdfs://namenode:9000/socialtrend/checkpoints/technical-spark-2-3/parquet-20261205-b/parquet`**. Deux fichiers `part-*.snappy.parquet` de **915 octets chacun**, `_SUCCESS` de 0 octet ; propriétaire **hadoop:users**, fichiers **640**, réplication **1**. Spark relit **trois lignes** et compare exactement les valeurs aux données dédupliquées : `(1, alpha, 2)`, `(2, beta, 3)`, `(3, alpha, 5)`. Schéma relu **`id:int, category:string, value:int`** ; types et noms inchangés, nullabilité passée à true par le lecteur Parquet conformément au test. Les dix chemins de contrôle conservent propriétaire hadoop et permissions **750**, ou **700** pour checkpoints/rejected. Client Hadoop natif **false** : distinct du JNI Snappy nécessaire et maintenant fonctionnel.

Échantillon Spark HDFS corrigé : **550,7 Mio / 1 792 Mio**, **21,37 % CPU**. Un échantillon précédent de HDFS donnait NameNode **236,7 Mio**, DataNode **162,1 Mio**. Pas de mesure continue des pics. Le fichier HDFS initial est relu et son SHA-256 reste **`55066bc948dedefdba0d3debb5be824a3f1241420c73c680dd8446b0b35bdbc7`** ; un DataNode actif, zéro bloc manquant/corrompu et Safe Mode OFF.

Kafka et le proxy HDFS sont repris avec la garde des quatre services **2,6875 Gio**, relevé **3,658623 Gio** et mémoire Docker suffisante. Une première invocation Compose omettait le profil `hdfs` nécessaire au proxy : commande rejetée avant démarrage, puis corrigée **sans modifier la configuration HDFS**. La soumission `combined-20261205-a` est ensuite refusée à **3,643196 Gio**, sous **4,4375 Gio** ; **aucun conteneur combined créé**. Le succès des 27 critères séquentiels ne constitue donc pas une validation simultanée.

**Tests de cette reprise : 11 contrôles Spark PASS** (3 statiques, 3 UI, 4 preuves de jobs UI/HDFS/Streaming initial/reprise, 1 comparaison de reprise), répétitions de préparation non recomptées. **Non-régression après intégrations : 3 tests HDFS + 2 tests Kafka PASS**. Les empreintes des trois fichiers d’identité Kafka sont inchangées ; aucun reformatage. Les anciens résultats ne sont pas remplacés par des tests statiques ou des SKIP. Les réserves de sécurité ci-dessous demeurent ouvertes.

### État de clôture du 5 décembre

**NameNode, DataNode, proxy HDFS et Kafka : running/healthy, sans OOM.** Jobs Spark réussis : arrêtés avec sortie 0 ; proxy UI arrêté avec sortie 0. Le conteneur `parquet-20261205-a` échoué reste conservé avec sortie **1**, pour traçabilité ; la correction est prouvée par le run `parquet-20261205-b`. Le statut health historique du proxy UI arrêté ne mesure pas une application active.

Dernier relevé : Windows **3,265469 Gio** libres ; Docker `MemAvailable` **6 466 828 Kio** (environ **6,167 Gio**), capacité totale **7,611 Gio** ; C: **148,250538 Gio** libres. Garde disque **PASS**, variation globale historique **−1,888931 Gio**, réserve de 12 Gio conservée. SHA-256 de la baseline historique : **`72cf072565eb0595a12da2a074f7e1c2e532e0b4740ec78860a33c562e041c8c`**. Aucun nouveau budget accordé ni baseline réinitialisée. Les variations Windows/VHDX ne sont pas attribuées exclusivement aux tests Spark.

Échantillon final des services actifs : NameNode **265,9 Mio / 1,02 % CPU**, DataNode **167,9 Mio / 9,55 %**, proxy HDFS **5,906 Mio / 0 %**, Kafka **315,5 Mio / 2,54 %**. Les plafonds restent respectivement **512/384/64/768 Mio** ; ce ne sont pas les seuls heaps ni des mesures continues. L’inventaire images est identique, le cache de build est conservé ; tous les volumes et les 14 anciens conteneurs TP sont préservés. Le SHA-256 de la preuve A initiale reste **`3b433e26025740b156d808908e2000c0ae2b9b13cb9a24a692172d49bf631426`**. Les fichiers et checkpoints techniques créés pendant ces essais sont conservés ; aucune purge.

## Image et intégrité

| Élément | Résultat vérifié |
| --- | --- |
| Image | `socialtrend/spark:3.5.10-python311`, Linux amd64, utilisateur **1000:100 (`hadoop:users`)** |
| Digest / ID du moteur local | **`sha256:4cebc72a1717f64e1d02f0279e7ec584f171b905e82ba457660b72487de35891`** |
| Taille `.Size` Docker | **1 077 413 131 octets**, environ **1 027,50 Mio** ; ce compteur ne représente pas le seul contenu décompressé |
| Spark et PySpark exécutés | **3.5.10 / 3.5.10**, master effectif **local[2]**, parallélisme 2 |
| Python exécuté | **3.11.18**, driver et deux workers Python ; PID distincts **112 et 110** lors de l’étape A |
| JVM exécutée | **Temurin 17.0.21.1+2** |
| Scala exécuté | **2.12.18** |
| Image Python de base | `python:3.11.18-slim-bookworm@sha256:0f6686ddd2ccdb042d2b5b15f1cc6f015b2fdf5dc159fcccd9d4ad9d70904898` |

La variante officielle Spark étudiée précédemment reste non retenue : `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu`, amd64 **`sha256:441bae46927bf1226a697b56a6a6a56f5bf26af4abcae5b1ad2183d7857330ba`**, installe le Python système Jammy 3.10. Elle n’est pas téléchargée. Les images Hadoop, Kafka et Spark 3.5.5 des anciens usages restent inchangées.

Construction depuis les seuls artefacts officiels, sans installation pip de PySpark ni remplacement de JAR embarqué :

- Spark `spark-3.5.10-bin-hadoop3.tgz`, **401 381 421 octets**, SHA-512 contrôlé et signature PGP **valide**, empreinte **`9442A2610B63B3F61860285F43F1222E5362CCF5`**, recoupée avec la recette officielle Apache.
- Temurin `OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz`, **46 737 725 octets**, SHA-256 contrôlé : **`5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009`**. Le JRE fonctionne réellement dans l’image, sans compilation Java.
- Cinq petits JAR verrouillés dans [dependencies.lock.json](../infrastructure/spark/dependencies.lock.json). SHA-512 publié pour Kafka client ; pour les quatre autres, SHA-512 distant indisponible, contrôle du SHA-1 publié via HTTPS puis verrouillage du SHA-512 des octets obtenus. Le SHA-1 seul n’est pas présenté comme une preuve cryptographique d’origine ; aucune signature Maven de ces cinq JAR n’est déclarée vérifiée.

SHA-512 Spark vérifié :

```text
45b47b81e28e78ec9604f42615e9dd751f5bfad83cce7e5400d11409bd5425a86748e996496981284312c5f75697606c85c75bca7c7aa09a692b6d4594353e88
```

Le [Dockerfile](../infrastructure/spark/Dockerfile) utilise un contexte BuildKit nommé en lecture seule : les archives ne sont pas conservées dans une couche COPY. Seuls `bin`, `jars`, `python` et `RELEASE` sont extraits de Spark. Les filtres `tarfile` de Python sont activés. L’extraction recalcule les hashes, refuse les versions de JAR contradictoires et un `parquet-avro` inattendu. L’inventaire réel contient **256 JAR**, dont Hadoop client **3.3.4**, Parquet **1.13.1**, Kafka client **3.4.1**, Scala **2.12.18** ; **`parquet-avro` est absent**. Le JSR305 déjà distribué est conservé, pas remplacé.

### Budget disque mesuré

| Relevé | Valeur |
| --- | --- |
| C: libre avant cette construction | **146,362 Gio** |
| Première fin des téléchargements | Croissance observée **0,561 Gio** |
| Plus grande croissance échantillonnée pendant le build | **2,187 Gio**, mesures toutes les 2 s |
| Après construction et premiers contrôles | **2,655 Gio** observés |
| Plus grand relevé après construction | **2,790 Gio** observés |
| Dernier relevé de clôture | Libre **143,597 Gio**, croissance globale **2,764 Gio** |

Le budget **3 Gio est respecté aux relevés**, archives, contexte/cache et images conservés. Les variations Windows/VHDX et l’activité des autres composants ne sont pas attribuées exclusivement à Spark ; le contrôle est volontairement conservateur sur la variation globale C:. Les compteurs image/cache Docker se recouvrent et ne doivent pas être additionnés comme des octets physiques distincts. Les échantillons ne constituent pas une mesure continue entre deux relevés.

[build-image.py](../infrastructure/spark/build-image.py) conserve les logs et échantillons et annule un build au-delà de **2,75 Gio observés**, laissant une marge avant 3 Gio. La soumission refuse une session déjà au-delà de **2,9 Gio**. Réserve hôte maintenue à **12 Gio**. Aucun nettoyage de cache, suppression d’image ou remise à zéro opportuniste du budget. La baseline de cette session reste dans `infrastructure/runtime/spark/baseline.json`, hors Git. Le filtre de contexte fourni pour les futures constructions exclut diagnostics, clés publiques et preuves des inputs de build. Aucun second build n’est effectué.

## Exécution quotidienne et isolation

Le profil **`spark`** ajoute un seul service `spark-local`, sans Master/Worker permanent. [run-spark.ps1](../infrastructure/spark/run-spark.ps1) crée un conteneur technique à nom unique, avec alias réseau `spark-local`, et le conserve après sortie pour les preuves. Refus d’une seconde application concurrente. Le script ne stoppe pas automatiquement HDFS ou Kafka.

- **2 CPU**, **1 792 Mio**, heap driver **768 Mio**, mémoire directe Java plafonnée **128 Mio**, swap additionnel interdit, **256 PID**. Les 1 024 Mio hors heap couvrent Python driver/workers, JVM native, piles et cache ; ce n’est pas une réservation d’overhead.
- Image, configuration et code en lecture seule, utilisateur **hadoop:users**, capacités supprimées et `no-new-privileges`. Aucun port RPC ou UI Spark publié directement ; réseau `socialtrend-a_backend` interne uniquement.
- Volume dédié **`socialtrend-a_spark-work`** sur `/work`, racine 0700, umask 027 ; scratch, résultats et checkpoints techniques isolés. Garde de session à **256 Mio** avant lancement, sans prétendre installer un quota dur de volume.
- `/tmp` privé 0700, tmpfs **64 Mio**, `nosuid,nodev` ; exécution requise pour charger les JNI Snappy/Zstd, sans charger le client HDFS C. Aucun fichier temporaire commun avec un ancien projet.
- Journaux console bornés par Docker **5 Mio × 3** ; pas de History Server ni event log permanent. UI/SQL retiennent peu de jobs/stages/tâches. Application limitée à **360 s**, SIGTERM puis grâce 30 s en cas de dépassement ; observation UI limitée à 180 s. Aucun timeout de cette limite atteint lors du test réussi.

HDFS utilise les XML existants montés en lecture seule. Les modes `hdfs`/`combined` utilisent HDFS ; les autres sélectionnent `file:///` comme FS de travail. Les Parquet de validation sont exclusivement sous `/socialtrend/checkpoints/technical-spark-2-3/<run-id>/`, jamais Bronze/Silver/Gold. Les tests Kafka visent uniquement **`socialtrend.test.spark23`**, deux partitions/RF1, rétention **1 h**, **16 Mio/partition**, segments 1 Mio. Ce topic et les écritures Parquet techniques sont créés lors de la reprise du 5 décembre.

## Seuils conservés et séquençage

Avant toute soumission, le script additionne les plafonds complets des services SocialTrend actuellement actifs, ceux de Spark et de son éventuel proxy, puis **1 Gio de marge Windows**. Il contrôle aussi `MemAvailable` Linux en lecture seule via WSL ; aucune configuration WSL changée et aucun swap compté comme RAM.

| Scénario | Seuil Windows libre |
| --- | --- |
| Spark seul | **2,75 Gio** |
| Spark + proxy UI Spark | **2,8125 Gio** |
| Spark + Kafka | **3,50 Gio** |
| Spark + HDFS sans proxy | **3,625 Gio** |
| Spark + HDFS + un proxy 64 Mio | **3,6875 Gio** |
| Spark + HDFS + Kafka sans proxy | **4,375 Gio** |
| Spark + HDFS + Kafka + un proxy | **4,4375 Gio** |
| Même scénario avec les deux proxies | **4,50 Gio** |

Les seuils déjà validés restent **1,875 Gio HDFS**, **1,9375 Gio HDFS/proxy**, **1,75 Gio Kafka**, **2,6875 Gio HDFS/Kafka/proxy HDFS**. Aucune réduction pour forcer un test. Ces seuils sont des gardes conservatrices de projet, pas des réservations.

Chronologie historique du 4 décembre : Windows **2,577 Gio** initialement avec les quatre services actifs ; arrêt propre des seuls services SocialTrend, exits JVM **143**, pas d’OOM. Après récupération naturelle, **4,540 Gio** avant construction. Première soumission refusée à **1,489 Gio**, puis étape A autorisée à **3,554 Gio** pour un seuil de 2,8125. Nouvelle démonstration refusée à **2,176 Gio** ; relevés ultérieurs, tous services applicatifs arrêtés sauf proxy temporaire, autour de **2,029–2,568 Gio**, encore sous le seuil Spark seul. Arrêt du proxy temporaire ; aucune action sur les services Windows ou les caches WSL pour contourner les seuils.

La reprise HDFS/proxy a été autorisée à **2,286 Gio** pour 1,9375 requis. Kafka n’a pas été repris : relevés combinés **1,810**, puis **2,073** et **2,546 Gio**, sous 2,6875. Une ultime tentative UI seule, après arrêt ciblé HDFS, a été refusée à **2,642 Gio**, sous 2,8125 ; aucun nouveau job lancé, HDFS restauré sous son seuil de 1,9375. Dernier diagnostic Linux après reprise HDFS : `MemAvailable=6 752 536 Kio`, swap entièrement libre. La marge Docker ne compense pas le manque de RAM physique Windows. Les étapes B/C/D restent bloquées ; leur absence d’exécution n’est pas masquée par les réussites A.

## Spark Application UI

Adresse disponible pendant un job : **http://localhost:14040**. Le 5 décembre, les pages HTML Jobs, Stages, Executors, SQL et détail d’un stage avec Tasks ainsi que **22 ressources CSS/JavaScript** ont réellement répondu **200 depuis Windows**, avec contenus non vides. L’API confirme les jobs, stages et tâches exécutés et la description `alpha=7`. La démonstration `ui-20261205-a` conserve Spark 3.5.10 et Python 3.11.18 driver/workers. Aucune JVM permanente n’est maintenue ; les pages disparaissent après la fenêtre de démonstration.

Réutiliser le conteneur HDFS aurait exigé sa recréation pour ajouter un port, interdite par la demande. Le profil **`spark-admin`** réutilise donc **la même image Nginx locale épinglée**, dans un nouveau conteneur **`socialtrend-a-spark-ui-proxy-1`**, **64 Mio / 0,10 CPU**, sous 101:101, lecture seule et sans capacités. Aucun téléchargement Nginx. Les règles et le conteneur du proxy HDFS sont inchangés.

Le nouveau relais publie seulement **127.0.0.1:14040 → 8080**, backend + edge, destination fixe **`spark-local:4040`**, DNS Docker dynamique : démarrer le proxy n’exige pas une application Spark déjà présente. GET/HEAD seuls ; routes kill/shutdown refusées et `spark.ui.killEnabled=false`, `spark.ui.actionsViaGetEnabled=false`. Le healthcheck `/proxy-health` prouve la santé de Nginx, **pas** l’existence d’un job ; une réponse 502/503 quand Spark est absent est attendue. Le proxy conserve une sortie possible sur edge ; pas d’authentification individuelle ni qualification d’exposition LAN.

**Les trois tests UI passent le 5 décembre**, dont pages HTML/ressources statiques/tâches, refus des mutations et isolation réseau. Le test positif contrôle désormais le contenu HTML et les fichiers liés, au-delà du seul statut API 200. Preuves HTTP dans `infrastructure/runtime/spark/resume-20261205/ui-http-evidence.json`, hors Git. Il s’agit de contrôles HTTP des pages et ressources, sans prétendre à un audit visuel dans tous les navigateurs. Le résultat API seul du 4 décembre était une preuve partielle ; son ancien NON EXÉCUTÉ est remplacé pour le critère 23.

## Tests, mesures et difficultés

Étape A réelle : **SparkSession**, master local[2], driver et deux workers Python 3.11.18, DataFrame synthétique **4 lignes**, déduplication **3 lignes**, filtre donnant IDs **2/3**, agrégation SQL **alpha=7, beta=3** ; assertions exactes réussies. Conteneur **`socialtrend-a-spark-validation-a-basic`**, sortie **0**, aucun OOM. Preuve conservée dans ses logs et `/work/results/validation-a-basic.json`, copie hors Git dans `infrastructure/runtime/spark/stage-a-proof.json`.

Échantillons historiques A du 4 décembre : **156,00 % CPU Docker / 489,6 Mio**, puis **0,41 % / 546,1 Mio** pendant l’observation, sous le plafond 1 792 Mio. Ce sont des échantillons, pas une moyenne ou des maxima continus, ni le seul heap Java. Proxy UI : **3,301 Mio / 64 Mio**, CPU 0 %. Les mesures B/C sont ajoutées dans la reprise du 5 décembre ; D reste non exécuté.

[Tests Spark](../tests/infrastructure/test_spark_infrastructure.py), historique du 4 décembre : **3 contrôles statiques PASS**, **1 test de preuve réelle A PASS**, **2 tests réels du proxy PASS**, **1 test des pages et tâches alors NON EXÉCUTÉ**. Le résultat positif UI du 5 décembre et les nouveaux tests sont détaillés plus haut. La découverte sans opt-in affiche SKIP pour les tests nécessitant une application ; ces SKIP ne sont pas comptés PASS. Syntaxe des trois scripts PowerShell et de `submit.sh` vérifiée. Pas d’installation de Pytest ou de PySpark sur Windows : Python 3.11.9 hôte ne lance que les contrôles ; le calcul utilise bien 3.11.18 dans le conteneur.

Corrections et échecs intermédiaires :

- Certains artefacts Maven ne publient pas de SHA-512 distant ; abandon des réponses 404, vérification effective des sommes disponibles puis verrouillage fort local, sans réutiliser de réponse précédente.
- GPG de Git exige des chemins POSIX `/c/...` : import/validation initialement refusés, puis signature Spark réellement vérifiée avec le bon chemin, sans modifier le trousseau personnel.
- Premier démarrage du nouveau proxy : erreur sur `/var/cache/nginx/fastcgi_temp` en lecture seule. Redirection de fastcgi/uwsgi/scgi vers son tmpfs privé ; reprise du même nouveau conteneur, healthy et contrôles HTTP réussis.
- Premier accès API UI : timeout client pendant l’initialisation/résolution ; accès ultérieur 200 prouvé. La tentative de suite UI après fin du job n’a pas produit une preuve valide ; pas de PASS déclaré pour celle-ci.
- A a émis un avertissement de qualification du warehouse vers HDFS absent. Configuration technique corrigée vers `file:///work/warehouse` et FS local pour les modes sans HDFS ; **ce chemin a été rejoué avec succès lors de la démonstration du 5 décembre**, sans cet avertissement. L’avertissement initial n’avait pas empêché les assertions A.
- Premier test statique comparait une chaîne Compose `mem_limit` à un entier : conversion explicite, reprise des tests statiques PASS. Aucun plafond modifié.

## Résultat des 27 critères

| Nº | Critère | Statut et preuve |
| --- | --- | --- |
| 1 | Syntaxe Compose incluant Spark | **PASS**, modèle rendu et contrôles statiques |
| 2 | Intégrité/identification image | **PASS**, digest, hashes et PGP ci-dessus |
| 3 | Version Spark | **PASS**, SparkSession 3.5.10 |
| 4 | Version Python | **PASS**, driver et deux workers 3.11.18 |
| 5 | Version Java | **PASS**, Temurin 17.0.21.1+2 exécuté |
| 6 | Version Scala | **PASS**, runtime 2.12.18 |
| 7 | SparkSession | **PASS** |
| 8 | local[2] | **PASS**, parallélisme effectif 2 |
| 9 | Job PySpark | **PASS**, sortie 0, pas OOM |
| 10 | DataFrame | **PASS**, schéma déclaré et 4 lignes |
| 11 | Spark SQL | **PASS**, agrégation vérifiée |
| 12 | Filtrage/agrégation | **PASS**, IDs 2/3, totaux 7/3 |
| 13 | Déduplication | **PASS**, 4 → 3 lignes |
| 14 | HDFS depuis Spark | **PASS**, accès réel et permissions vérifiées |
| 15 | Écriture Parquet HDFS isolée | **PASS après correction**, run `parquet-20261205-b`, deux fichiers Snappy et `_SUCCESS` |
| 16 | Relecture Parquet HDFS | **PASS**, trois lignes relues via Spark |
| 17 | Schéma/contenu relus | **PASS**, types et valeurs exacts, nullabilité normalisée par Parquet |
| 18 | Connexion Spark → Kafka | **PASS**, client 3.4.1 / broker 4.3.2 en lecture |
| 19 | Lecture topic synthétique dédié | **PASS**, trois puis un message de `socialtrend.test.spark23` |
| 20 | Structured Streaming/checkpoint | **PASS**, checkpoint et sink Parquet locaux persistants |
| 21 | Arrêt contrôlé Streaming | **PASS**, deux requêtes availableNow terminées, sorties 0 sans OOM |
| 22 | Reprise checkpoint | **PASS**, même query ID, batch 0 → 1, offsets continus, sortie sans doublon |
| 23 | Spark UI complète depuis Windows | **PASS**, 5 décembre : pages HTML, détail des tâches, 22 ressources JS/CSS, API et restrictions HTTP depuis Windows |
| 24 | Mesures CPU/RAM/disque Spark | **PASS**, échantillons A/UI/HDFS/Kafka et gardes |
| 25 | Non-régression HDFS | **PASS**, reprise, trois tests ciblés et fichier initial intact |
| 26 | Non-régression Kafka après Spark | **PASS**, reprise séquentielle après A ; deux tests ciblés, quorum et trois empreintes de stockage conservées (voir reprise ci-dessous) |
| 27 | Anciens TP préservés | **PASS**, 14 conteneurs anciens inchangés, ressources conservées |

**27 PASS, 0 FAIL restant, 0 NON EXÉCUTÉ dans ces 27 critères**, après correction de l’échec Parquet intermédiaire. Les validations HDFS et Kafka sont **séquentielles**. L’essai simultané supplémentaire est **NON EXÉCUTÉ** sous sa garde mémoire ; ni pipeline simultané ni checkpoint HDFS Streaming validé.

## Reprise ciblée du 4 décembre 2026 après optimisation Windows

Les 3,702 Gio annoncés par l’utilisateur ne sont pas un relevé de cette session. Premier diagnostic : **3,234 Gio Windows libres**, HDFS/proxy healthy, Kafka arrêté ; seuil B avec proxy **3,6875 Gio** non atteint. Docker : **8 172 449 792 octets** totaux, `MemAvailable` **6 802 240 Kio** ; C: **143,377 Gio** libres. Image Spark attendue retrouvée : ID, taille **1 077 413 131 octets**, architecture amd64 inchangés. Ni construction, téléchargement, installation, modification de configuration ni nouveau job Spark.

La RAM Windows est ensuite descendue à **2,402 Gio**. Arrêt ciblé et gracieux de HDFS/proxy autorisé ; pas de suppression. Kafka a été repris séparément au-dessus de son seuil **1,75 Gio** (relevé **2,515 Gio**), avec une mémoire Docker également suffisante. Deux méthodes existantes ont été exécutées :

```powershell
$env:SOCIALTREND_KAFKA_INTEGRATION='1'
python tests/infrastructure/test_kafka_integration.py KafkaIntegrationTests.test_01_compose_and_runtime_isolation KafkaIntegrationTests.test_07_quorum_and_recognized_properties -v
```

**2/2 PASS** : broker healthy, quorum avec leader 1 et identifiant attendu, propriétés reconnues et valeurs contrôlées, utilisateur non privilégié, réseau interne et aucun port Kafka publié. Les trois SHA-256 `logs/meta.properties`, `metadata/meta.properties`, `.socialtrend-storage-ready` sont exactement ceux du [bilan Kafka](kafka-setup.md). Aucun message produit, topic créé ou offset réinitialisé. Ce résultat valide uniquement la **non-régression après l’étape A antérieure**, sans prouver la connexion du client Spark au broker.

Échantillon Kafka : **332,9 Mio / 768 Mio**, **64,93 % CPU Docker** pendant les contrôles, pas une moyenne ni un maximum continu. RAM Windows après contrôles **2,231 Gio** ; seuil Spark/Kafka **3,50 Gio** non atteint. Kafka arrêté proprement, exit **143**, pour tenter l’UI seule.

La soumission UI `resume-ui-20261204`, durée demandée 180 s, a réellement été refusée par `run-spark.ps1` à **2,073635 Gio**, sous **2,8125 Gio**. Aucun conteneur Spark ni proxy UI démarré ; aucune page complète ou API Spark testée dans cette reprise. Le critère 23 reste NON EXÉCUTÉ et la démonstration ci-dessous reste à valider.

Au même moment, C: **142,055641 Gio** libres, soit **4,305965 Gio de variation globale depuis la baseline de construction**. La construction précédente respectait 3 Gio aux relevés ; cette nouvelle variation Windows/VHDX n’est pas attribuée exclusivement à Spark. `docker system df` affiche toujours **11 images / 8,825 Go**, cache **4,449 Go**, volumes **1,393 Go** (compteurs distincts, non additionnables). La garde disque historique de soumission à **2,9 Gio** serait également dépassée : elle n’a pas été atteinte dans le script, qui s’est arrêté d’abord sur la RAM. Baseline et gardes conservées ; aucune réinitialisation ni nettoyage. **Qualifier cette variation et le périmètre du budget avant une nouvelle soumission**, plutôt que présenter la réserve hôte supérieure à 12 Gio comme suffisante à elle seule.

Les critères **14–17, 18–22 et 23** restent NON EXÉCUTÉS, et non FAIL : aucune application n’a été lancée pour ces scénarios. Le seuil simultané **4,4375 Gio** (ou **4,50 Gio** avec deux proxies) n’a jamais été atteint pendant cette reprise. Les commandes et preuves A antérieures sont conservées ; aucun fichier technique HDFS n’est recréé.

### Restauration, non-régression et état final de cette reprise

HDFS et son proxy ont été repris à **2,199123 Gio Windows libres**, sous garde **1,9375 Gio** respectée ; Docker `MemAvailable` **7 105 100 Kio**. Les trois mêmes conteneurs sont **running/healthy**, aucun OOM. Trois tests existants ciblés **PASS** après reprise : page d’administration complète, métrique NameNode actif, navigation des répertoires avec permissions conservées. Safe Mode **OFF**, **un DataNode actif**, **zéro bloc manquant/corrompu/sous-répliqué**. Le fichier technique initial fait toujours **36 octets**, SHA-256 **`55066bc948dedefdba0d3debb5be824a3f1241420c73c680dd8446b0b35bdbc7`**, relu sans écriture.

Échantillons HDFS après reprise : NameNode **249,5 Mio / 512 Mio, 0,77 % CPU** ; DataNode **167,6 Mio / 384 Mio, 8,81 % CPU** ; Nginx **4,949 Mio / 64 Mio, 0 % CPU**. HDFS rapporte **48 Kio DFS utilisés**, distincts de l’occupation physique Windows du VHDX. Les compteurs CPU ne constituent pas des maxima ou une moyenne de session.

Dernier diagnostic de clôture : Windows **1,624428 Gio** libres, Docker `MemAvailable` **6 736 200 Kio**, C: **138,983574 Gio** libres. La variation globale C: atteint donc environ **7,378 Gio depuis la baseline historique**, tandis que les images et le cache Docker restent aux tailles ci-dessus ; volumes **1,394 Go** au dernier `system df`. Attribution de cette variation **non déterminée**, aucune conclusion de dépassement physique imputable à la construction Spark. La marge Windows est à nouveau sous les seuils de démarrage : **Kafka non restauré**, seuil combiné **2,6875 Gio** non satisfait. HDFS a été lancé sous son seuil respecté puis laissé dans l’état initial autorisé ; un redémarrage futur exige un nouveau contrôle. Kafka est **exited 143**, sans OOM ; les processus Spark et le proxy UI sont arrêtés. Le `unhealthy` stocké des conteneurs arrêtés n’est pas un test de service en fonctionnement.

**Automatisation réellement rejouée : 2 tests Kafka + 3 tests HDFS = 5 PASS.** Aucun nouveau test Spark d’intégration exécuté ; les résultats statiques, A et HTTP négatifs antérieurs restent historiques. Les 14 conteneurs des anciens TP ont mêmes IDs, configuration, état et réseaux ; toutes les images et tous les volumes existants sont présents. IDs, configuration et montages des conteneurs SocialTrend préexistants conservés. Hash de la copie de preuve A inchangé : **`3b433e26025740b156d808908e2000c0ae2b9b13cb9a24a692172d49bf631426`**.

Les snapshots, preuves de non-régression et comparaisons de cette reprise sont sous `infrastructure/runtime/spark/resume-20261204/`, exclus par Git. Seuls ce guide, README, roadmap et TD-026 sont actualisés lors de cette reprise ; aucun script, configuration, seuil ou image modifié.

## Réserves de sécurité maintenues

| Sujet | Qualification réelle ou limite |
| --- | --- |
| Kafka client **3.4.1** | Toujours présent, sans remplacement. **CVE-2024-31141** : configuration/ConfigProvider non fiables interdits. **CVE-2025-27817** : OAuth/SASL non activés. **CVE-2026-33558** : pas de DEBUG NetworkClient. Ces restrictions ne corrigent pas les JAR |
| Producer, **CVE-2026-35554** | Spark Kafka seulement lecteur ; production technique réalisée via la CLI Kafka 4.3.2. Lecture et reprise du connecteur **3.5.10 `_2.12` / client 3.4.1 / broker 4.3.2** vérifiées localement le 5 décembre. Aucun sink Kafka Spark validé, aucun correctif du client embarqué revendiqué |
| Compression/transitives | Distribution conservée : Snappy **1.1.10.5**, LZ4 **1.8.0**, Zstd **1.5.5-4**, SLF4J **2.0.7**. Aucun scan transitif exhaustif ni garantie de correction ; aucun flux compressé externe autorisé |
| Hadoop **3.3.4**, **CVE-2024-23454** | RunJar reste une réserve ; temporaires privés 0700/umask 027, pas de JAR non fiable. L’usage de SparkSubmit ne prouve pas l’absence du code vulnérable |
| Hadoop natif, **CVE-2025-27821** | Pas de client HDFS C ajouté ; `NativeCodeLoader.isNativeCodeLoaded()` **false** vérifié dans le job HDFS du 5 décembre. Ce constat ne concerne pas les autres JNI tels que Snappy et ne corrige pas les JAR Hadoop |
| Parquet Avro, **CVE-2025-30065 / CVE-2025-46762** | **Module `parquet-avro` absent des 256 JAR inspectés**. Ne pas généraliser ce constat à tous les risques Parquet ; futurs essais limités au lecteur SQL natif et fichiers synthétiques produits par le projet |
| JVM/OS | Temurin corrigé 17.0.21.1+2 exécuté ; pas de scan exhaustif Debian/CPython/JAR. Image locale isolée, jobs de confiance, sans qualification publique ou multi-utilisateur |

Les règles de protocole Kafka 4.x et les POM ne suffisent pas à prouver le fonctionnement : les lectures et la reprise locales du 5 décembre apportent les preuves d’exécution décrites ici. Aucune substitution isolée d’une bibliothèque pour supprimer une alerte. L’inventaire et les hashes ne constituent pas une certification de sécurité. Les réserves HDFS/Kafka/Nginx déjà documentées restent inchangées.

## Démonstration pratique et reprise

Depuis la racine, en respectant la garde mémoire. Les arrêts suivants sont **ciblés et autorisés** ; ils ne suppriment rien :

```powershell
docker compose -f infrastructure/compose.yaml --profile hdfs --profile admin --profile kafka stop --timeout 60 hdfs-proxy kafka datanode-1 namenode
$demoId = 'demo-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
& ./infrastructure/spark/run-spark.ps1 -Mode basic -RunId $demoId -DemoSeconds 180
```

Pendant cette commande, ouvrir **http://localhost:14040** dans un autre onglet et suivre **Jobs → Stages → Tasks**, **Executors** et **SQL**. Les descriptions de jobs préparent le résumé `alpha=7; beta=3` ; SQL affiche plans et métriques, pas une table générale des résultats collectés. Les valeurs exactes sont également imprimées sur la console et dans le JSON de preuve. La fenêtre se ferme automatiquement après 180 s ; ne pas maintenir une JVM pour rendre l’UI permanente.

Contrôles reproductibles pendant la fenêtre et après sortie :

```powershell
$env:SOCIALTREND_SPARK_UI_TESTS='1'
python tests/infrastructure/test_spark_infrastructure.py SparkUIIntegrationTests -v
# Après sortie, adapter le nom affiché par run-spark.ps1 :
$env:SOCIALTREND_SPARK_PROOF_CONTAINER="socialtrend-a-spark-$demoId-basic"
python tests/infrastructure/test_spark_infrastructure.py SparkJobProofTests -v
docker compose -f infrastructure/compose.yaml --profile spark-admin stop spark-ui-proxy
```

**Procédures B/C validées séparément le 5 décembre — utiliser de nouveaux identifiants et contrôler la RAM du scénario complet :**

```powershell
# B : Kafka/proxy Spark arrêtés ; HDFS en santé ; garde 3,625 Gio au minimum.
docker compose -f infrastructure/compose.yaml --profile kafka --profile spark-admin --profile hdfs --profile admin stop kafka spark-ui-proxy hdfs-proxy
if ((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB -lt 3.625) { throw 'RAM insuffisante pour B' }
docker compose -f infrastructure/compose.yaml --profile hdfs start namenode datanode-1
& ./infrastructure/spark/run-spark.ps1 -Mode hdfs -RunId ('parquet-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))

# C : HDFS/proxies arrêtés ; Kafka healthy ; garde 3,50 Gio au minimum.
docker compose -f infrastructure/compose.yaml --profile hdfs --profile admin --profile spark-admin stop hdfs-proxy datanode-1 namenode spark-ui-proxy
if ((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB -lt 3.50) { throw 'RAM insuffisante pour C' }
docker compose -f infrastructure/compose.yaml --profile kafka start kafka
$streamId = 'stream-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
& ./infrastructure/spark/prepare-kafka-test.ps1 -RunId $streamId
& ./infrastructure/spark/run-spark.ps1 -Mode kafka-initial -RunId $streamId
& ./infrastructure/spark/prepare-kafka-test.ps1 -RunId $streamId -Resume
& ./infrastructure/spark/run-spark.ps1 -Mode kafka-resume -RunId $streamId
```

Le Streaming testé utilise un checkpoint et un sink Parquet **locaux persistants dans spark-work**, `availableNow`, données de test uniquement ; reprise vérifiée IDs 0/1/2 puis 0/1/2/3, sans doublon. Aucun groupe métier ni lecture du topic principal. Le mode `combined` prépare HDFS/Parquet et AdminClient Kafka dans la même application ; il ne remplace pas une validation du checkpoint HDFS simultané, non réalisée.

**État final de la première validation, avant la reprise ci-dessus :** trois conteneurs HDFS/Nginx d’origine running/healthy, Kafka **exited 143**, Spark et proxy UI stopped. RAM Windows libre alors **1,805 Gio**, sous 2,6875 : aucune reprise Kafka forcée. Docker affiche `unhealthy` sur le conteneur Kafka arrêté ; ce statut n’est pas présenté comme un contrôle du broker en fonctionnement. Même image, même ID et mêmes montages/configurations des quatre composants d’origine. Docker a normalisé les options DNS vides `null`/`[]` à l’arrêt Kafka : aucune valeur DNS ajoutée. Les 14 conteneurs des anciens TP sont identiques jusque dans leur état et réseau. Le fichier HDFS initial a été relu sans réécriture, SHA-256 **`55066bc948dedefdba0d3debb5be824a3f1241420c73c680dd8446b0b35bdbc7`** conservé ; trois tests ciblés HDFS **PASS** après restauration.

```powershell
# Avec HDFS/proxy actifs, ne reprendre Kafka que si le seuil combiné est satisfait.
$freeGiB = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB
if ($freeGiB -lt 2.6875) { throw 'RAM insuffisante pour reprendre Kafka avec HDFS/proxy' }
$memInfo = wsl.exe -d docker-desktop --exec cat /proc/meminfo
$available = [regex]::Match(($memInfo -join "`n"), 'MemAvailable:\s+(\d+)')
if (-not $available.Success -or [long]$available.Groups[1].Value -lt 2752*1024) { throw 'RAM Docker insuffisante' }
docker compose -f infrastructure/compose.yaml --profile kafka start kafka
docker compose -f infrastructure/compose.yaml --profile kafka ps kafka
```

Pour reconstruire ultérieurement, seulement après nouveau contrôle des ressources/budget : `fetch-artifacts.ps1`, puis `python infrastructure/spark/build-image.py`. La baseline ne doit pas être réinitialisée pour masquer une croissance disque. Le futur digest devra être vérifié avant modification du pin Compose ; une reconstruction à partir d’inputs figés n’est pas une promesse de digest identique pour des métadonnées de build variables. Les logs, inventaire, preuves et audits de cette session restent sous `infrastructure/runtime/spark/`, exclus de Git.

## Sources officielles

[Spark 3.5.10](https://spark.apache.org/docs/3.5.10/), [configuration](https://spark.apache.org/docs/3.5.10/configuration.html), [connecteur Kafka](https://spark.apache.org/docs/3.5.10/structured-streaming-kafka-integration.html), [sécurité Spark](https://spark.apache.org/security.html), [recette Apache](https://github.com/apache/spark-docker/blob/master/3.5.10/scala2.12-java17-python3-ubuntu/Dockerfile), [archives et signatures](https://archive.apache.org/dist/spark/spark-3.5.10/), [clés Apache](https://archive.apache.org/dist/spark/KEYS), [Temurin](https://github.com/adoptium/temurin17-binaries/releases/tag/jdk-17.0.21.1%2B2), [POM parent](https://repo.maven.apache.org/maven2/org/apache/spark/spark-parent_2.12/3.5.10/spark-parent_2.12-3.5.10.pom), [POM connecteur](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.pom), [migration Kafka 4.3](https://kafka.apache.org/43/getting-started/upgrade/), [avis Hadoop](https://hadoop.apache.org/cve_list.html). Les fiches CNA des sept alertes de phase 1 restent référencées dans [la matrice](compatibility-matrix.md) ; aucune réserve n’est levée par simple changement documentaire.
