# Proposition integration-lite — tâche 2.5

**Suite autorisée :** le profil initial ci-dessous reste historiquement refusé. Une alternative par groupes, avec MongoDB à 1 024 Mio, a ensuite réussi la validation fonctionnelle locale : [29 PASS, simultanéité complète non exécutée](integration-setup.md). Les mesures et échecs initiaux sont conservés sans être requalifiés rétroactivement.

## Statut et périmètre

**Autorisé, implémenté et essayé ; qualification refusée sur MongoDB**, 5 décembre 2026. Cette note conserve le dimensionnement initial et le protocole explicitement approuvés ensuite par l’utilisateur. Aucun téléchargement d’artefact, aucune installation supplémentaire ni image reconstruite. Les 93 critères individuels, cinq critères d’intégration PASS antérieurs et sept tests préparatoires sont conservés. [Résultats réels et tableau actualisé des 30 critères](integration-setup.md) : démarrages HDFS/Kafka réussis, MongoDB non qualifié, Spark/pipeline non exécutés.

Dimensionnement initial : **2 816 Mio de plafonds complets + 1 024 Mio de marge = 3,75 Gio** à froid. Après arrêt ciblé de MongoDB/relais, l’admission a fini par passer trois mesures stables. La surveillance a ensuite relevé un pic MongoDB **640/640 Mio**, `memory.events.max=253`, sans OOM-kill, et arrêté proprement les services. Le candidat ne satisfait donc pas le contrat de qualification ; aucune limite ni métrique n’a été changée pour faire passer cet essai.

## Diagnostic ciblé et limites des preuves

Relevé actuel en lecture seule : Windows **15,714714 Gio** au total, **3,628521 Gio** disponibles ; capacité Docker **8 172 457 984 octets**, `MemAvailable` Linux **7 047 976 Kio**. Swap Linux libre **2 097 152 / 2 097 152 Kio**, PSI mémoire VM `some/full avg10=0.00`. MongoDB healthy et relais actifs ; les autres composants restent arrêtés. Aucun test des 93 critères n’est répété.

| Composant | Plafond normal | Observations conservées | Portée de la preuve |
| --- | ---: | --- | --- |
| NameNode | 512 Mio, heap max 256 Mio | Environ 236,7–265,9 Mio dans les relevés Spark/HDFS | Échantillons, pas pic continu ni charge intégrée |
| DataNode | 384 Mio, heap max 192 Mio | Environ 162,1–172,6 Mio | Même réserve |
| Kafka | 768 Mio, heap max 384 Mio, direct 128 Mio | 243–332,9 Mio selon les essais | Inclure les JVM CLI/healthcheck ; pas de pic intégré connu |
| Spark | 1 792 Mio, heap driver 768 Mio, direct 128 Mio | Basic 489,6–546,1 ; HDFS 550,7 ; reprise Kafka 611,6 Mio | Essais différents, ne pas les sommer comme un maximum simultané |
| MongoDB | 640 Mio, cache WT max effectif 262 Mio | `docker stats` actuel 200,4 Mio | Compteur retraitant une partie du cache |
| Relais MongoDB | 64 Mio | `docker stats` actuel 16,52 Mio | Facultatif, absent du calcul lite |

Sources des mesures antérieures : [Spark](spark-setup.md), [Kafka](kafka-setup.md), [MongoDB](mongodb-setup.md). Le cache WiredTiger est une composante de la mémoire de `mongod`, pas la limite du conteneur. Les processus mongosh des healthchecks, les connexions, le journal, le cache de fichiers et la mémoire native doivent aussi tenir dans le plafond.

Lecture cgroup v2 des **conteneurs actuellement actifs**, sans remise à zéro :

| Compteur | MongoDB | Relais MongoDB |
| --- | ---: | ---: |
| `memory.current`, octets | 300 425 216 | 27 901 952 |
| `memory.peak`, octets | **493 834 240**, soit **470,957 Mio** | 31 752 192 |
| `anon`, octets | 96 059 392 | 11 644 928 |
| `file`, octets | 198 135 808 | 12 189 696 |
| `inactive_file`, octets | 84 221 952 | 9 031 680 |
| `memory.events` | `max=oom=oom_kill=0` | `max=oom=oom_kill=0` |
| `memory.swap.current` | 0 | 0 |
| PSI mémoire cgroup | `some/full avg10=0.00` | `some/full avg10=0.00` |

Le pic est celui enregistré par le noyau pour l’incarnation courante du cgroup ; il ne représente pas toutes les sessions historiques. Contrairement aux seuls échantillons Docker, il justifie de **conserver MongoDB à 640 Mio** : le pic connu représente déjà **91,98 % de 512 Mio**. Diminuer ce serveur à 512 Mio pour gagner 128 Mio serait un mauvais premier choix.

[Docker documente le retrait du cache dans son affichage Linux](https://docs.docker.com/reference/cli/docker/container/stats/). La [documentation cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html) définit charge, pic, événements et pression ; certains champs de `memory.stat` se recouvrent. Ne pas additionner aveuglément `file` et `shmem`, ni assimiler le RSS, le heap et `memory.current`. La mémoire VM/WSL, les caches récupérables et la mémoire Windows libre ne sont pas interchangeables.

## Audit des gardes : conservatisme et double comptage

`run_integration.py:required_mib` réclame systématiquement **4 096 Mio de cœur + 1 024 Mio de marge**, puis les plafonds des services supplémentaires et 512 Mio si Compass est détecté. Il ne distingue pas les services du cœur actifs de ceux restant à lancer. `run-spark.ps1` additionne également les plafonds complets des services actifs à Spark et à la marge. Ces gardes sont conservatrices ; elles ne prouvent pas que cette quantité de RAM reste réellement à allouer à chaque étape.

La RAM libre observée a déjà diminué avec les allocations résidentes des services actifs. Réclamer ensuite à nouveau leur plafond complet recompte leur consommation existante ; le besoin pertinent est la croissance encore possible jusqu’au plafond. Cela vaut également pour Compass déjà ouvert. Toutefois, **retrancher directement les 200,4 Mio de `docker stats` de la garde Windows ne constitue pas une correction fiable** : caches récupérables et résidence dans la VM empêchent cette équivalence.

Formule de référence, pour un même domaine mémoire seulement :

```text
besoin supplémentaire = marge système
                      + somme(plafonds des services à démarrer)
                      + somme(max(0, plafond actif - charge déjà comptabilisée))
```

La charge créditée doit être mesurée dans le domaine comparé, sans créditer un cache déjà inclus dans `MemAvailable`. Un crédit Windows dérivé directement d’un compteur Linux n’est pas établi ici. Un crédit inconnu vaut zéro, jamais une estimation optimiste. Cette formule décrit le problème ; elle n’est pas introduite dans la garde normale.

**Stratégie retenue pour qualifier lite : admission à froid, puis montée progressive surveillée.** Arrêter proprement les services SocialTrend concernés, garder Docker Desktop/WSL inchangés, mesurer la mémoire réellement récupérée et admettre une seule fois le budget complet lite. Ne pas réappliquer ce budget complet à la RAM libre déjà consommée après chaque démarrage. Les étapes suivantes distinguent les plafonds restant à lancer et surveillent la réserve disponible ainsi que la croissance des services actifs. Le contrôle initial ne réserve pas physiquement la RAM : une activité externe ultérieure peut imposer l’arrêt du test, même après admission.

Les limites normales et leurs gardes restent inchangées et utilisées par défaut. Aucun mode « ignorer la garde », aucune réduction du Gio de marge, aucune remise à zéro des baselines. Corriger le comptage ne suffit pas à démontrer que le profil normal tient actuellement en mémoire.

## Paramètres proposés

| Service | Normal RAM / CPU | integration-lite RAM / CPU | Heap ou cache proposé | Justification et réserve |
| --- | --- | --- | --- | --- |
| NameNode | 512 Mio / 0,50 | **384 Mio / 0,50** | Heap min 64, max **192 Mio** | Petit namespace technique ; 192 Mio hors heap, à qualifier avec santé et accès HDFS |
| DataNode | 384 Mio / 0,50 | **256 Mio / 0,50** | Heap min 32, max **128 Mio** | Un client et peu de blocs ; 128 Mio hors heap, pic inconnu à mesurer |
| Kafka KRaft combiné | 768 Mio / 1,00 | **512 Mio / 0,75** | Heap min 64, max **256 Mio** ; direct **64 Mio** | Six événements, deux partitions conservées ; 256 Mio hors heap doivent aussi absorber CLI et healthcheck, point sensible du candidat |
| Spark local | 1 792 Mio / 2,00 | **1 024 Mio / 1,00** | Driver **512 Mio** ; direct **64 Mio** | 512 Mio hors heap pour Python, JVM native, bibliothèques et caches ; aucune garantie fondée sur le seul échantillon 611,6 Mio |
| MongoDB | 640 Mio / 0,50 | **640 Mio / 0,50**, inchangé | Cache WT **0.256**, max effectif 262 Mio | Pic courant 470,957 Mio : préserver le plafond et le healthcheck authentifié |
| **Total** | **4 096 Mio / 4,50** | **2 816 Mio / 3,25** | Heaps non additionnés une seconde fois | **Gain de plafonds : 1 280 Mio**, pas gain de RAM hôte mesuré |

Kafka reste le seul broker/controller existant, sans ZooKeeper, port public, nouvelle dépendance ni nouvelle image. Aucun changement de réplication, rétention, taille de message ou sécurité pour gagner de la mémoire. Exécuter les CLI une par une ; conserver le healthcheck. La limite inclut toutes les JVM du conteneur, pas seulement le broker.

Spark : `local[1]`, `spark.default.parallelism=1`, `spark.sql.shuffle.partitions=1`, `--driver-memory 512m`, `spark.executor.memory=512m`, `spark.ui.enabled=false`, résultat driver borné à `1m`, processeur actif JVM limité à 1. En local, l’exécution partage la JVM du driver : **pas de JVM executor de 512 Mio à ajouter**. Les deux partitions Kafka restent lues séquentiellement. Les transformations du scénario utilisent les fonctions SQL natives, pas une UDF Python ; le driver Python/PyMongo et un éventuel worker doivent néanmoins tenir dans les 512 Mio hors heap. Ne pas présenter `spark.python.worker.memory` comme une limite RSS générale : c’est un seuil de spill pour certaines agrégations.

Aucun paramètre `spark.testing.*`, aucune suppression de la réserve interne Spark, aucun plafonnement agressif du metaspace. Garder Snappy et le tmpfs privé avec ses protections actuelles ; ne pas réintroduire l’échec JNI `noexec` déjà corrigé.

### Bornes officielles vérifiées

- **Spark 3.5.10** : le [code officiel de UnifiedMemoryManager](https://github.com/apache/spark/blob/v3.5.10/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala), contrôlé également via sa source brute, réserve 300 Mio dans le heap et impose au moins **450 Mio** de mémoire JVM disponible. Un heap de **512 Mio** dépasse ce seuil, mais la valeur effective `Runtime.maxMemory()` devra être vérifiée sans contourner le contrôle. À fraction par défaut 0,6, mémoire unifiée nominale : **(512 − 300) × 0,6 = 127,2 Mio**, pas 512 Mio disponibles aux agrégations.
- La [configuration Spark 3.5.10](https://spark.apache.org/docs/3.5.10/configuration.html) distingue heap et overhead. Le minimum de 384 Mio de `memoryOverhead` décrit les gestionnaires de cluster concernés, pas une réservation automatique en mode local. Le candidat garde **512 Mio réels hors heap** dans son plafond Docker ; un éventuel processus Python reste inclus.
- **Kafka 4.3.2** : le [lanceur officiel](https://github.com/apache/kafka/blob/4.3.2/bin/kafka-server-start.sh) utilise par défaut un heap de 1 Gio. Ce défaut n’est pas un minimum de démarrage documenté ; le profil normal a déjà validé 384 Mio. Aucun minimum universel officiel de RAM conteneur/heap pour ce micro-scénario KRaft n’a été trouvé dans les sources consultées. **256/512 Mio restent expérimentaux**, sans revendication de dimensionnement de production ; si JVM, CLI ou quorum échouent, le candidat est rejeté.
- **MongoDB 8.0** : la [borne officielle du cache WiredTiger](https://www.mongodb.com/docs/v8.0/reference/configuration-options/#mongodb-setting-storage.wiredTiger.engineConfig.cacheSizeGB) est **0.256** au minimum ; le cache n’est pas la mémoire totale du serveur. Cache et limite 640 Mio sont conservés. Ne pas abaisser le cache à 128 Mio ni désactiver journal/authentification pour faire tenir l’essai.
- **HDFS** : aucune borne totale de conteneur garantissant ce namespace n’est établie par une documentation officielle consultée. Les tailles réduites sont des hypothèses de qualification, pas des minima certifiés Hadoop.

## Seuils et progression proposés

Interfaces absentes du calcul : proxies HDFS/Spark/MongoDB arrêtés, Spark UI désactivée, Compass non utilisé pendant le calcul. Ne pas fermer automatiquement d’application Windows ; vérifier son absence avant d’admettre le scénario sans interface. Si Compass reste actif, ne pas annoncer le scénario sans GUI ni retirer sa réserve arbitrairement : reporter cet essai ou le budgéter séparément. Aucun changement de services Windows ou paramètres WSL.

Départ à froid, aucun des cinq conteneurs du scénario actif :

```text
Plafonds lite             384 + 256 + 512 + 1 024 + 640 = 2 816 Mio
Marge système inchangée                                 1 024 Mio
Admission Windows et Docker disponibles                 3 840 Mio = 3,75 Gio
Admission normale sans interfaces, inchangée             5 120 Mio = 5 Gio
```

Les **3,423 Gio** annoncés avec MongoDB actif ne sont pas directement comparables au seuil à froid. Le relevé présent **3,628521 Gio** n’atteint pas encore 3,75 Gio à froid ; ne pas lui ajouter théoriquement la RAM de MongoDB pour conclure PASS. Un arrêt ciblé peut rendre le candidat admissible, mais seule une nouvelle mesure peut le confirmer, sans nettoyage Windows/WSL.

Après admission complète, les paliers servent à éviter de réclamer deux fois toute la mémoire déjà engagée :

| État atteint | Plafonds déjà engagés | Plafonds restant à démarrer | Plancher libre de progression, marge + restants |
| --- | ---: | ---: | ---: |
| Aucun | 0 Mio | 2 816 Mio | **3,75 Gio**, admission complète |
| NameNode stable | 384 Mio | 2 432 Mio | **3,375 Gio** |
| DataNode stable | 640 Mio | 2 176 Mio | **3,125 Gio** |
| Kafka stable | 1 152 Mio | 1 664 Mio | **2,625 Gio** |
| MongoDB stable | 1 792 Mio | 1 024 Mio | **2 Gio** |
| Spark actif, ensemble complet | 2 816 Mio | 0 Mio | **1 Gio** de réserve minimale |

Ces planchers **ne garantissent pas à eux seuls** la croissance future des services déjà actifs : l’admission à froid du budget complet est obligatoire, leurs consommations continuent d’être surveillées, les pics par cgroup restent bornés et toute pression déclenche un arrêt. Un lancement « à chaud » sans admission préalable n’utilise pas ce tableau pour ignorer la mémoire restante des services actifs. Toute interruption du protocole ou modification extérieure importante exige une nouvelle admission. Docker `MemAvailable` et Windows sont contrôlés séparément ; le swap n’est jamais ajouté au budget.

## Protocole de qualification à implémenter après décision

1. **Inventaire et admission** : conserver états, images, montages, identifiants de namespace/cluster et preuves ; contrôler les deux gardes disque historiques, 32 Mio des dépendances déjà installées et réserve C: 12 Gio. Arrêt gracieux ciblé des seuls services SocialTrend nécessaires, sans suppression. Trois mesures d’admission sur 15 secondes doivent satisfaire le seuil froid. Pas de démarrage si cette condition échoue.
2. **Paliers individuels** : démarrer le NameNode puis le DataNode lite, attendre santé et stabilité ; ajouter Kafka puis MongoDB, observer chaque palier au moins 30 secondes et au moins un healthcheck effectif. Mesurer avant chaque démarrage et vérifier la croissance depuis le palier précédent. Aucun message produit pendant cette phase.
3. **Admission Spark** : lancer une seule SparkSession lite, vérifier heap effectif et limites, puis le scénario imposé de six messages. Conserver un budget pour les CLI et healthchecks simultanés ; ne pas désactiver ces contrôles pour réussir le test. Durée bornée actuelle conservée, pas d’exécution indéfinie.
4. **Intégration** : cinq IDs, trois agrégats, relecture Parquet, écritures et lectures MongoDB authentifiées, comparaison exacte, répétition des mêmes upserts. Le test préparatoire simulé ne remplace pas cette preuve réelle.
5. **Reprise** : arrêter proprement le traitement, conserver HDFS/Kafka/MongoDB, relancer Spark avec même run ID et checkpoint HDFS ; vérifier query ID, fichiers de checkpoint, offsets et absence de nouveaux documents. Pas de nouvelle production ni réinitialisation du checkpoint.
6. **Clôture** : collecter mesures finales, logs, événements mémoire et preuves ; arrêter les services lite proprement. Reprendre seulement les services normaux initialement actifs lorsque leurs gardes normales passent ; sinon documenter précisément l’état laissé et la procédure de reprise. Vérifier ressources et données conservées avant de mettre à jour les critères réellement exécutés.

### Mesures et critères d’arrêt

Collecte légère sans Prometheus/Grafana ni dépendance ajoutée : `memory.current`, `memory.peak`, `memory.stat`, `memory.events`, `memory.swap.current` et PSI cgroup ; `docker stats`, `State.OOMKilled`, sorties et logs JVM ; `MemAvailable`/swap/PSI de la VM ; mémoire Windows disponible. Échantillonnage proposé 1 seconde côté cgroup, 2 secondes côté hôte. Lire le pic noyau **avant l’arrêt du conteneur**, car le cgroup peut disparaître. Ne pas remettre les compteurs historiques à zéro.

En complément, distinguer heap utilisé/engagé, buffers directs et mémoire de processus via les outils JDK déjà présents quand disponibles ; suivre les processus Python et leur RSS. Un delta RSS−heap n’est qu’une approximation de la mémoire native. Ne pas activer NMT détaillé par défaut : son surcoût fausserait ce profil réduit. Tous les outils de contrôle doivent tenir dans les plafonds ou la marge, sans nouveau conteneur de monitoring.

Règles proposées, à tester aussi sur des mesures simulées avant un essai réel :

- Alerte à **80 %** d’un plafond ; suspendre le palier suivant. Qualification retenue seulement si le pic de chaque conteneur reste **strictement sous 85 %** et si les healthchecks passent durant les opérations. Au-delà, résultat insuffisant, même sans OOM.
- Arrêt préventif à **90 %** de la limite, nouvelle erreur `memory.events.max`, OOM/kill, erreur heap/direct/metaspace, crash ou perte durable de santé/quorum. Un pic bref peut être vu après coup via `memory.peak` : un script ne garantit pas d’intercepter tout pic avant le noyau.
- Alerte si Windows ou VM passent sous **1,25 Gio libres** ; aucun nouveau palier. Arrêt préventif à **1,125 Gio**, avant la réserve de 1 Gio, sans baisse de cette réserve. Les limites de progression du tableau s’appliquent en plus.
- Arrêt si PSI `full avg10 >= 1 %` ou `some avg10 >= 5 %` persiste 10 secondes, ou si le swap VM croît. Ce sont des seuils expérimentaux de qualification, pas des minima officiels ; une métrique indispensable inaccessible entraîne un refus de progression.
- Sur refus : aucune nouvelle production ; arrêt contrôlé Spark d’abord, puis Kafka, MongoDB, DataNode et NameNode si nécessaire pour rétablir la réserve, avec les délais de grâce existants. La surveillance continue pendant l’arrêt. Aucun `kill -9` automatique, aucun contournement d’un arrêt trop lent, aucune suppression de données ou conteneurs.

## Isolation du profil et fichiers concernés

Un simple profil Compose ne change pas les valeurs d’un service déjà créé. Réutiliser `compose up` avec des limites différentes pourrait recréer les conteneurs validés : **ce n’est pas la stratégie proposée**.

Créer ultérieurement un fichier distinct `infrastructure/compose.integration-lite.yaml` avec cinq services `namenode-lite`, `datanode-lite`, `kafka-lite`, `mongodb-lite`, `spark-integration-lite`, projet **socialtrend-a**, profil explicite **integration-lite**. Réutiliser les images épinglées et les volumes nommés existants, avec conteneurs normaux conservés mais arrêtés. Garder les noms DNS internes attendus par les configurations via des alias de réseau, attribués seulement aux instances lite actives. Aucun démarrage simultané normal/lite, aucun partage concurrent d’un volume de stockage.

Le futur lanceur doit vérifier **les volumes réellement montés par tous les conteneurs actifs**, pas seulement les noms de services, et refuser tout détenteur concurrent. Même protection pour `/work` Spark, ports et alias DNS ; pas de `--profile '*'` pour exécuter lite. Arrêter le profil ne doit supprimer aucun conteneur ni volume, et le retour au normal doit utiliser ses configurations originales intactes.

Réutiliser les protections de bootstrap/reformatage, UID, capacités, racine et montages en lecture seule, permissions HDFS 750/700, SCRAM, journaux bornés, absence de ports et réseau backend interne. Le client Spark reçoit seulement les secrets writer/reader ; les montages de secrets du serveur MongoDB restent identiques au normal. Ne pas modifier `server.properties` ou `mongod.conf` existants ; les seules options réduites passent par les environnements/arguments et la configuration Spark propre au profil. Aucun des trois relais n’appartient au profil lite.

| Fichier concerné à l’implémentation future | Changement envisagé, pas réalisé |
| --- | --- |
| `infrastructure/compose.integration-lite.yaml` | Nouveaux services et limites dédiées ; références explicites aux volumes/réseau/secrets existants |
| `infrastructure/integration/run_integration.py` | Sélection explicite normal/lite, admission par étapes et refus de double montage ; voie normale inchangée |
| `infrastructure/integration/monitor_memory.py` | Surveillance bornée, événements, pression et arrêt gracieux |
| `infrastructure/integration/spark-lite.conf` | Options Spark propres au candidat ; configuration normale intacte |
| `tests/infrastructure/test_integration_lite.py` | Calculs actifs/restants, cache non crédité arbitrairement, refus des métriques manquantes, alias/volumes exclusifs, arrêt simulé |
| `docs/integration-setup.md`, `docs/infrastructure-sizing.md`, `docs/technical-decisions.md` | Décision et résultats réellement exécutés après validation du candidat |

`technical_pipeline.py` et les installations PyMongo restent réutilisés ; une adaptation de paramètres ne doit ni changer les six données, ni retirer les assertions, ni transformer les sorties en données métier.

## Si la qualification échoue

Ne pas réduire davantage les heaps ou le Gio de marge par essais successifs non budgétés. Si Kafka dépasse les limites lite avec son healthcheck, un plafond supérieur exigerait un nouveau calcul et peut rendre le scénario simultané inadmissible. Même règle pour Spark, NameNode et DataNode.

Alternative locale réaliste : validation technique **par phases**, sous les mêmes limites lite qualifiées. Phase A : HDFS + Kafka + Spark, plafonds **2 176 Mio**, admission froide **3,125 Gio**. Terminer le Streaming et son checkpoint HDFS, puis arrêter Kafka proprement. Phase B : HDFS + Spark + MongoDB, plafonds **2 304 Mio**, admission froide **3,25 Gio** ; relire les trois résultats HDFS et effectuer les upserts. Réadmettre chaque phase après mesure, sans crédit fictif de RAM. Cela requiert une adaptation explicite du scénario et **ne valide pas** le critère des quatre technologies simultanées ni une double écriture simultanée dans le callback original.

Si même ces phases ne passent pas, conserver les preuves et reporter la validation simultanée à un environnement disposant réellement de plus de RAM, sans migration ou dépense engagée ici. Aucun travail de phase 3.

## Résultat de cette mission

Le profil séparé, le lanceur, la surveillance et les dix tests lite sont implémentés. La garde normale reste intacte ; le producteur accepte seulement un exécuteur de commandes optionnel pour être surveillé, sans changement de son comportement par défaut. La qualification réelle a atteint HDFS, Kafka puis MongoDB, dont le pic et les événements de limite imposent le rejet. Les conteneurs sont conservés et arrêtés. Aucun message du scénario, aucune écriture Parquet/agrégat ni checkpoint 2.5 ; aucune validation simultanée. Une simple validation par phases ne corrige pas ce pic **par conteneur** MongoDB. Voir [les preuves, les incidents corrigés, les mesures et les limites](integration-setup.md).
