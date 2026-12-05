# Historique de la qualification 2.5 avant validation par groupes

Ce document conserve le guide et les constats ant?rieurs. **Le bilan courant et les commandes valid?es sont dans [integration-setup.md](integration-setup.md).** Les ?checs ci-dessous ne sont pas effac?s par la validation fonctionnelle ult?rieure.

---

# Intégration technique — tâche 2.5

## État au 5 décembre 2026

**Profil integration-lite explicitement autorisé puis implémenté et essayé** : [dimensionnement et protocole](integration-lite-proposal.md). Qualification refusée au démarrage de MongoDB ; les cinq PASS d’intégration antérieurs et les sept tests préparatoires sont conservés. Les résultats réels figurent ci-dessous.

**Bilan actuel : 7 PASS, 2 FAIL, 21 NON EXÉCUTÉS ; aucun pipeline exécuté.** La qualification lite a passé l’admission Windows/Docker, puis échoué sur le pic et les événements de limite de MongoDB. Les 93 critères individuels restent acquis historiquement, sans être rejoués ni assimilés à une preuve d’intégration simultanée. Départ Git de l’audit propre, `HEAD c9e1756`, écart avec `origin/main` : `0 0` ; modifications antérieures conservées.

Le blocage de décision sur PyMongo est levé par autorisation explicite de l’utilisateur, enveloppe maximale **32 Mio**. Les deux roues sont installées localement, sans reconstruction d’image. **Historique avant lite** : garde normale refusée à **2,922333 Gio / 5,5625 Gio requis**, MongoDB/relais/Compass actifs ; un conteneur de vérification Python conservé. **État après qualification lite** : tous les services SocialTrend sont arrêtés, conteneurs et données conservés. MongoDB normal et son relais ont été arrêtés comme demandé et ne sont pas restaurés automatiquement après le refus de qualification à 640 Mio.

Les sections « Scénario » décrivent le traitement préparé, pas des résultats obtenus. Aucun événement de ce scénario produit, aucun résultat Parquet/MongoDB ni checkpoint HDFS 2.5 créé. La phase 3 reste hors périmètre.

### Qualification expérimentale integration-lite : résultats réels

Images, volumes, cache WiredTiger et sécurité réutilisés sans téléchargement ni reconstruction. Le fichier Compose séparé et sa configuration effective respectent **384/256/512/1 024/640 Mio**, soit **2 816 Mio**, zéro port hôte et réseau backend interne. Le profil normal est intact. Les instances lite ont des noms distincts et ne montent les volumes qu’après refus de tout détenteur actif concurrent. Les anciens conteneurs ne sont pas recréés.

Trois tentatives conservées sous `infrastructure/runtime/integration/lite/`, hors Git :

- **lite-20261205-a** : admission refusée à **2,971 Gio Windows**, aucun conteneur créé.
- **lite-20261205-b** : admission passée, NameNode lancé puis arrêté à cause d’une erreur du moniteur (`docker top` sans colonne PID). Cette erreur de notre outil est corrigée, couverte par un test ; le conteneur est conservé, aucune qualification attribuée à cet essai.
- **lite-20261205-c** : trois mesures d’admission sur 15 s, Windows **3,773–3,842 Gio**, Docker **6,829–6,832 Gio**, swap zéro. NameNode, DataNode et Kafka healthy, stables au moins 30 s chacun. Arrêt préventif durant le démarrage de MongoDB ; Spark jamais lancé.

| Service | Limite | Pic cgroup enregistré | Pourcentage | CPU max échantillonné | Résultat de ce palier |
| --- | ---: | ---: | ---: | ---: | --- |
| NameNode lite | 384 Mio | **285,988 Mio** | 74,48 % | 57,76 % | Santé/stabilité PASS ; heap max 192 Mio observé |
| DataNode lite | 256 Mio | **174,551 Mio** | 68,18 % | 53,94 % | Santé/stabilité PASS ; heap max 128 Mio observé |
| Kafka lite | 512 Mio | **425,133 Mio** | 83,03 % | 81,04 % | Santé/stabilité PASS, alerte 80 % ; pas de production testée |
| MongoDB lite | 640 Mio | **640 Mio** | **100 %** | 52,23 % | **FAIL**, seuil 90 % dépassé et `memory.events.max=253` |
| Spark lite | 1 024 Mio | NON MESURÉ | — | — | NON EXÉCUTÉ |

CPU : 100 % correspond à un cœur, pas au poste complet. Les valeurs sont des maxima d’intervalles issus de `cpu.stat`, avec effets de quota par périodes et de synchronisation des lectures ; pas des pics CPU continus. Les pics mémoire viennent de `memory.peak`, pas des seuls échantillons `docker stats`. Intervalle maximal observé du collecteur : **1,406 s** ; un pic peut franchir plusieurs seuils entre deux lectures.

Minimum pendant la qualification : **2,435497 Gio Windows**, **5,954784 Gio Docker**, au-dessus de l’arrêt hôte à **1,125 Gio**. Swap VM et conteneurs zéro. **Aucun OOM ni OOM-kill** : les quatre compteurs `oom/oom_kill` et les états `OOMKilled` sont à zéro/faux ; aucun `OutOfMemoryError` JVM détecté dans les logs. `memory.events.max` indique des tentatives à la limite avec reclaim ; cela n’équivaut pas à un OOM-kill, mais viole les critères de qualification autorisés.

PSI `some/full avg10` observés : **0,00** dans la VM et les quatre cgroups. Les flags JVM confirment les heaps NameNode 192 Mio, DataNode 128 Mio et Kafka 256 Mio/direct 64 Mio ; le healthcheck Kafka expose aussi son heap CLI de 64 Mio. Logs GC collectés. Le journal serveur MongoDB confirme le stockage existant sans reset et `cache_size=262M`. La télémétrie Python/Spark est préparée mais **non exécutée**, le palier Spark n’ayant pas été atteint. Un avertissement CLI sur `docker stop --time` a été corrigé en `--timeout`, sans changement des délais de grâce ; quelques lectures concurrentes de télémétrie pendant l’arrêt signalent un conteneur déjà arrêté, sans modifier la cause de refus ni les états finaux.

À la lecture suivant le pic MongoDB, `memory.current=499 363 840`, `file=420 241 408`, `anon=73 736 192` octets. La charge de cache de fichiers est donc importante ; la part exacte du pic transitoire imputable au chargement du serveur, à son bootstrap et aux autres processus n’est pas isolée. Le cache WiredTiger n’a pas été changé. **Ne pas exclure le cache ou augmenter la limite pour transformer cet échec en PASS.** La validation par phases ne résout pas à elle seule un dépassement du plafond d’un conteneur.

La marge de 1 Gio et l’arrêt à 1,125 Gio restent cohérents avec le contrat : avec 85 % des 2 816 Mio de plafonds, l’admission à 3,75 Gio laisse théoriquement **1,4125 Gio** ; à 90 %, **1,275 Gio**. Cela ne garantit pas l’interception d’une allocation instantanée : l’essai a justement enregistré un pic bref à la limite. La surveillance l’a détecté puis a interrompu la progression sans lancer Spark ni produire de données.

Arrêt contrôlé des quatre services : NameNode/DataNode/Kafka **143**, MongoDB **0**, sans OOM-kill ; logs MongoDB « shutdown checkpoint ... successfully » et « mongod shutdown complete ». Conteneurs conservés. Propriétés persistantes HDFS vérifiées après arrêt : `namespaceID=1418481694`, `clusterID=CID-socialtrend-a-hdfs`, et les six propriétés VERSION conformes aux preuves 2.1 ; Kafka conserve `cluster.id=4owjIvk-TKOSyAijAvDUcg`. Aucun message de formatage détecté. Une première lecture du VERSION utilisait un chemin incomplet ; lecture corrigée sous `name/namespace/current/VERSION`, sans écriture.

Préservation après essai c : **31 conteneurs préexistants** au début de cet essai inchangés en configuration et état, quatre nouveaux conteneurs arrêtés ; l’essai b ajoute séparément son NameNode conservé. Images, volumes, réseaux et empreintes des deux baselines historiques inchangés. Les anciens TP ne sont pas modifiés. Contrôle disque de clôture : C: **154 722 455 552 octets libres**, variation historique Spark **2,265091 Gio**, MongoDB **2,693260 Gio**, gardes 2,9 Gio / réserve 12 Gio PASS ; variation globale non attribuée exclusivement au projet.

**Tests : 17 PASS** — les sept préparatoires conservés/rejoués et dix tests lite (frontières, réserve, pics, swap/OOM, métriques manquantes, exclusivité des volumes, configuration effective et régression PID). Scripts compilés. Les tests ne remplacent pas le pipeline réel.

### Résultats réels de la reprise autorisée

- PyMongo **4.20.2** et dnspython **2.9.2** : tailles et SHA-256 des deux roues conformes aux empreintes officielles ci-dessous ; aucune dépendance supplémentaire. Requête OSV par version exacte : aucun avis retourné, contrôle non exhaustif.
- Installation par extraction contrôlée des wheels Linux dans `infrastructure/runtime/integration/vendor/`, hors Git ; aucune installation globale Windows, aucun cache pip, aucun remplacement de JAR ni image reconstruite.
- Inventaire roues + fichiers extraits : **6 374 063 octets, 6,079 Mio**, sur **33 554 432 octets autorisés**. C: libre avant/après installation : **154 775 330 816 / 154 768 203 776 octets**, variation globale **7 127 040 octets**, non entièrement attribuable au projet. Baselines historiques Spark/MongoDB inchangées ; gardes PASS.
- Dans l’image Spark conservée : Python **3.11.18**, PyMongo **4.20.2**, dnspython **2.9.2**, extension C BSON effectivement chargée. Conteneur `socialtrend-a-integration25-dependencies-20261205164846`, **256 Mio / 0,25 CPU**, réseau backend seul, aucun port, secrets writer/reader seuls montés en lecture seule. Sortie **0** ; conteneur conservé. Ce contrôle Python ne démarre pas une SparkSession.
- Connexion SCRAM authentifiée des comptes **writer et reader**, accès en lecture à `spark_records` et index unique `technical_spark_unique` vérifiés. **Aucune écriture** : les agrégats 2.5 ne sont pas encore créés. Le driver est qualifié pour cet essai local borné, sans qualification générale de production ni garantie d’absence de vulnérabilité.
- **7 tests automatisés PASS** : deux contrôles Compose conservés, cinq nouveaux tests hors ligne (jeu imposé, identifiants dangereux, marges des proxies/Compass, replay d’upserts simulé, conflit conservé). Compilation Python et aide CLI passent. Les tests simulés ne prouvent pas l’idempotence réelle de MongoDB ni le checkpoint HDFS.
- Garde exécutée par `run_integration.py check` : **refus attendu, code 1**, avant toute mutation de services. Docker disponible **6,713421 Gio / 5,0625 Gio requis** ; Windows **2,922333 / 5,5625 Gio** avec Compass. Aucun arrêt Windows ni abaissement de seuil tenté.
- Échantillon de clôture ultérieur : Windows **3,767250 Gio libres**, C: **154 760 998 912 octets libres** ; MongoDB **199,6 Mio / 0,30 % CPU**, relais **16,61 Mio / 0,01 % CPU**. Cette amélioration ne satisfait toujours pas les seuils. Les 29 conteneurs initiaux, 12 identifiants d’images, 15 volumes, 8 réseaux et les empreintes des deux baselines historiques sont inchangés ; seul le conteneur de contrôle autorisé est ajouté, sans OOM.

Preuves locales ignorées : `dependencies-installed.json`, `dependencies-runtime.json`, `guard-after-install.txt` sous `infrastructure/runtime/integration/`. Les 32 Mio concernent les dépendances ; les gardes historiques et la réserve hôte restent applicables au scénario complet.

## Qualification ciblée Spark–MongoDB

La fiche CNA officielle [CVE-2026-144282](https://www.cve.org/CVERecord?id=CVE-2026-144282), contrôlée via [son API JSON](https://cveawg.mitre.org/api/cve/CVE-2026-144282), inclut les versions 10.0.0–10.0.5, 10.1.0–10.1.1, 10.2.0–10.2.3, 10.3.0, 10.4.0–10.4.1, 10.5.0, 10.6.0–10.6.2, **10.7.0**, 11.0.0–11.0.2 et 11.1.0.

L’exposition documentée concerne un catalogue Spark configuré avec une URI contenant des identifiants : un utilisateur disposant des privilèges SQL nécessaires peut lire ces secrets via `SHOW TBLPROPERTIES`. Ce n’est pas un contournement de l’authentification MongoDB. Éviter le catalogue et les URI contenant des secrets réduit ce chemin d’exploitation, sans corriger le paquet.

Le suivi officiel [SPARK-470](https://jira.mongodb.org/browse/SPARK-470), interrogé par l’API Jira publique, est **Closed / Fixed**, avec version corrigée **11.2.0**, publiée le **3 décembre 2026**. L’absence de champ « solution » dans la fiche CNA ne signifie donc pas absence de correctif.

| Artefact | Vérification officielle | Décision pour cette tâche |
| --- | --- | --- |
| Connecteur `_2.12:10.7.0` | Dernière version publiée dans les [métadonnées Maven Scala 2.12](https://repo.maven.apache.org/maven2/org/mongodb/spark/mongo-spark-connector_2.12/maven-metadata.xml) ; version affectée par la CVE | Ne pas installer/exécuter pour cet essai |
| Connecteur `_2.13:11.2.0` | [POM disponible](https://repo.maven.apache.org/maven2/org/mongodb/spark/mongo-spark-connector_2.13/11.2.0/mongo-spark-connector_2.13-11.2.0.pom), correctif SPARK-470 | Incompatible avec le Spark/Scala conservé |
| Connecteur `_2.12:11.2.0` | POM demandé à Maven Central : HTTP 404 | Aucun correctif Scala 2.12 publié vérifié |

Les [notes MongoDB officielles](https://www.mongodb.com/docs/spark-connector/current/release-notes/) réservent la branche 11.x à **Spark 4.0+ / Scala 2.13**. La branche 10.7 annonce Spark 3.2–3.5, donc correspond à Spark **3.5.10 / Scala 2.12.18** ; Java 17 et le serveur MongoDB **8.0.38** ne résolvent pas le défaut du connecteur. Passer à Spark 4 ou remplacer des JAR isolément n’est pas autorisé.

Le [POM 10.7.0](https://repo.maven.apache.org/maven2/org/mongodb/spark/mongo-spark-connector_2.12/10.7.0/mongo-spark-connector_2.12-10.7.0.pom) et celui de 11.2.0 demandent à l’exécution `mongodb-driver-sync:[5.1.1,5.1.99)`, puis ses dépendances BSON/driver-core. La résolution exacte n’a pas été téléchargée. Les réserves déjà qualifiées pour le driver proposé 5.1.4 demeurent : CVE-2026-141347 (POJO), CVE-2026-129932 (SRV), CVE-2026-88032 (chiffrement réactif), CVE-2026-88033 (GridFS). Le correctif du catalogue ne vaut pas correctif de toutes ces dépendances. Voir [les sources et conditions conservées](mongodb-setup.md).

## Alternative — autorisée, imports et connexion vérifiés

L’utilisateur a autorisé le pilote officiel **PyMongo 4.20.2**, avec sa dépendance obligatoire **dnspython 2.9.2**, uniquement dans le **driver Python** de l’image Spark existante. Le script préparé fait calculer les agrégats à Spark ; le driver reçoit au maximum les **trois lignes** finales et les écrit dans MongoDB. Ce n’est pas un connecteur distribué Spark : cette méthode ne convient pas à la collecte de résultats volumineux ni à un flux non borné.

Les [notes PyMongo](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/reference/release-notes/) indiquent notamment le correctif **CVE-2026-135898** dans 4.20.2 (extension C BSON), et les correctifs 129926/129927 dans 4.20.1. La [matrice officielle Python/MongoDB](https://www.mongodb.com/docs/drivers/compatibility/?driver-language=python&python-driver-framework=pymongo) inclut Python 3.11 et MongoDB 8.0 pour cette famille. Le wheel CPython 3.11 amd64 manylinux est maintenant importé avec succès dans le Linux/glibc de l’image existante ; connexion authentifiée vérifiée, écritures d’intégration encore non exécutées. Aucun compilateur ni rebuild.

Le [changelog dnspython](https://dnspython.readthedocs.io/en/stable/whatsnew.html) et la [publication 2.9.2](https://github.com/rthalley/dnspython/releases/tag/v2.9.2) documentent notamment la correction de consommation CPU/mémoire sur enregistrements WKS malveillants. Les deux paquets exigent Python >=3.11. Aucun extra optionnel activé ; dnspython satisfait `>=2.7.0,<3.0.0` et n’ajoute aucune dépendance obligatoire. Les requêtes OSV pour ces deux versions exactes n’ont retourné aucun avis ; cela ne prouve pas l’absence de vulnérabilité ni un audit exhaustif.

Métadonnées consultées sans téléchargement des roues : [PyMongo 4.20.2](https://pypi.org/pypi/pymongo/4.20.2/json), [dnspython 2.9.2](https://pypi.org/pypi/dnspython/2.9.2/json).

| Paquet proposé | Archive | Octets annoncés | SHA-256 publié par PyPI |
| --- | --- | ---: | --- |
| PyMongo 4.20.2 | Wheel CPython 3.11 Linux amd64 manylinux | 1 039 580 | `713a79e8be76fc3edb7c765a6770adbc83f1b6f7c7a6450ede15b4db1382531e` |
| dnspython 2.9.2 | Wheel Python 3 universel | 360 455 | `af15f7d385a6ae2fb35a796fde2138004c8c42c7389090e2addc83e3b3340fd8` |

URLs exactes, noms complets, contraintes et tailles sont consignés dans [le manifeste initial, désormais autorisé](../infrastructure/integration/dependencies.proposed.json). Ces empreintes ont été **vérifiées sur les octets téléchargés avant extraction/import**. Le répertoire ignoré `infrastructure/runtime/integration/vendor/` est monté en lecture seule ; aucune installation globale Windows ni modification de l’image. Arrêter si une autre dépendance s’avère nécessaire.

Téléchargement réel : **1 400 035 octets, environ 1,34 Mio**. Enveloppe supplémentaire **autorisée : 32 Mio**, couvrant roues, extraction et petites preuves, sans cache pip ; inventaire installé indiqué ci-dessus. Cette enveloppe ne modifie ni ne contourne les anciennes gardes disque. L’autorisation exigée par les sections 2 et 11 de la consigne 2.5 a été reçue avant installation.

Conditions appliquées au contrôle et reprises dans le script : hôte fixe `mongodb:27017`, authentification SCRAM-SHA-256, mots de passe lus depuis fichiers privés et passés séparément au pilote, jamais dans une URI, SparkConf, catalogue, argument CLI ou log. Monter seulement les secrets writer/reader nécessaires, pas le compte administrateur. Connexion directe au standalone, sans SRV, OAuth/OIDC, chiffrement côté client ni GridFS ; pool et délais bornés, écritures configurées journalisées `w=1`, `retryWrites=false`. Les écritures réelles restent à tester. Les réserves OS/OpenSSL du serveur restent inchangées ; l’isolation réduit l’exposition, sans appliquer un correctif.

## Ressources : observations et seuils

Précontrôle en lecture seule du 5 décembre, avant toute action sur les services :

| Mesure réelle | Valeur |
| --- | --- |
| RAM Windows totale / libre | **15,714714 / 2,546967 Gio** |
| Capacité Docker | **8 172 457 984 octets**, environ **7,611 Gio** |
| `MemAvailable` Linux Docker | **7 085 676 Kio**, environ **6,757 Gio** |
| Swap Linux libre / totale | **2 097 152 / 2 097 152 Kio** ; ne remplace pas la RAM requise |
| C: libre au contrôle des gardes | **154 775 625 728 octets**, environ **144,146 Gio** |
| MongoDB, échantillon Docker | **199,3 Mio / plafond 640 Mio**, **0,40 % CPU** |
| Relais MongoDB, échantillon Docker | **16,09 Mio / plafond 64 Mio**, **0,02 % CPU** |

Second relevé de clôture, sans action sur les services : Windows **3,305969 Gio libres**, Docker `MemAvailable` **7 074 500 Kio**, C: **154 780 729 344 octets libres** ; MongoDB **208,1 Mio / 1,03 % CPU**, relais **16,04 Mio / 0,02 % CPU**. La fluctuation mémoire ne lève pas le blocage ; les mesures initiales sont conservées.

Les échantillons ne sont pas des maxima. L’enveloppe d’un conteneur inclut heap JVM, mémoire native, Python, cache et autres allocations : ne pas additionner seulement les heaps. La capacité VM et la mémoire Windows libre sont deux contrôles distincts ; la disponibilité Docker ne compense pas une garde Windows en échec.

Plafonds déjà configurés, inchangés :

| Service du cœur | RAM totale conteneur | CPU |
| --- | ---: | ---: |
| NameNode | 512 Mio | 0,50 |
| DataNode | 384 Mio | 0,50 |
| Kafka | 768 Mio | 1,00 |
| Spark local[2] | 1 792 Mio | 2,00 |
| MongoDB | 640 Mio | 0,50 |
| **Somme** | **4 096 Mio = 4 Gio** | **4,50** |

Chaque proxy optionnel ajoute **64 Mio / 0,10 CPU**. Seuils prudents dérivés des plafonds complets, avec la marge système inchangée de **1 Gio**, pour un départ sans conteneur du scénario actif :

| Scénario | Conteneurs | Plafonds RAM | Seuil Docker disponible | Seuil Windows libre |
| --- | ---: | ---: | ---: | ---: |
| Cœur seul, toutes interfaces fermées | 5 | 4 096 Mio | **5 Gio** | **5 Gio** |
| Cœur + interface HDFS | 6 | 4 160 Mio | 5,0625 Gio | 5,0625 Gio |
| Cœur + relais MongoDB + Compass | 6 | 4 160 Mio | 5,0625 Gio | **5,5625 Gio** |
| Cœur + trois proxies + Compass | 8 | 4 288 Mio | 5,1875 Gio | **5,6875 Gio** |

L’enveloppe hôte supplémentaire Compass reste **512 Mio**, estimation prudente, pas consommation mesurée. Si Compass demeure ouvert même sans son relais, cette marge reste nécessaire. Pour ajouter des services à un scénario déjà actif, conserver au minimum la marge système et les plafonds des services à ajouter ; refaire les mesures et identifier explicitement les services déjà comptabilisés. Ne pas déduire arbitrairement les plafonds de consommations instantanées. Les relevés **2,547 puis 3,306 Gio** sont insuffisants même avant les démarrages HDFS/Kafka/Spark manquants : leurs plafonds totalisent **3 456 Mio = 3,375 Gio**, soit **4,375 Gio** avec marge système, hors Compass, MongoDB et son relais étant déjà actifs. Aucun démarrage tenté.

Le seuil historique **4,4375 Gio** ne couvre pas MongoDB : il reste valable pour son ancien scénario, pas pour les quatre technologies. Aucun seuil existant abaissé. Ne pas arrêter d’application Windows ni modifier WSL pour forcer le passage.

### Gardes disque historiques

| Composant | Baseline exacte conservée, octets libres | Variation globale C: au relevé | Garde prudente / réserve | Résultat |
| --- | ---: | ---: | --- | --- |
| Spark | 157 154 578 432 | **2,215572 Gio** | 2,9 Gio / 12 Gio | PASS |
| MongoDB | 157 614 321 664 | **2,643742 Gio** | 2,9 Gio / 12 Gio, budget autorisé 3 Gio | PASS |

Pas de remise à zéro, attribution physique de cette variation globale non déterminée. Les tailles logiques d’images partagées ne mesurent pas l’accroissement du VHDX. Les baselines et preuves antérieures restent conservées. Les plafonds de la proposition de dépendances et du scénario technique restent soumis à ces gardes, à réévaluer avant et pendant toute exécution autorisée.

### Images, réseaux et préservation

Les huit références des services Compose ont été confrontées aux images locales : identifiants correspondants, architecture **amd64**, `pull_policy: never`. Aucun binaire relancé pour répéter les 93 critères. Images du cœur : Hadoop `5e02cbff…`, Kafka `8f325fc0…`, Spark `4cebc72a…`, MongoDB `872223af…` ; digests complets conservés dans Compose et leurs guides respectifs. Versions déjà exécutées : Hadoop 3.4.3/Temurin 11.0.33.1+1 ; Kafka 4.3.2/Temurin 21.0.12.1+1 ; Spark/PySpark 3.5.10/Python 3.11.18/Scala 2.12.18/Temurin 17.0.21.1+2 ; MongoDB 8.0.38.

Cœur exclusivement sur le réseau `backend` interne, aucun port hôte. Proxies facultatifs sur `backend` et `edge`, avec publications uniquement `127.0.0.1`. Les tests de configuration confirment cette isolation déclarative ; aucun trafic du nouveau pipeline n’a été exécuté. Les limites de sortie des proxies à double réseau et les protections existantes de l’explorateur HDFS restent celles des guides validés.

Inventaires locaux avant/après conservés sous `infrastructure/runtime/integration/preflight-20261205/`, ignoré par Git. Ils servent à comparer conteneurs, états, images, volumes et réseaux ; ne pas publier les inspections brutes qui peuvent contenir des informations locales. À la reprise, un conteneur de contrôle Python est ajouté, sorti avec code 0 et conservé ; aucun conteneur existant supprimé/modifié, aucune ressource reformatée ni aucun ancien TP démarré.

## Scénario minimal — scripts préparés, exécution intégrée non réalisée

Flux : **producteur technique → Kafka → Spark → HDFS Parquet + MongoDB**. Aucun résultat observé à ce stade.

| Identifiant | Texte technique à produire après autorisation |
| --- | --- |
| 001 | Artificial intelligence is amazing #AI |
| 002 | Morocco invests in technology #Morocco |
| 003 | I love football #Football |
| 004 | AI is transforming healthcare #AI |
| 005 | Discover Morocco #Morocco |
| 001 | Artificial intelligence is amazing #AI |

JSON à schéma explicite : `run_id`, `event_id`, `text`. Identifiant d’exécution unique, borné et validé ; six événements reçus, cinq identifiants uniques, un doublon retiré ; résultats attendus **AI=2, Morocco=2, Football=1**. Les résultats observés restent **NON EXÉCUTÉS**. Refuser un identifiant répété avec contenu contradictoire plutôt que choisir arbitrairement une version.

Ressources proposées, **non créées** :

- Topic fixe dédié `socialtrend.test.integration25`, deux partitions, RF1 ; rétention 1 h, 16 Mio par partition, segments 1 Mio et messages 32 Kio maximum, à valider avec les propriétés Kafka déjà reconnues. Aucun message dans `socialtrend.raw.posts`. Partager un topic technique borné entre exécutions évite de multiplier les topics sans limite.
- Emplacement HDFS privé : `/socialtrend/checkpoints/technical-integration-2-5/<run_id>/`, sous le parent existant protégé. Sous-dossiers `checkpoint/` et `results/batch-<batch_id>/hashtags/`. Aucun changement des permissions **750/700**, aucune écriture dans les futurs datasets métier.
- Collection technique existante `socialtrend_technical.spark_records`, sans modifier ses rôles ni son index unique `test_id`. Trois documents par exécution, clés stables `_id` et `test_id` dérivées de `run_id` et du hashtag. Ne pas modifier les quatre documents de la démonstration MongoDB 2.4 dans `records`.

Produire les six messages avant une lecture Streaming bornée `availableNow`, à partir des offsets techniques capturés avant production ; filtrer strictement le `run_id`. Garder les six messages dans le lot borné testé : déduplication par identifiant, extraction des hashtags et calcul Spark. Les trois agrégats seulement peuvent revenir au driver. Cette stratégie de déduplication limitée au scénario ne vaut pas déduplication globale d’un flux métier multi-lots.

Dans `foreachBatch`, écrire le Parquet Snappy dans un chemin dérivé de l’identifiant du lot, relire schéma et contenu, puis réaliser les trois upserts MongoDB et relire avec le compte reader. Si un Parquet terminé existe, vérifier son contenu exact avant de réutiliser le résultat ; refuser tout état partiel/inconnu, sans suppression ni écrasement automatique. Répéter les upserts sur les mêmes clés doit conserver trois documents, pas en créer six.

Checkpoint **HDFS**, distinct du checkpoint local déjà validé en 2.3 : arrêter puis relancer avec le même `run_id`, même topic, même schéma et même chemin ; comparer identifiant de requête, offsets, fichiers et documents avant/après. Aucun septième événement nécessaire au test de reprise sans nouvelles données. Le scénario doit démontrer continuité et absence de doublon inattendu ; il ne prouve pas une transaction atomique ni une garantie globale exactly-once entre HDFS et MongoDB. Un échec entre destinations doit être détecté et repris avec les mêmes clés après vérification de l’état.

Ne pas accumuler sans limite les exécutions techniques : limiter le nombre d’essais, mesurer leurs octets et arrêter avant toute garde. Aucune procédure automatique de suppression de résultats, checkpoint ou collection ; toute rétention HDFS/Mongo destructive demande un périmètre explicitement autorisé.

## Tests exécutés et critères

`python tests/infrastructure/test_integration_preflight.py -v` : **2/2 PASS**, conservés et rejoués pour le précontrôle. `python tests/infrastructure/test_integration_scenario.py -v` : **5/5 PASS**, tests hors ligne et upserts simulés. Ils ne valident pas le pipeline réel. `docker compose -f infrastructure/compose.yaml --profile '*' config --quiet` passe. Les 93 anciens critères ne sont pas rejoués.

| N° | Critère demandé | Statut | Preuve ou blocage |
| --- | --- | --- | --- |
| 1 | Git et configurations cohérents | PASS | Départ propre c9e1756, synchronisé ; Compose valide |
| 2 | Gardes mémoire et disque | FAIL | Admission lite et disque PASS ; limite/pic MongoDB non conforme, progression arrêtée |
| 3 | Versions et images existantes vérifiées | PASS | Huit pins locaux amd64 conformes ; versions antérieures conservées, sans nouvelle exécution binaire |
| 4 | Qualification de sécurité de la méthode Spark–MongoDB | PASS | PyMongo/dnspython autorisés, empreintes et imports vérifiés ; SCRAM writer/reader réel, sans écriture ; réserves conservées |
| 5 | Démarrage HDFS | PASS | Deux services lite healthy et stables, pics sous 85 % durant les paliers exécutés |
| 6 | Démarrage Kafka | PASS | Broker lite healthy et stable ; pic 83,03 %, identité conservée |
| 7 | Démarrage MongoDB | FAIL | Pic 100 %, max=253, arrêt avant qualification de santé/stabilité |
| 8 | Démarrage Spark | NON EXÉCUTÉ | Progression interrompue sur MongoDB |
| 9 | Quatre technologies simultanées | NON EXÉCUTÉ | Spark non lancé |
| 10 | Six messages synthétiques produits | NON EXÉCUTÉ | Aucun message produit |
| 11 | Lecture Kafka par Spark | NON EXÉCUTÉ | Pipeline non lancé |
| 12 | Schéma JSON | NON EXÉCUTÉ | Pipeline non lancé |
| 13 | Déduplication six vers cinq | NON EXÉCUTÉ | Pipeline non lancé |
| 14 | Extraction des hashtags | NON EXÉCUTÉ | Pipeline non lancé |
| 15 | Agrégations exactes | NON EXÉCUTÉ | Résultats attendus uniquement |
| 16 | Écriture Parquet HDFS | NON EXÉCUTÉ | Aucun résultat créé |
| 17 | Relecture et intégrité Parquet | NON EXÉCUTÉ | Aucun résultat créé |
| 18 | Agrégats dans MongoDB | NON EXÉCUTÉ | Méthode d’accès vérifiée, mais aucun calcul Spark exécuté |
| 19 | Lecture authentifiée des résultats | NON EXÉCUTÉ | Aucun résultat créé |
| 20 | Cohérence HDFS/MongoDB | NON EXÉCUTÉ | Aucun résultat créé |
| 21 | Idempotence des écritures | NON EXÉCUTÉ | Tests simulés PASS ; test réel HDFS/MongoDB non exécuté |
| 22 | Checkpoint HDFS | NON EXÉCUTÉ | Aucun checkpoint créé |
| 23 | Arrêt contrôlé du traitement | NON EXÉCUTÉ | Aucun traitement lancé |
| 24 | Reprise depuis checkpoint HDFS | NON EXÉCUTÉ | Aucun traitement lancé |
| 25 | Offsets et résultats après reprise | NON EXÉCUTÉ | Aucun traitement lancé |
| 26 | Isolation réseau | PASS | Configuration testée : cœur interne sans ports, proxies locaux ; nouveau flux non exécuté |
| 27 | Mesures CPU/RAM/disque du pipeline | NON EXÉCUTÉ | Mesures réelles des quatre paliers disponibles ; aucun pipeline/Spark mesuré |
| 28 | Non-régression des quatre composants | NON EXÉCUTÉ | Aucun essai d’intégration réalisé |
| 29 | Préservation TP, volumes, images | PASS | Inventaires, configurations, volumes/images/réseaux/baselines préservés ; nouveaux conteneurs lite conservés |
| 30 | Démonstration reproductible | NON EXÉCUTÉ | Scripts et commandes préparés ; aide/compilation/unités PASS, démonstration réelle non exécutée |

**Bilan : 7 PASS, 2 FAIL, 21 NON EXÉCUTÉS.** Les cinq PASS précédents sont conservés ; HDFS et Kafka ajoutent deux réussites de démarrage. Le refus concerne la qualification mémoire de MongoDB, pas un pipeline exécuté puis ayant perdu des données.

## Commandes disponibles et démonstration restante

Les preuves de qualification sont consultables sans démarrage :

```powershell
Get-Content infrastructure/runtime/integration/lite/lite-20261205-c/result.json
Get-Content infrastructure/runtime/integration/lite/lite-20261205-c/memory-summary.json
Get-Content infrastructure/runtime/integration/lite/lite-20261205-c/qualification-metrics.json
Get-Content infrastructure/runtime/integration/lite/lite-20261205-c/storage-identities.json
docker logs socialtrend-a-l25-lite-20261205-c-kafka-lite
docker logs socialtrend-a-l25-lite-20261205-c-mongodb-lite
```

Commande de l’essai réalisé : `python infrastructure/integration/run_lite.py --run-id lite-20261205-c`. Cet identifiant et ses preuves sont conservés : ne pas le réutiliser. **Le profil est rejeté dans ses limites autorisées ; ne pas relancer en boucle ou modifier les seuils.** Une nouvelle décision doit traiter le démarrage MongoDB avant une reprise intégrée. Les étapes de démonstration Kafka/HDFS/Spark/Compass ci-dessous restent préparées pour une future exécution réussie ; il n’existe actuellement aucun agrégat 2.5 à consulter. La commande Compass seule n’est pas une preuve d’intégration.

Précontrôles PowerShell existants, sans démarrage :

```powershell
Set-Location C:\Users\ep\Documents\SocialTrend-Analytics
git status --short --untracked-files=all
docker compose -f infrastructure/compose.yaml --profile '*' config --quiet
python tests/infrastructure/test_integration_preflight.py -v
docker ps -a --filter label=com.docker.compose.project=socialtrend-a
docker stats --no-stream
```

Scripts préparés, **commandes de bout en bout non exécutées** à ce stade. Chaque action contrôle les gardes historiques et les plafonds complets, plus 512 Mio hôte si Compass est détecté. La commande `start` reprend seulement les conteneurs existants, sans création ni reformatage ; attendre leurs healthchecks. Si une garde refuse une étape, arrêter la démonstration : ne pas lancer les commandes Docker directement pour la contourner.

```powershell
$runId = 'i25-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
python infrastructure/integration/run_integration.py check
python infrastructure/integration/run_integration.py start --run-id $runId
# Attendre : NameNode, DataNode, Kafka et MongoDB healthy.
docker compose -f infrastructure/compose.yaml --profile '*' ps -a
python infrastructure/integration/run_integration.py produce --run-id $runId
python infrastructure/integration/run_integration.py observe --run-id $runId
python infrastructure/integration/run_integration.py run --run-id $runId
python infrastructure/integration/run_integration.py results --run-id $runId
python infrastructure/integration/run_integration.py resume --run-id $runId
```

Le terminal doit afficher six événements, puis le rapport `SOCIALTREND_INTEGRATION` avec trois agrégats ; **résultat attendu seulement, pas encore observé**. `results` liste les fichiers HDFS et affiche la preuve de relecture Parquet produite par Spark ; il ne présente pas le binaire Parquet comme du texte. Les conteneurs et preuves sous `/work/results/integration25/` sont conservés. L’intention de production est enregistrée avant envoi pour interdire une répétition automatique après résultat incertain. Reprise avec le **même** identifiant : aucun nouveau message produit, même checkpoint HDFS, mêmes clés MongoDB ; les offsets et résultats sont vérifiés par le script. Un état partiel inconnu exige inspection, sans nettoyage automatique.

Compass peut être ouvert séparément après le traitement via la procédure existante [MongoDB](mongodb-setup.md), sous ses gardes et avec le compte reader. Collection `socialtrend_technical.spark_records`, filtre `{"run_id":"<valeur de $runId>"}`, trois documents attendus. Ne pas désactiver les protections des interfaces. Les scripts ne démarrent aucun proxy, ne ferment aucune application Windows et ne restaurent pas arbitrairement des services qui étaient arrêtés.

## Réserves maintenues et blocage restant

Les réserves JVM/OS/JAR de [HDFS](hdfs-setup.md), [Kafka](kafka-setup.md), [Spark](spark-setup.md) et [MongoDB](mongodb-setup.md) restent applicables. Aucun correctif de ces images n’a été appliqué par cet audit. Pas d’entrée non fiable, pas de données réelles, pas de secret dans les sources, résultats ou commandes. Les limites d’isolation des proxies, du standalone MongoDB, du broker unique et du traitement local Spark demeurent.

Autorisation PyMongo/dnspython exécutée dans les 32 Mio ; aucune réinstallation. **Le blocage actuel est le pic de démarrage MongoDB dans le profil lite, malgré l’admission globale réussie.** Toute modification de l’enveloppe 640 Mio ou du bootstrap doit faire l’objet d’une décision explicite et d’une qualification, sans affaiblir les mesures. Ne pas demander un nouveau nettoyage Windows pour masquer cet échec par conteneur. La tâche 2.5 reste non clôturée, aucune garantie globale exactly-once revendiquée.
