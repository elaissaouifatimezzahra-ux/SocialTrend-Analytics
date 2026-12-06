# Dimensionnement de l’infrastructure — phase 1

## Mesures NLP et exceptions phases 6–7, 6 décembre 2026

Les [mesures et refus NLP](nlp-setup.md#ressources-pause-et-incidents) complètent les diagnostics historiques ci-dessous. Inférence CPU séparée, Docker Desktop temporairement arrêté sur autorisation puis repris : pic working set 1 063,77 Mio, mémoire privée 1 792,02 Mio, minimum Windows disponible 4 070,49 Mio pendant la dernière tentative reprise. Admission conservée à 4,5 Gio ; ces mesures ne garantissent pas une consommation simultanée avec Spark.

La tentative de reprise MLlib a été refusée à 2 812,97 Mio Windows pour 2 816 requis, sans abaisser les seuils. Dernier relevé : 2 735,79 Mio Windows, C: libre 138,591 Gio, tous les conteneurs arrêtés. Publication HDFS/Spark/MongoDB : seuil froid conservé de 3 840 Mio. Enveloppes disque expressément autorisées pour ces phases : Spark 10 Gio/garde 9,9 et MongoDB 11 Gio/garde 10,9, baselines et réserve de 12 Gio intactes ; anciens lanceurs normaux inchangés. Environnement NLP déjà installé 2 035 163 006 octets, inventorié séparément ; nouvelle enveloppe API/frontend/Node 1 Gio non consommée par une installation. Aucune attribution intégrale des variations du disque au projet.

## Mesures métier des phases 3–5 — 5 décembre 2026

Les profils métier réutilisent les images et volumes qualifiés. Les montants suivants sont des **pics cgroup réellement observés**, pas des heaps Java ni une preuve que les quatre technologies peuvent tourner ensemble.

| Groupe | NN | DN | Kafka | Spark | MongoDB | Admission froide Windows/Docker |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Collecte | — | — | 385,090 Mio | — | — | 2 Gio, incluant collecteur 256 Mio et marge 1 Gio |
| Batch réel | 355,406 Mio | 162,770 Mio | — | 743,422 Mio | — | 2,75 Gio, sous-ensemble HDFS/Spark qualifié de C |
| Publication | 365,691 Mio | 174,574 Mio | — | 569,648 Mio | 847,781 Mio | 3,75 Gio |
| Reprise Kafka | 361,984 Mio | 173,316 Mio | 459,391 Mio | 573,520 Mio | — | 3,625 Gio |

Collecteur mesuré : **32,223 Mio** ; vérification indépendante Kafka/Python **54,336 Mio** dans un essai distinct. MongoDB a déclenché l’alerte à 80 % pendant la publication, tout en restant sous la qualification à 85 % (**870,4 Mio**), sans OOM-kill ni swap. Ce faible écart ne garantit aucune charge supérieure. Minimum Windows des groupes qualifiés : collecte **2 182,605 Mio**, Batch **2 508,176 Mio**, publication **2 416,016 Mio**, reprise **2 505,906 Mio**, tous au-dessus de l’arrêt à 1 152 Mio.

CPU Batch Spark : **38,624 secondes CPU cgroup sur 51,578 s échantillonnées**, soit environ **74,89 % d’un cœur logique** en moyenne. Les dérivées CPU instantanées peuvent surestimer une courte fenêtre à cause du décalage des lectures ; ne pas les confondre avec une violation mesurée du quota. Pic PID Spark échantillonné pendant ce Batch : **254**, pour la limite métier corrigée à **384** ; anciennes limites normales inchangées. Aucun pic mémoire d’un groupe séparé n’est présenté comme une consommation simultanée complète.

Budget fichiers des deux nouveaux clients : **4 942 293 octets** après tests/caches, sous 100 Mio. Inventaire ponctuel Docker : **12 images / 10,12 Go**, **15 volumes / 1,623 Go**, **80 conteneurs / 270,4 Mo de couches écrites** à ce relevé, aucun actif ; ces totaux incluent les ressources antérieures et ne mesurent pas seuls la croissance du projet. La pagination Windows a été lue, jamais modifiée. Les exceptions disque Spark4/garde3,9 et Mongo5/garde4,9 sont explicitement autorisées pour les phases 3–5 ; réserve 12 Gio et baselines historiques conservées. Voir [les décisions](technical-decisions.md) et [les preuves métier](batch-analytics.md).

Réserve d’inventaire : les 55 conteneurs préexistants sont présents, mêmes images ; 53 empreintes Config/HostConfig/Mounts restent identiques, deux conteneurs **de tests de signaux SocialTrend** ont une empreinte différente d’origine non déterminée. Le bridge Docker intégré a également changé d’identifiant ; les sept autres réseaux, dont ceux des anciens TP, sont conservés. Aucune réparation globale tentée et aucun ancien TP démarré/modifié par les scripts. Les redémarrages du MongoDB qualifié et de son relais pour la consultation sont explicitement ciblés et consignés dans les preuves privées.

**Dernier instantané après les consultations : 86 conteneurs, tous arrêtés**, 12 images / 15 volumes / 8 réseaux conservés. Windows **4,550 Gio disponibles**, Docker **7 335,008 Mio disponibles**, swap nul, pression mémoire nulle au relevé. C: **153 079 463 936 octets / 142,566 Gio libres** ; variations globales **Spark3,795246 <3,9 Gio**, **MongoDB4,223415 <4,9 Gio**, gardes PASS à cet instant. Un audit final antérieur a temporairement refusé Spark ; la fluctuation s’est résorbée sans nettoyage ni changement de baseline. Une relance doit refaire les gardes : la marge Spark restante est faible et la variation globale n’est pas entièrement attribuée au projet.

Tailles Docker relevées des volumes existants, incluant les données techniques : HDFS DataNode **526,1 ko**, NameNode **24,13 Mo**, Kafka **22,7 Mo**, MongoDB **211,4 Mo**, Spark work **863,4 ko**. Ces valeurs de `docker system df -v` ne sont ni des différences avant/après ni une mesure physique totale du VHDX Windows.

## Étude historique de phase 1

Étude historique du **30 novembre 2026**, diagnostic complété après ouverture de Docker Desktop. Les tableaux A/B ci-dessous conservent leurs estimations et réserves de phase 1 ; cette étude n’avait créé aucune ressource ni validé leur exécution complète. La réalisation HDFS autorisée est distinguée dans le complément ci-dessous. Voir [la matrice de compatibilité](compatibility-matrix.md) et [le plan réseau et stockage](network-and-storage.md).

**Complément de phase 2, 4 décembre 2026 :** le seul sous-ensemble HDFS A est maintenant testé. Ses plafonds restent **896 Mio / 1 CPU** ; l’administration Nginx optionnelle ajoute **64 Mio / 0,10 CPU**, soit **960 Mio / 1,10 CPU**. Seuil Windows HDFS seul **1,875 Gio**, inchangé ; avec proxy **1,9375 Gio**, incluant la même marge de 1 Gio. Mesures réelles et budget du seul nouvel artefact image (300 Mio autorisés) dans [hdfs-setup.md](hdfs-setup.md), sans réévaluation des autres topologies ni promesse de simultanéité du pipeline complet. Les tableaux de phase 1 ci-dessous restent des estimations historiques.

## Diagnostic actualisé en lecture seule

**Validation fonctionnelle 2.5 par groupes autorisée et réalisée, 5 décembre :** MongoDB seul **1 024 Mio**, admission **2 Gio** ; A Kafka normal **768 Mio**, admission **1,75 Gio** ; B NameNode/DataNode/Kafka/Spark **512/384/768/1 024 Mio**, admission **3,625 Gio** ; C NameNode/DataNode/MongoDB/Spark **512/256/1 024/1 024 Mio**, admission **3,75 Gio**. Marge de 1 Gio conservée ; aucun groupe ne cumule Kafka et MongoDB. Pics B **354,465/168,695/516,395/647,297 Mio** ; C **360,414/176,172/782,090/545,762 Mio**, tous sous 85 %. MongoDB seul : **842,488 Mio**. Les ressources mesurées ne sont pas extrapolées à une simultanéité complète. Extension disque MongoDB **4 Gio / garde 3,9 Gio** autorisée pour les groupes, garde Spark **2,9 Gio**, réserve 12 Gio et baselines inchangées. [Mesures, décisions, historique et commandes](integration-setup.md). Les compléments ci-dessous conservent les étapes antérieures, y compris le refus du profil lite initial.

**Qualification integration-lite autorisée, 5 décembre :** fichier Compose distinct, cinq plafonds **384/256/512/1 024/640 Mio**, total **2 816 Mio / 3,25 CPU**, admission froide **3,75 Gio** avec marge de 1 Gio conservée. Trois mesures d’admission passent ; la garde progressive ne réclame pas de nouveau tous les plafonds actifs. Pics cgroup : NameNode **285,988 Mio**, DataNode **174,551 Mio**, Kafka **425,133 Mio**, MongoDB **640 Mio**, Spark non lancé. Le dernier dépasse 85/90 % et enregistre **253 événements `max`**, zéro OOM-kill : qualification rejetée, arrêt contrôlé avant pipeline. Windows minimum **2,435497 Gio**, Docker **5,954784 Gio**, swap nul ; ce refus est par conteneur, pas un échec d’admission globale. Profil normal et gardes historiques inchangés. [Protocole, cohérence des seuils, télémétrie et résultats](integration-setup.md).

**Précontrôle ciblé 2.5, 5 décembre :** le cœur réellement configuré comprend cinq conteneurs, **4 096 Mio / 4,50 CPU** de plafonds complets (JVM, Python, mémoire native et caches compris). Avec la marge système conservée de 1 Gio, seuil de départ **5 Gio** Windows et Docker disponibles, interfaces fermées. Chaque proxy ajoute 64 Mio / 0,10 CPU ; avec trois proxies et Compass, seuils **5,6875 Gio Windows / 5,1875 Gio Docker**, dont 512 Mio hôte pour Compass. Windows mesuré à **2,546967 puis 3,305969 Gio libres** : intégration non exécutée ; les trois services manquants demandent encore 3,375 Gio de plafonds + 1 Gio de marge, MongoDB/relais déjà actifs. Gardes disque historiques Spark/MongoDB PASS sans reset ; aucune baisse des seuils. [Tableaux, échantillons, traitement des services déjà actifs et limites](integration-setup.md).

**Reprise 2.5 après autorisation des dépendances :** PyMongo/dnspython installés sous l’enveloppe de 32 Mio, 6,079 Mio de roues/fichiers extraits ; contrôle Python réel sous plafond 256 Mio / 0,25 CPU, conteneur sorti avec code 0. Aucun SparkSession ni pipeline intégré lancé. Garde complète refusée à **2,922333 Gio Windows** pour **5,5625 Gio requis** avec relais MongoDB et Compass ; Docker **6,713421 Gio disponibles**, seuil **5,0625 Gio**. Échantillon Windows ultérieur **3,767250 Gio**, toujours insuffisant. Les seuils complets, baselines et budgets existants restent intacts ; aucune consommation du pipeline à annoncer.

**Tâche 2.4 clôturée, 5 décembre :** MongoDB standalone testé sous **640 Mio / 0,50 CPU**, WiredTiger `cacheSizeGB=0.256`, maximum effectif **262 Mio** ; échantillon serveur **194,8 Mio**. Relais facultatif **64 Mio / 0,10 CPU**, échantillon **15,55 Mio**, image Python déjà locale. Gardes Windows/Docker : MongoDB seul **1,625 Gio** ; avec relais et Compass **2,1875 / 1,6875 Gio**, dont 512 Mio d’enveloppe Windows Compass supplémentaire ; Spark/MongoDB seuls **3,375 Gio**. Réserve système 1 Gio et anciens seuils conservés. [Budget MongoDB exceptionnellement étendu de 2 à 3 Gio, garde 2,9 Gio vérifiée](mongodb-setup.md), baseline historique et mesures antérieures conservées, attribution de la variation globale non déterminée. Aucun autre budget, rétention des données ou dimensionnement B modifié.

**Tâche 2.3, complément du 5 décembre :** Spark local[2] exécuté sous **1 792 Mio / 2 CPU**, heap 768 Mio, Python driver/workers 3.11.18. Échantillons A historiques **489,6–546,1 Mio**, UI **553,7 Mio**, reprise Streaming **611,6 Mio**, distincts du heap et non des maxima continus. Proxy UI temporaire séparé **64 Mio / 0,10 CPU**, mesuré **5,684 Mio**, même image Nginx locale : préserver le conteneur HDFS interdit sa recréation pour ajouter un port. Seuil Spark seul **2,75 Gio**, avec son proxy **2,8125 Gio** ; tous les seuils HDFS/Kafka sont conservés. Garde disque historique de nouveau satisfaite sans réinitialisation après redémarrage Windows. [Budget, seuils cumulés et résultats réels](spark-setup.md). Ne pas conclure à la simultanéité à partir des validations séquentielles.

**Complément de tâche 2.2, 4 décembre :** Kafka A est testé avec son plafond proposé **768 Mio / 1 CPU**, heap 384 Mio. Les seuils de RAM Windows libre sont **1,75 Gio Kafka seul**, **2,625 Gio avec HDFS**, **2,6875 Gio avec HDFS et proxy**, chacun incluant la marge de 1 Gio. Les seuils HDFS précédents sont inchangés. [Mesures réelles, fluctuations mémoire et limites](kafka-setup.md) distinguent Docker, heap et WSL ; cette validation locale n’étend pas le budget aux autres composants.

Relevés complétés vers **21 h 28–21 h 30, Africa/Casablanca (20 h 28–20 h 30 UTC)**. Ils remplacent le diagnostic initial de 21 h 08 où Docker était inaccessible. Les valeurs libres sont instantanées, pas une réservation. Aucun conteneur ni distribution WSL n’a été démarré ou arrêté par l’audit. La lecture Linux a été effectuée dans `docker-desktop` seulement après confirmation de son état actif.

| Élément | Résultat observé | Interprétation |
| --- | --- | --- |
| Système | Windows 11 Famille Unilingue | Poste Windows ; aucune modification système |
| CPU | Intel Core i7-13650HX, 14 cœurs, 20 processeurs logiques | CPU confirmé par CIM |
| RAM physique visible | 16 478 072 Kio, soit **15,72 Gio** | Cohérent avec 16 Go installés |
| RAM physique libre | 1 433 288 Kio, soit **1,367 Gio** | Marge hôte insuffisante pour valider A ou B actuellement |
| Disque C: libre | **34,361 Gio** sur **474,716 Gio** | 36 894 666 752 octets libres au relevé, variable dans le temps |
| Contexte Docker | `desktop-linux` | Moteur accessible en lecture seule |
| Docker Engine / CLI / Compose | **29.9.2 / 29.9.2 / 5.6.1** | Cgroups v2, pilote overlayfs/containerd |
| Mémoire totale Docker | **8 172 445 696 octets = 7,611 Gio**, 20 CPU | Capacité de la VM, pas RAM disponible ou réservée à SocialTrend |
| Mémoire Linux disponible | `MemAvailable` **7 191 036 Kio = 6,858 Gio** | Baseline Linux non disponible d’environ **0,753 Gio**, distincte de la RAM Windows libre |
| WSL côté Windows | Working set `vmmemWSL` **1,945 Gio** ; swap Linux **2 Gio**, inutilisé au relevé | Ne pas ajouter cette RAM une seconde fois à la mémoire déjà utilisée par Windows ; le swap n’est pas une capacité de performance garantie |
| Images existantes | **4 images**, **4,94 GB** selon `docker system df` | Hadoop 3.4.3, Spark 3.5.5, `mongo:8` et hello-world ; GB Docker décimaux, non Gio |
| Versions des images inspectées | Hadoop : `JAVA_VERSION=jdk-11.0.28+6` ; `mongo:8` : `MONGO_VERSION=8.3.17` | Métadonnées d’image, pas exécution des binaires ; ces versions ne sont pas les patches exacts proposés |
| Conteneurs | **11 inventoriés, tous `exited` et `Running=false` dans inspect**, liste `ps` actifs et stats vides | `docker info` annonce néanmoins 4 running / 7 stopped : incohérence persistante du compteur, non corrigée par l’audit |
| Volumes/réseaux | **5 volumes**, **5 réseaux** dont bridge/host/none et deux réseaux TP | Volumes **228,5 MB**, couches conteneurs **1,208 MB**, cache de build **0 B** ; aucun nom SocialTrend existant |
| Disque virtuel Docker | Fichier de données **6,990 Gio** sur C: ; système de fichiers invité d’environ 1 To | L’espace invité annoncé libre ne crée pas d’espace physique sur Windows ; C: reste limitant |
| WSL | Version **3.0.5.0**, noyau Docker **6.18.58.1-microsoft-standard-WSL2** | Noyau effectif confirmé ; hors plage MongoDB 6.19–7.0.13 signalée dans la matrice |
| Distributions WSL | `Ubuntu` **Stopped**, `docker-desktop` **Running**, version **2** | Aucun changement d’état demandé par l’audit |
| Configuration utilisateur WSL | Aucun `.wslconfig` trouvé au chemin utilisateur interrogé | Ne permet pas de conclure à la mémoire effective du moteur ni à l’absence d’autres réglages Docker |
| Git au début de finalisation | `main`, 4 documents modifiés et 3 non suivis de phase 1 ; HEAD à `236f44f` | Travail précédent préservé ; pas de commit, push ou fetch |

Les ports TCP Windows et les exclusions TCP IPv4/IPv6 ont été lus ; le détail utile est conservé dans [le plan réseau](network-and-storage.md). Les adresses locales et identifiants de processus ne sont pas recopiés dans le dépôt public.

Commandes de finalisation : `docker info`, `docker ps -a`, `docker images --digests`, `docker volume ls`, `docker network ls`, `docker system df` et `-v`, `docker stats --no-stream` (sortie vide), `docker inspect` limité aux états/ports/limites et métadonnées d’images, CIM, `DriveInfo`, écoutes et exclusions TCP, liste WSL, lecture de `/proc/meminfo`, `/proc/swaps` et `df` dans la distribution Docker déjà active. Aucun contenu applicatif des anciens volumes n’a été lu. La première inspection Go-template a échoué sur une propriété absente ; une inspection JSON filtrée a ensuite couvert les 11 conteneurs.

## Hypothèses de dimensionnement

- **Mio = 2^20 octets ; Gio = 2^30 octets.** Le total Docker est désormais mesuré à **7,611 Gio** ; les tableaux arrondissent à 7,61 Gio. Les tailles GB/MB imprimées par Docker sont décimales.
- Les CPU sont des plafonds en équivalents de cœur Docker ; leur somme exprime un plafond théorique, pas des cœurs réservés ou une consommation mesurée.
- Chaque limite mémoire couvre tout le conteneur : heap JVM, mémoire native, processus Python, daemon worker et caches comptabilisés par les cgroups. `-Xmx` ou `spark.executor.memory` n’est pas une limite conteneur.
- Les fourchettes d’usage ci-dessous sont des estimations de planification à très faible débit, **sans benchmark ni modèle NLP choisi**. Elles ne garantissent ni débit, ni latence, ni absence d’OOM.
- Pas de YARN, ZooKeeper, cluster MongoDB, Spark History Server ou serveur de modèles permanent. Spark Standalone suffit à la démonstration distribuée. Un seul job Spark à la fois.
- Les images communes aux conteneurs ne sont pas dupliquées sur disque à chaque worker ; les données HDFS répliquées le sont.

## A — Développement quotidien minimal

Pipeline de référence : **6 conteneurs** ; Spark s’exécute dans un seul conteneur en `local[2]`, sans master ni worker séparés.

| Service | Nombre | CPU / conteneur | RAM max / conteneur (Mio) | Paramètres internes proposés |
| --- | --- | --- | --- | --- |
| `namenode` | 1 | 0,50 | 512 | Heap JVM 256 Mio ; namespace minuscule |
| `datanode-1` | 1 | 0,50 | 384 | Heap JVM 192 Mio ; réplication 1 |
| `kafka` | 1 | 1,00 | 768 | KRaft broker + controller ; heap 384 Mio |
| `mongodb` | 1 | 0,50 | 640 | Standalone ; `cacheSizeGB=0.256`, minimum documenté ; ancienne valeur 0.25 corrigée |
| `spark-local` | 1 | 2,00 | 1 792 | Driver heap 768 Mio ; place restante pour Python, natif et tâches locales |
| `collector` | 1 | 0,25 | 128 | File d’attente bornée, pas de modèle ; au plus 1 événement/s retenu initialement |
| **Total pipeline** | **6** | **4,75** | **4 224 = 4,125 Gio** | Estimation d’usage courant agrégé : **2,5–3,8 Gio** |

Cette topologie permet d’éprouver les interfaces Kafka/HDFS/MongoDB et les transformations. Elle ne démontre pas la distribution des executors. Le collecteur sera un composant futur ; sa présence dans le budget n’autorise aucun développement métier pendant la phase 1.

## B — Démonstration distribuée conditionnelle

Pipeline : **10 conteneurs**, dont **2 DataNodes et 2 workers Spark**. Tous restent sur le même ordinateur et le même disque physique : distribution de processus, sans indépendance des domaines de panne.

| Service | Nombre | CPU / conteneur | RAM max / conteneur (Mio) | Paramètres internes proposés |
| --- | --- | --- | --- | --- |
| `namenode` | 1 | 0,50 | 512 | Heap 256 Mio ; pas de HA |
| `datanode-1`, `datanode-2` | 2 | 0,50 | 384 chacun | Heap 192 Mio chacun ; réplication 2 sur cette instance HDFS |
| `kafka` | 1 | 1,00 | 768 | Heap 384 Mio ; toujours 1 broker/controller combiné |
| `mongodb` | 1 | 0,50 | 640 | Standalone ; `cacheSizeGB=0.256` ; index et natif hors cache |
| `spark-master` | 1 | 0,25 | 256 | Heap daemon 128 Mio |
| `spark-worker-1`, `spark-worker-2` | 2 | 1,00 | 1 280 chacun | Daemon 128 Mio, 1 cœur annoncé, mémoire worker annoncée 512 Mio ; 1 executor heap 512 Mio par worker |
| `spark-driver` | 1 | 0,50 | 1 024 | Driver heap 512 Mio, mode client, adresse réseau fixe par DNS de service |
| `collector` | 1 | 0,25 | 128 | Au plus 2 événements/s retenus initialement |
| **Total pipeline** | **10** | **6,00** | **6 656 = 6,50 Gio** | Estimation d’usage courant agrégé : **4,0–5,8 Gio** |

Les 768 Mio restant dans chaque limite worker après le heap executor couvrent daemon, natif, processus Python et marge ; cela ne constitue pas une réservation garantie par Spark Standalone. Les paramètres d’overhead Spark utilisés avec d’autres gestionnaires de cluster ne remplacent pas le plafond Docker. Un executor Python chargé de Transformers serait hors de ce budget.

## Services optionnels communs et scénarios simultanés

| Service optionnel | Nombre | CPU max | RAM max (Mio) | Conditions |
| --- | --- | --- | --- | --- |
| `api` | 1 | 0,50 | 256 | 1 worker ASGI, pas de NLP embarqué |
| `frontend` | 1 | 0,50 | 256 | Consultation légère ; un build npm peut demander davantage, à faire séparément |
| `prometheus` | 1 | 0,25 | 256 | Très faible cardinalité, scrape 30 s ; limite à relever si besoin mesuré |
| `grafana` | 1 | 1,00 | 512 | Plancher issu des recommandations officielles ; peu de dashboards |
| `nlp` | 1 | 2,00 | 2 048 | Un modèle compact à la fois, inférence CPU différée, 2 threads ; aucune garantie avant mesure |

| Scénario proposé | Composition | Conteneurs | Somme CPU max | Somme RAM max | Marge théorique sur 7,61 Gio |
| --- | --- | --- | --- | --- | --- |
| A pipeline | 6 services A | 6 | 4,75 | 4,125 Gio | 3,485 Gio |
| A avec consultation | A + API + frontend | 8 | 5,75 | 4,625 Gio | 2,985 Gio |
| A avec consultation et monitoring | Précédent + Prometheus + Grafana | 10 | 7,00 | 5,375 Gio | 2,235 Gio |
| B pipeline distribué | 10 services B | 10 | 6,00 | 6,50 Gio | 1,11 Gio |
| Présentation des résultats | MongoDB + API + frontend + Prometheus + Grafana | 5 | 2,75 | 1,875 Gio | 5,735 Gio |
| NLP différé | NameNode + 1 DataNode A + MongoDB + NLP | 4 | 3,50 | 3,50 Gio | 4,11 Gio |

Ces marges doivent absorber moteur Docker/WSL, page cache, éventuels autres conteneurs et variations. Elles ne représentent pas de la RAM libre mesurée. Le budget B exclut API, frontend, monitoring et NLP simultanés ; B + monitoring atteindrait 7,25 Gio et ne laisserait qu’environ 0,36 Gio avant autres usages : scénario rejeté sur l’hypothèse actuelle.

### Audit des surcoûts mémoire

Les limites ne sont pas augmentées sans mesure d’exécution : elles restent des propositions de test. Après heap, A laisse 256 Mio au NameNode, 192 Mio au DataNode, 384 Mio à Kafka et 1 024 Mio à Spark local pour natif, threads, Python driver et au plus deux processus de tâches Python. B laisse **640 Mio par worker après heap executor 512 Mio et daemon 128 Mio**, et 512 Mio au driver après son heap. MongoDB doit aussi financer connexions, journal, builds d’index et cache système en plus du cache WiredTiger. Ces enveloppes ne sont pas des RSS mesurés ; les petits heaps restent à tester.

La marge brute de B, 7,611 − 6,5 = **1,111 Gio**, surestimait la marge de sécurité réellement restante : en imputant prudemment la baseline Linux relevée de **0,753 Gio**, il reste environ **0,358 Gio**, avant variations et sans autre TP actif. Avec une réserve supplémentaire proposée de 1 Gio, il faudrait environ **8,253 Gio** de capacité VM pour couvrir tous les plafonds B et cette baseline. Ce calcul conservateur n’est ni une mesure de pic ni une demande d’augmenter WSL. **B est accepté en principe mais son budget n’est pas validé sur l’allocation actuelle.** A conserve une marge invitée supérieure, mais les **1,367 Gio libres côté Windows** empêchent aussi de valider son démarrage maintenant. Ne pas confondre mémoire invitée disponible, working set WSL déjà compté côté hôte et capacité physique additionnelle que Windows peut encore fournir.

Ne pas additionner les scénarios A et B, ni lancer le NLP en parallèle du pipeline distribué. Pour une présentation académique : démontrer d’abord HDFS/Spark distribués, puis présenter les agrégats et le monitoring dans le scénario de consultation. Si une supervision complète simultanée est exigée, obtenir un budget matériel supérieur ou réétudier les limites après mesures.

## Paramètres Kafka et Spark

### Kafka dans A et B

- **1 broker / 1 controller dans le même conteneur**, pas de ZooKeeper ; quorum à un voter, stockage KRaft persistant et identifiant de cluster propre au projet.
- Topic principal `socialtrend.raw.posts` : **2 partitions**, réplication **1**, `min.insync.replicas=1`, création automatique des topics désactivée.
- Réplication des topics internes offsets/transactions fixée à 1 si ces fonctionnalités sont utilisées ; minima ISR internes adaptés à 1. Les valeurs par défaut d’un cluster multibroker peuvent empêcher leur création.
- Producer envisagé avec accusé de réception `all`, idempotence et buffers bornés ; cela ne protège pas contre la perte du broker ou du disque unique.
- Deux partitions suffisent à alimenter deux tâches/executors B ; ne pas multiplier les partitions à cause des 20 threads du CPU. Rétention et limites d’octets dans [le plan stockage](network-and-storage.md).

### Spark A

- `spark.master=local[2]`, `spark.driver.memory=768m` au lancement ; pas d’executor distant.
- `spark.sql.shuffle.partitions=2`, `spark.default.parallelism=2`, fuseau session UTC.
- Micro-batch proposé toutes les **30 s**, `maxOffsetsPerTrigger=60` au départ ; `failOnDataLoss=true`. L’intervalle est une cible de déclenchement, pas la latence garantie.
- Traitements NLP exclus du processus ; ne pas lancer Batch et Streaming en concurrence dans ce conteneur.

### Spark B

- `spark.master=spark://spark-master:7077`, `--deploy-mode client` pour PySpark ; driver dans `spark-driver` et pas sur Windows.
- `SPARK_WORKER_CORES=1`, `SPARK_WORKER_MEMORY=512m` sur chacun des deux workers ; `spark.executor.cores=1`, `spark.executor.memory=512m`, `spark.cores.max=2` et `spark.dynamicAllocation.enabled=false`.
- `spark.driver.memory=512m` au lancement ; `spark.sql.shuffle.partitions=2`, `spark.default.parallelism=2` ; un job et un executor par worker au maximum sur ce plan.
- Même Python **3.11.18** pour driver et tâches ; deux cœurs Spark au total, même si Docker ou le poste en annonce davantage.
- Micro-batch **30 s**, `maxOffsetsPerTrigger=120` proposé ; vérifier qu’une fenêtre se traite avant le déclenchement suivant. Si retard, réduire le flux ; ne pas augmenter automatiquement la mémoire.

Un `maxOffsetsPerTrigger` plafonne le nombre d’offsets par déclenchement, pas la taille des messages ni la croissance d’un état de déduplication. Watermark, durée d’état et clé de déduplication seront contractualisées lors de la phase Streaming ; avant cela, essais bornés seulement. Les valeurs de `.env.example` restent celles de l’initialisation, non exécutables ; ce document propose désormais 1–2 événements/s au lieu de l’indication fictive 5.

## Budget disque proposé

Les budgets sont **physiques, incrémentaux au diagnostic**, sur C: qui héberge le VHDX observé. Les 4,94 GB d’images et les volumes existants sont déjà inclus dans l’espace consommé de C: : ne pas les soustraire une seconde fois des 34,361 Gio libres. A et B sont des alternatives, pas deux clusters persistants complets à cumuler. L’audit relève de 0,5 Gio chacun les budgets Kafka et monitoring pour leurs surcoûts ; aucune ressource n’est modifiée.

| Poste | A (Gio) | B (Gio) | Condition |
| --- | --- | --- | --- |
| Nouvelles images, adaptation Python/JVM et cache de build | 6,00 | 6,00 | Enveloppe non mesurée ; vérifier expansion et pics temporaires avant téléchargement futur |
| Kafka, index, segments et métadonnées | 1,75 | 1,75 | Topic principal environ 1 Gio, marge accrue et topics internes réduits dès création |
| Métadonnées NameNode | 0,25 | 0,25 | Petit namespace, surveiller edits et images de checkpoint |
| Blocs HDFS, incluant copies et checkpoints Streaming | 2,50 | 5,00 | Environ 2 Gio de données logiques au maximum visé, avec marge ; réplication 1 / 2 |
| MongoDB, journal et index | 1,00 | 1,00 | Agrégats seulement ; TTL ne remplace pas une surveillance du volume |
| Scratch Spark, spill et événements de diagnostic | 1,25 | 1,50 | Données temporaires sur volume dédié ; pas de cache mémoire/disque illimité |
| NLP : wheel CPU, cache modèle et fichiers temporaires | 1,50 | 1,50 | Modèle compact unique ; pas de duplication par worker ; si image NLP embarque déjà la wheel, ne pas la compter deux fois |
| Prometheus et Grafana | 1,50 | 1,50 | Enveloppe Prometheus 1,25 Gio et Grafana 0,25 Gio ; surveiller WAL/head et compaction |
| Journaux conteneurs | 0,25 | 0,25 | Rotation obligatoire, par exemple 5 Mio × 3 fichiers par conteneur |
| Exports et rejets locaux autorisés | 0,25 | 0,25 | Privés, hors Git |
| **Total de travail maximal visé** | **16,25** | **19,00** | Ce ne sont pas des quotas Docker déjà appliqués |
| **Réserve hôte à conserver** | **12,00** | **12,00** | Ne pas la consommer pour les données |
| **Marge restante sur 34,361 Gio libres** | **6,111** | **3,361** | Après réserve hôte de 12 Gio ; avant croissance des autres projets et pics imprévus |

La somme théorique tient sur le disque observé mais ne garantit pas les pics : tailles décompressées des futures images et caches à mesurer, enveloppe images de 6 Gio non certifiée. Le VHDX de données fait environ 6,990 Gio ; sa capacité virtuelle proche de 1 To ne contourne pas la limite physique de C:. Si A puis B utilisent des volumes distincts, comptabiliser les deux ensembles ; arrêter A ne libère pas son stockage. Conserver un seul ensemble de travail dans l’enveloppe, sans effacer l’ancien sans autorisation. Les durées de rétention ne doivent jamais prévaloir sur la suspension au seuil disque.

## Conditions de passage à l’exécution et risques

1. **Compteur Docker incohérent** : inventaires et ports complétés, mais `info` annonce 4 conteneurs actifs tandis que `ps`, `inspect` et `stats` n’en montrent aucun. Ne pas inventer leur consommation ni réparer/redémarrer Docker dans l’audit ; résoudre cet écart avant exécution.
2. **Mémoire hôte** : les anciens seuils fixes de RAM Windows libre sont remplacés par une vérification conjointe de la croissance résidente WSL, des usages Windows et d’au moins 1 Gio de marge non déjà réservée. Les **1,367 Gio libres** ne permettent pas de couvrir les plafonds du scénario plus la marge. Aucun lancement approuvé sur ce relevé ; ne pas fermer automatiquement d’applications ni arrêter de TP.
3. **Budgets partagés** : les 7,611 Gio ne sont pas exclusifs à SocialTrend ; les anciens conteneurs n’ont aucune limite mémoire/CPU explicite dans les champs inspectés. Leur redémarrage pourrait consommer le budget. B doit être redimensionné ou bénéficier de ressources réellement disponibles et mesurées avant validation définitive ; aucune augmentation WSL automatique.
4. **Petites JVM** : les heaps HDFS/master et les executors 512 Mio sont volontairement bas ; vérifier démarrage, GC, RSS et OOM sur des essais courts. Si insuffisant, réviser les profils ou le matériel ; ne pas désactiver les contrôles ni dépasser silencieusement l’enveloppe.
5. **Distribution pédagogique** : réplication HDFS 2 et deux workers sur un disque unique ne protègent ni d’une panne physique ni de la perte du NameNode. Kafka et MongoDB restent uniques.
6. **Checkpoint NameNode** : aucun SecondaryNameNode permanent dans le minimum. Limiter les sessions de démonstration et prévoir une procédure de checkpoint HDFS contrôlée avant usage prolongé ; les edits ne doivent pas croître sans surveillance. Un service de checkpoint supplémentaire demanderait un nouveau budget et ne fournit pas de HA.
7. **Tests d’acceptation futurs** : constater deux DataNodes vivants et deux workers enregistrés ; observer des tâches sur chaque worker et des blocs répliqués ; tester reprise et volumes persistants. Documenter CPU/RSS, latence, lag Kafka, croissance disque et surcoût des métriques. Aucun de ces résultats n’est revendiqué ici.

Sources de dimensionnement : [configuration Spark](https://spark.apache.org/docs/3.5.10/configuration.html), [Spark Standalone](https://spark.apache.org/docs/3.5.10/spark-standalone.html), [KRaft](https://kafka.apache.org/43/operations/kraft/), [configuration WiredTiger MongoDB 8.0](https://www.mongodb.com/docs/v8.0/reference/configuration-options/#mongodb-setting-storage.wiredTiger.engineConfig.cacheSizeGB), [prérequis Grafana](https://grafana.com/docs/grafana/latest/setup-grafana/installation/), [stockage Prometheus](https://prometheus.io/docs/prometheus/latest/storage/) et [réglages WSL](https://learn.microsoft.com/en-us/windows/wsl/wsl-config). Les plafonds des tableaux sont des choix de projet, pas des recommandations officielles des éditeurs.
