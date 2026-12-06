# Réseau et stockage — phase 1

## Complément réalisé phases 3–5

Le profil normal reste inchangé ; `compose.business.yaml` ajoute des montages de code/runtime privés et des profils précis par groupe. **Aucun port métier publié**. Seul le collecteur Python temporaire rejoint backend et edge pour contacter le WebSocket TLS officiel ; il n’écoute pas et ne relaie pas de connexion. HDFS, Kafka, Spark et MongoDB restent sur backend interne. Le réseau edge permet d’autres sorties en théorie : ce montage n’est pas un pare-feu de destination.

Les cinq volumes SocialTrend existants sont réutilisés avec exclusivité des processus actifs et aucune suppression. Les snapshots métier et marqueurs d’expiration sont isolés par run ; les données techniques ne sont pas candidates. Kafka/Bronze 24 h, Silver 48 h, Gold/MongoDB sept jours : portée et limites dans [le pipeline](streaming-pipeline.md). Les requêtes de démonstration HDFS ne lisent que les métadonnées internes ; la consultation MongoDB réutilise le relais **127.0.0.1:27018** et le rôle reader existants, uniquement après arrêt des autres groupes. L’UI Compass reste manuelle, aucune UI Spark permanente n’est lancée.

Inventaire : images et volumes conservés ; réseaux SocialTrend/anciens TP inchangés. Le bridge intégré change d’identifiant dans les relevés d’environnement, cause non déterminée, aucune réparation entreprise. Les anciens conteneurs de TP ne sont ni démarrés, ni modifiés, ni supprimés. Les preuves détaillées restent privées dans le runtime et [les mesures](infrastructure-sizing.md).

## Application web locale, 6 décembre 2026

FastAPI natif écoute uniquement `127.0.0.1:18000`, dashboard statique uniquement `127.0.0.1:15173`. Aucun nouveau port Big Data publié, aucun réseau TP raccordé ; le relais MongoDB existant conserve `127.0.0.1:27018`, destination fixe interne `mongodb:27017`. API authentifiée comme reader, aucun mot de passe dans le navigateur. Les ports ont été contrôlés libres avant lancement, les lectures réelles reader et ressources HTTP sont testées dans [le guide web](web-setup.md).

Aucun nouveau volume Docker pour le web. Locks en Git ; dépendances, caches, roues et Node portable dans `infrastructure/runtime/web/`, `frontend/node_modules` et `frontend/dist`, exclus de Git, enveloppe supplémentaire totale 1 Gio. Pas de changement des baselines Spark/Mongo ni des volumes existants. Silver NLP privé sous `/socialtrend/silver/enriched_posts/run_id=…` et Gold sous `/socialtrend/gold/{sentiments,topics}/run_id=…` : permissions 700 contrôlées après redémarrage. Expiration physique de ces nouveaux chemins HDFS à qualifier ; MongoDB garde `expires_at`/TTL et l’API exclut les agrégats expirés.

## Plan historique de phase 1

Plan de phase 1 du **30 novembre 2026**, statut **Proposé hors périmètres HDFS, Kafka et Spark A local réalisés**. Mise à jour HDFS/Kafka du 4 décembre, complément Spark du 5 décembre ci-dessous : HDFS A et son proxy admin sont implémentés et testés ; voir [les preuves et limites](hdfs-setup.md). Kafka A est testé sur backend interne, listeners INTERNAL 9092 et CONTROLLER 9093 sans publication Windows, volume `socialtrend-a_kafka-data` ; [preuves, rétention réellement appliquée et limites](kafka-setup.md). Les inventaires historiques et les propositions des autres composants restent à revalider avant leur mise en œuvre. Voir [le dimensionnement](infrastructure-sizing.md) et [la matrice](compatibility-matrix.md).

## État des collisions observables

**Complément MongoDB 2.4, 5 décembre :** `mongodb` n’appartient qu’au backend interne, sans port publié, volume neuf **`socialtrend-a_mongo-data`**. Le profil optionnel `mongodb-admin` ajoute un relais TCP réutilisant l’image Python existante, backend/edge, destination fixe `mongodb:27017`, seul binding **`127.0.0.1:27018`**. Compass s’authentifie comme lecteur ; une lecture anonyme depuis Windows est réellement rejetée. Aucun réseau TP raccordé, aucun TTL métier créé. [Procédures, tests et réserves](mongodb-setup.md).

Les écoutes Windows TCP ont été relevées en lecture seule. Ports distincts observés : `80, 135, 139, 445, 902, 912, 1433, 1434, 1521, 2030, 2383, 5040, 5432, 5939, 8069, 9080, 9222, 11434, 27036, 42050, 49664–49670, 49673, 49958, 50131, 51423, 55740–55742, 61210, 61212`. Cette liste ne permet pas d’attribuer chaque port à un ancien TP. Les ports UDP ont aussi été consultés ; le projet ne prévoit pas de publication UDP.

Exclusions TCP Windows observées, identiques en IPv4 et IPv6 : `80`, `50000–50059`, `50131`, `52155–52254`, `53161–53260`, `53261–53360`, `54233–54332`, `54433–54532`, `54533–54632`, `54633–54732`, `54733–54832`.

**Aucun port hôte proposé ci-dessous n’apparaît dans ces écoutes ou exclusions**, reconfirmées lors de la finalisation. L’inspection des **11 anciens conteneurs**, y compris arrêtés, relève les bindings hôte `4040, 7077, 8080` (TP Spark), `8088` (ResourceManager), `9000, 9870` (NameNode) et `27017` (MongoDB). Ils ne chevauchent aucun des 13 ports hôte SocialTrend proposés. Les ports internes identiques dans des réseaux distincts ne sont pas des collisions de publication.

Les réseaux existants sont `bridge` (172.17.0.0/16), `tp-hadoop_default` (172.18.0.0/16), `tp-spark_default` (172.19.0.0/16), `host` et `none`. Les cinq volumes inventoriés appartiennent aux anciens usages ; aucun nom `socialtrend-a_*` ou `socialtrend-b_*` n’existe. Ne rien réutiliser ou modifier. Les noms de conteneurs globaux tels que `namenode` sont déjà pris : conserver impérativement la génération des noms par Compose. L’absence de collision observée ne réserve pas un port ; revérifier juste avant une future exécution.

## Identité et réseaux Docker

**Complément Spark 2.3, 5 décembre :** `spark-local` n’utilise que backend, sans publication RPC/UI directe. Le nouveau `spark-ui-proxy` utilise backend/edge, réutilise l’image Nginx existante et publie **127.0.0.1:14040** vers la destination fixe `spark-local:4040`. L’ancien conteneur proxy HDFS est conservé intact. UI complète contrôlée depuis Windows ; Streaming et reprise vérifiés avec checkpoint et sortie Parquet locaux sur `socialtrend-a_spark-work`, pas un checkpoint HDFS. [Intégrations, état final et réserves](spark-setup.md). Aucun nouveau réseau ni ancien TP raccordé.

- Noms de projet Compose distincts envisagés : **`socialtrend-a`** et **`socialtrend-b`**. Les deux topologies ne sont pas destinées à fonctionner simultanément ; elles partagent les ports hôte proposés. La séparation des volumes évite de convertir implicitement un HDFS à un DataNode en HDFS de démonstration.
- Utiliser les noms de service DNS internes indiqués ci-dessous ; laisser Compose générer les noms de conteneurs, sans `container_name` global. Étiqueter les ressources avec le projet et la topologie.
- Réseau logique **`backend`**, bridge avec `internal: true` : NameNode et DataNode A y sont exclusivement raccordés. Les autres services restent proposés. Docker ne publie pas directement les ports d’un conteneur exclusivement interne ; leurs futures voies d’administration devront être qualifiées sans ouvrir implicitement leurs sorties. Ne raccorder aucun autre TP.
- Réseau logique **`edge`**, bridge avec sortie possible : le proxy HDFS autorisé est connecté à `edge` et `backend`, destination HTTP fixe `namenode:9870`. Aucune politique de sortie dédiée n’est ajoutée ; un proxy compromis peut initier d’autres connexions. Collecteur/frontend/NLP restent des propositions de phases futures.
- Réseau logique **`observability`**, bridge privé avec `internal: true` : Prometheus et Grafana ; Prometheus aussi sur `backend` pour les métriques. Le futur frontend reste sur `edge` ; son proxy de développement, si utilisé, nécessitera un chemin explicite vers l’API. Le plan initial privilégie les appels navigateur vers l’API publiée localement.
- Noms effectifs des réseaux : `<projet>_backend`, `<projet>_edge`, `<projet>_observability`. Aucun réseau externe existant et aucune adresse IP statique imposée. Laisser Docker choisir des sous-réseaux après contrôle de ses pools, réseaux existants et routes Windows/WSL/VPN ; ne pas inventer de CIDR supposé libre.
- Les builds et résolutions de dépendances futurs sont distincts de l’exécution sur un réseau privé ; les connecteurs devront être intégrés à l’image, pas récupérés au démarrage de chaque worker isolé.

## Plan des ports TCP

Toute publication proposée se lie à **`127.0.0.1`** uniquement. Les lignes « option » ne seront pas exposées par défaut. « Interne » signifie sans publication hôte ; les mêmes ports peuvent être utilisés dans des conteneurs différents.

| Service | Port interne proposé | Port hôte proposé | Usage et topologie |
| --- | --- | --- | --- |
| `kafka` | 9092 | Aucun | Listener clients internes ; `kafka:9092`, A/B |
| `kafka` | 9093 | Aucun | Controller KRaft uniquement, A/B |
| `kafka` | 9094 | 19092, option | Listener externe pour outils locaux ; annonce `localhost:19092` |
| `namenode` | 9000 | Aucun | RPC HDFS ; `hdfs://namenode:9000`, A/B |
| `namenode` | 9870 | Aucun | Administration interne ; aucun port publié directement en A |
| `hdfs-proxy` | 8080 | 19870, profil `admin` | Seul relais local vers `namenode:9870`, A testé ; toute adaptation B reste future |
| `datanode-1` | 9866 / 9867 | Aucun | Transfert de blocs / IPC HDFS |
| `datanode-1` | 9864 | Aucun dans HDFS A | Proposition 19864 de phase 1 non activée ; interface DataNode interne |
| `datanode-2` | 9866 / 9867 | Aucun | Transfert / IPC, B seulement |
| `datanode-2` | 9864 | 19865, option | Interface second DataNode, B |
| `spark-master` | 7077 | Aucun | RPC Standalone, B |
| `spark-master` | 8080 | 18080 | Interface master, B |
| `spark-worker-1` | 7078 / 8081 | Aucun / 18081, option | Port worker fixé / interface, B |
| `spark-worker-2` | 7078 / 8081 | Aucun / 18082, option | Même port interne, autre conteneur, B |
| `spark-driver` | 7079 / 7080 | Aucun | RPC driver / block manager fixés, B |
| `spark-local`, A | 4040 | Aucun | Application UI interne pendant le job, relais par `spark-ui-proxy` |
| `spark-ui-proxy`, A | 8080 | 14040 | Profil `spark-admin`, relais local, arrêté après démonstration |
| `spark-driver`, B | 4040 | 14040, option future | Accès B restant conceptuel, non simultané avec A |
| Executors Spark | Ports internes de transfert | Aucun | Dynamiques possibles entre membres du seul `backend` ; ne pas publier une plage sur Windows |
| `mongodb`, A | 27017 | Aucun | Serveur authentifié exclusivement sur backend ; traitements utilisent `mongodb:27017` |
| `mongodb-proxy`, A | 27018 | 27018 | Profil optionnel `mongodb-admin`, 127.0.0.1 uniquement, relais TCP fixe pour Compass |
| `api` | 8000 | 18000 | FastAPI, A ou scénario présentation |
| `frontend` | 5173 | 15173 | Serveur Vite de développement, pas un serveur de production |
| `prometheus` | 9090 | 19090 | Consultation des métriques locales |
| `grafana` | 3000 | 13000 | Dashboard infrastructure local |
| `collector`, `nlp`, `batch` | Aucun par défaut | Aucun | Jobs / clients sortants ; interfaces de métriques à définir plus tard |

Kafka doit distinguer les listeners **INTERNAL** (`kafka:9092`), **CONTROLLER** (`kafka:9093`) et, seulement si demandé, **EXTERNAL** (`localhost:19092` annoncé, port conteneur 9094). Aucun client conteneur ne doit utiliser `localhost:19092`. Le port controller ne doit pas être annoncé comme listener client. Le mode PLAINTEXT ne serait acceptable que dans cet environnement local isolé ; réétudier authentification et chiffrement avant toute exposition plus large.

Pour Spark B : driver bind `0.0.0.0` dans son conteneur, `spark.driver.host=spark-driver`, `spark.driver.port=7079`, `spark.driver.blockManager.port=7080`. Le driver est joignable par les executors sur `backend` ; aucune soumission Python en mode cluster Standalone. A utilise `local[2]`, sans ces échanges distants.

HDFS doit annoncer les noms DNS `datanode-1` / `datanode-2` joignables sur le réseau projet ; vérifier la résolution et, si nécessaire, le paramètre client de connexion par hostname. Publier seulement le NameNode RPC sur Windows ne suffit pas à rendre les transferts de blocs accessibles : la proposition exécute donc les clients HDFS dans Docker. Les liens DataNode des interfaces web peuvent pointer vers des noms internes non résolus par le navigateur Windows ; ne pas promettre tous ces liens fonctionnels par simple mapping de ports.

L’API devra écouter sur `0.0.0.0:8000` **dans le conteneur**, tout en restant publiée sur `127.0.0.1:18000` côté Windows. Le navigateur utilisera `http://localhost:18000` ; CORS sera limité à l’origine frontend `http://localhost:15173` si aucun proxy n’est retenu. Aucune variable frontend publique ne doit contenir un nom de service privé ou un secret. `.env.example` est conservé comme exemple de phase 0 ; ses ports fictifs seront révisés lors de la configuration autorisée.

## Volumes persistants proposés

Les noms effectifs seront `<projet>_<clé>` ; par exemple `socialtrend-a_hdfs-nn`. Aucun `external: true` ni montage d’un volume d’un ancien TP. Les chemins de montage sont des **cibles à configurer et à vérifier contre les images**, pas une affirmation sur leurs chemins par défaut.

| Clé de volume | Montage cible proposé | Service(s) | Rôle |
| --- | --- | --- | --- |
| `hdfs-nn` | `/var/lib/hadoop-hdfs/name` | `namenode` | Namespace, fsimage et edits ; `dfs.namenode.name.dir` explicite |
| `hdfs-dn1` | `/var/lib/hadoop-hdfs/data` | `datanode-1` | Blocs ; `dfs.datanode.data.dir` explicite |
| `hdfs-dn2` | `/var/lib/hadoop-hdfs/data` | `datanode-2`, B | Autres copies physiques ; volume distinct de dn1 |
| `kafka-data` | `/var/lib/kafka/data` | `kafka` | Segments, offsets et métadonnées KRaft ; `log.dirs` / `metadata.log.dir` explicites et non partagés |
| `mongo-data` | `/data/db` | `mongodb` | Données et journal WiredTiger, uniquement nouvelles données SocialTrend |
| `spark-work` | `/work` | `spark-local`, A | Volume réalisé : scratch, preuves et checkpoints techniques locaux ; aucun checkpoint métier |
| `spark-worker1-work` | `/var/lib/spark/work` | `spark-worker-1`, B | Scratch worker indépendant |
| `spark-worker2-work` | `/var/lib/spark/work` | `spark-worker-2`, B | Scratch indépendant ; ne pas partager le répertoire de travail des workers |
| `spark-driver-work` | `/var/lib/spark/work` | `spark-driver`, B | Scratch driver |
| `collector-state` | `/var/lib/socialtrend/collector` | `collector` | Curseur/reprise si le contrat Jetstream le permet ; pas de texte intégral en cache par défaut |
| `nlp-cache` | `/app/model-cache` | `nlp` | Cache du modèle autorisé, jamais monté dans tous les executors |
| `prometheus-data` | `/prometheus` | `prometheus` | Séries et WAL |
| `grafana-data` | `/var/lib/grafana` | `grafana` | Dashboards locaux, base et préférences ; provisionnement versionné séparé |

Prévoir `spark.local.dir` / répertoire de travail worker cohérents avec ces montages. Les checkpoints Streaming seront des **répertoires HDFS distincts par requête et version**, sous `/socialtrend/checkpoints/<query>/<version>`, physiquement stockés dans les volumes HDFS ; ils ne nécessitent pas un volume Docker séparé et ne sont pas des données temporaires.

Volumes nommés Linux préférés pour les états, plutôt que des bind mounts NTFS sous `C:` pour HDFS/Kafka/MongoDB. Code et configurations futurs pourront être montés en lecture seule ; secrets injectés hors Git, avec droits minimaux. Vérifier UID/GID des images avant écriture. Aucun changement de permissions global ou montage du socket Docker dans l’application.

Un arrêt futur du projet devra préserver les volumes. Le formatage du NameNode ne devra concerner qu’un volume nouveau identifié, jamais un volume déjà rempli ; pas de formatage automatique à chaque démarrage. Aucune commande `down -v`, `prune` ou suppression/migration de volume ne fait partie de cette étude. A et B ne partagent pas leurs états HDFS ; une éventuelle copie de données devra être autorisée et budgétée séparément.

## Profils Compose envisagés

HDFS A, Kafka A et le sous-ensemble Spark local disposent de leur [Compose exécutable](../infrastructure/compose.yaml), profils `hdfs`, `admin`, `kafka`, `spark` et `spark-admin` ; les autres scénarios restent conceptuels. Spark seul, Spark/HDFS et Spark/Kafka sont validés séparément ; leur simultanéité reste non exécutée sous sa garde mémoire. Les profils activent des groupes, sans garantir exclusion mutuelle ou santé. Vérifier les dépendances et le modèle rendu avant toute extension. Les rétentions présentées plus bas sont l’étude historique de phase 1 ; les valeurs appliquées à Kafka et leurs limites sont consignées dans [le guide d’exécution](kafka-setup.md). Les checkpoints locaux de validation 2.3 sur `spark-work` sont une exception technique isolée, sans changement du choix HDFS pour les futurs checkpoints métier.

| Profil/scénario | Services à activer ensemble | Contraintes |
| --- | --- | --- |
| `hdfs` | NameNode et dn1 | Implémenté/testé ; 896 Mio de plafonds, seuil Windows 1,875 Gio |
| `daily` | NameNode, dn1, Kafka, MongoDB, Spark local, collecteur | Projet `socialtrend-a`, 6 conteneurs ; pas de services sans profil démarrant tout par défaut |
| `demo` | NameNode, dn1, dn2, Kafka, MongoDB, master, deux workers, driver, collecteur | Projet `socialtrend-b`, 10 conteneurs ; incompatible avec `daily` sur les mêmes ports |
| `ui` | MongoDB, API, frontend | Seul ou ajouté à A après budget ; pas à B dans le plan actuel |
| `observability` | Prometheus, Grafana | Seul ou avec scénario admissible ; aucune collecte automatique de métriques des anciens TP |
| `nlp` | NameNode + dn1 du projet A, MongoDB, job NLP | Après arrêt contrôlé de la collecte/du Spark du seul projet, si ce périmètre est autorisé ; pas de changement de réplication de B implicite |
| `batch` | HDFS et MongoDB du scénario choisi + Spark local A ou master/workers/driver B | Remplace la requête Streaming ; réutilise les services Spark prévus, pas un conteneur permanent supplémentaire |
| `admin` avec `hdfs` | Proxy Nginx optionnel | Implémenté/testé ; +64 Mio et +0,10 CPU, total 960 Mio et seuil Windows 1,9375 Gio ; seul port local 19870 |

Scénario présentation complet : `ui` + `observability`, soit 5 conteneurs et 1,875 Gio de plafonds. Les noms de profils ne doivent pas masquer des démarrages implicites : un service explicitement ciblé peut être activé même avec profil, et les profils de ses dépendances ne sont pas automatiquement tous activés. Vérifier le modèle rendu par Compose avant tout futur démarrage.

## Rétention Kafka proposée

- Un seul topic brut minimisé `socialtrend.raw.posts`, **2 partitions**, réplication **1**, `cleanup.policy=delete`.
- `retention.ms=86400000` (**24 h**) ; `retention.bytes=536870912` (**512 Mio par partition**, environ 1 Gio pour les deux), `segment.bytes=67108864` (64 Mio), `segment.ms=3600000` (1 h).
- Budget Kafka total corrigé à **1,75 Gio** : environ 1 Gio de segments retenus pour le topic principal et 0,75 Gio pour dépassement par segments actifs, index, topics internes et KRaft. L’ancienne marge de 0,25 Gio ne couvrait pas prudemment ces postes. Ce n’est toujours pas une limite dure : surveiller le volume et suspendre avant dépassement.
- Désactiver l’auto-création des topics métier. Dès la première création des topics internes, proposer `offsets.topic.num.partitions=1` et `transaction.state.log.num.partitions=1` si utilisés, avec réplication/minimum ISR à 1 et segments internes de 16 Mio ; ne pas conserver implicitement les 50 partitions internes par défaut. Les topics internes peuvent être créés par Kafka ; ne pas supposer que `auto.create.topics.enable=false` empêche toute création interne. Aucun topic d’archive permanent.
- Borner aussi KRaft : propositions `metadata.log.segment.bytes=16777216` (16 Mio) et `metadata.max.retention.bytes=67108864` (64 Mio, limite souple nécessitant un snapshot). Le segment de métadonnées par défaut peut atteindre 1 Gio et n’était pas compatible avec une petite marge implicite. Les paramètres internes et leur portée sont décrits dans [la configuration officielle broker](https://kafka.apache.org/43/configuration/broker-configs/) ; rien n’est appliqué ici.
- Sécurité mémoire Kafka : proposer `max.decompressed.message.bytes=65536` (64 Kio par enregistrement décompressé) en complément des messages minimisés de 16 Kio. L’avis Apache **CVE-2026-114349** exige un plafond explicite même avec Kafka 4.3.2 ; un plafond de taille compressée ne suffit pas. Valeur à tester, aucun paramètre appliqué ici. Voir [la liste officielle Kafka](https://kafka.apache.org/community/cve-list/).
- Un éventuel topic de rejets serait limité séparément (par exemple 1 partition, 64 Mio et 6 h), sans contenu personnel inutile, **après révision du budget**. Il n’est pas inclus comme topic supplémentaire acquis.
- Producer limité à des messages minimisés de **16 Kio maximum** au départ, buffers bornés. Débit retenu **1 événement/s A, 2 événements/s B** et budget d’octets journalier proposé **512 Mio A / 1 Gio B** ; à l’atteinte, suspendre l’admission de nouvelles données, sans supprimer de données existantes. Ne pas prétendre collecter l’intégralité de Jetstream.

À titre d’estimation, 1 événement/s de 2 Kio produit environ **0,165 Gio/jour**, et 2 événements/s environ **0,330 Gio/jour**, hors enveloppes, index et compression. À 16 Kio, ces volumes deviennent environ **1,318 / 2,637 Gio/jour** : limiter seulement le nombre d’événements ne suffit pas. Ces calculs ne proviennent pas d’un échantillon réel et n’en créent aucun.

La première des limites temps/taille atteinte peut faire expirer des offsets non consommés. **24 h n’est pas une garantie de conservation minimale.** Viser un retard de traitement nettement inférieur à 6 h ; en cas d’offset perdu, signaler l’échec (`failOnDataLoss=true`) et décider d’une reprise explicite, sans ignorer silencieusement les pertes. Le serveur ne conserve pas le flux Jetstream au-delà de ce qui aura effectivement été admis.

## HDFS / Parquet et résultats

| Zone logique proposée | Contenu | Rétention initiale proposée | Contrôle de croissance |
| --- | --- | --- | --- |
| `/socialtrend/raw` | Publications minimisées, privées | 24 h | Sous-budget logique 0,5 Gio |
| `/socialtrend/clean` | Événements nettoyés autorisés | 48 h | Sous-budget logique 0,75 Gio |
| `/socialtrend/aggregated` | Agrégats relus sans identifiants publiables | 7 jours | Sous-budget logique 0,25 Gio |
| `/socialtrend/checkpoints` | Offsets/état de requêtes, potentiellement personnels | Durée de la requête et de sa fenêtre de reprise ; revue après arrêt | Réserve logique 0,5 Gio ; suspendre avant dépassement, ne jamais purger une requête active |
| `/socialtrend/quarantine` | Métadonnées minimales d’erreurs uniquement | 6 h maximum si activée | À prélever sur les budgets existants, pas un ajout illimité |

L’enveloppe initiale vise **2 Gio logiques au total**, checkpoints inclus. Les sous-budgets sont des gardes, pas des quotas déjà appliqués. Réplication HDFS **1 en A, 2 en B**, avec capacité physique visée **2,5 / 5 Gio**. Un futur quota HDFS d’espace physique doit compter les répliques ; ne pas appliquer la même valeur logique aux deux topologies. Les durées sont des maxima visés, pas une garantie de conserver tous les événements pendant toute la période : par exemple 1 Gio brut/jour en B dépasse le sous-budget brut de 0,5 Gio. Suspendre au premier seuil d’octets atteint, sans attendre la date de rétention. Réserver dans la marge HDFS les sorties temporaires de compaction et l’allocation par blocs ; compacter par petits lots bornés, jamais une copie complète simultanée des 2 Gio logiques.

Parquet Snappy, schémas explicites et UTC proposés. Partitionner par date, éventuellement par heure seulement si le volume le justifie ; éviter langue/hashtag/auteur comme clé de partition à forte cardinalité. Viser des fichiers compactés de **32 à 64 Mio**, sans attendre artificiellement cette taille à faible débit. À 30 s, un sink fichier naïf produirait jusqu’à des milliers de petits fichiers par jour ; prévoir une stratégie de sorties bornées et de compaction Batch après validation, pas un fichier par publication.

MongoDB ne contiendra par défaut que les agrégats nécessaires au dashboard. Proposer expiration à **7 jours** via champ de date et index TTL approprié, clés d’upsert stables, nombre d’index limité et budget **1 Gio** avec journal. Les expirations TTL sont asynchrones et ne garantissent pas la réduction du VHDX ; elles ne remplacent pas le contrôle de volume. Aucun brut personnel dans les exports de reporting.

Les valeurs de rétention ci-dessus ne sont pas une validation juridique ou académique. Elles devront être approuvées avec la gouvernance **avant collecte**. Aucun cycle d’expiration n’est exécuté en phase 1. Respecter l’interdiction de suppression automatique des ressources existantes : une future politique d’expiration devra recevoir une autorisation explicite, strictement limitée aux nouvelles données SocialTrend identifiées. Kafka, HDFS, MongoDB et les checkpoints ont des mécanismes distincts ; les suppressions à la source ne se propagent pas encore entre eux.

## Monitoring, logs et garde-fous

- Prometheus : **24 h**, paramètre de rétention TSDB **512 Mio** proposé ; enveloppe monitoring corrigée à **1,5 Gio** (Prometheus 1,25 Gio, Grafana 0,25 Gio). La WAL conserve au moins trois segments de 128 Mio ; head, checkpoints et compaction ajoutent des pics. La rétention tient compte de WAL/head mais ne supprime que les blocs persistants, et ne borne donc pas tout le répertoire. Ne pas présenter les 512 Mio comme un quota total. Voir [le stockage Prometheus](https://prometheus.io/docs/prometheus/latest/storage/).
- Scrape **30 s**, peu de séries ; ne pas utiliser texte, DID, identifiant de publication ou hashtag libre comme label. Pas de cAdvisor privilégié ou d’accès au socket Docker introduit dans cette phase. L’instrumentation/exporteurs reste à étudier avant d’affirmer que Kafka/HDFS/MongoDB sont supervisés.
- Logs conteneurs : rotation envisagée **5 Mio × 3 fichiers** par conteneur, sans contenu collecté ni secrets. Budgéter les logs de tous les services et ceux des daemons internes ; les limites du driver Docker ne contrôlent pas tous les fichiers écrits dans un conteneur.
- À **70 %** d’une enveloppe données : avertir ; à **85 %** : suspendre la collecte et les nouveaux imports. Suspendre également si le disque hôte descend sous **12 Gio libres**, même si un quota applicatif paraît disponible. Seuils proposés, aucune automatisation créée.
- Les volumes Docker standards n’ont pas automatiquement les quotas des tableaux. Prévoir mesures et contrôles applicatifs/quotas HDFS lors de la phase autorisée, sans promettre un quota dur par simple volume nommé.
- Effacer des fichiers Linux ou des données applicatives ne réduit pas nécessairement le fichier VHDX sur Windows. Aucune compaction, migration ou purge automatique du disque Docker ; planifier ces sujets séparément si nécessaires.

## Vérifications restantes avant mise en œuvre

Inventaires, bindings des conteneurs arrêtés, noms de volumes/réseaux, exclusions Windows et emplacement du VHDX ont été contrôlés en finalisation. Aucune collision du plan n’est constatée. Le compteur `docker info` reste incohérent avec `ps`/`inspect` ; ne pas en déduire des ressources garanties libres. Juste avant une future mise en œuvre, reconfirmer les états, routes/VPN et ports, puis vérifier chemins, UID, JVM/Python et healthchecks des images finales. Les 34,361 Gio physiques libres de C: limitent la croissance du VHDX même si `df` dans Linux annonce environ 949 Gio disponibles.

Ensuite seulement, dans une phase explicitement autorisée : préparer et valider la configuration Compose, vérifier dépendances/profils/limites rendus, puis tester la résolution DNS et les accès Kafka, HDFS, driver/executors et MongoDB. Un contrôle de port par liste d’écoutes est non intrusif mais ne réserve pas ce port ; aucun test de bind ni démarrage n’a été effectué ici.

Sources officielles : [réseaux Compose](https://docs.docker.com/compose/how-tos/networking/), [profils Compose](https://docs.docker.com/compose/how-tos/profiles/), [volumes Compose](https://docs.docker.com/reference/compose-file/volumes/), [publication locale de ports](https://docs.docker.com/engine/network/port-publishing/), [topics Kafka](https://kafka.apache.org/43/configuration/topic-configs/), [quotas HDFS](https://hadoop.apache.org/docs/r3.4.3/hadoop-project-dist/hadoop-hdfs/HdfsQuotaAdminGuide.html), [Parquet dans Spark](https://spark.apache.org/docs/3.5.10/sql-data-sources-parquet.html), [expiration MongoDB](https://www.mongodb.com/docs/manual/core/index-ttl/), [stockage Prometheus](https://prometheus.io/docs/prometheus/latest/storage/). Les valeurs proposées sont des choix de dimensionnement du projet.
