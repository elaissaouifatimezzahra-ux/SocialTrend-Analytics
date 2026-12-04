# Kafka A — tâche 2.2

## État et périmètre

Validation technique locale du **4 décembre 2026** : **22/22 critères PASS**, après les corrections et reprises détaillées ci-dessous. Un broker/controller Apache Kafka **4.3.2** fonctionne avec HDFS, sans port Kafka publié sur Windows. Cette validation porte sur des messages techniques ; elle ne valide ni un débit métier, ni une rétention observée pendant 24 heures, ni une exposition publique. Aucun collecteur ou composant de la tâche 2.3 n’est développé.

Prérequis Git vérifié avant modification : dépôt propre, `main` et `origin/main` sur `95743a9`, commit contenant HDFS validé. Les services, scripts, image et volumes HDFS sont conservés. Aucun commit/push réalisé pour Kafka.

## Artefact et JVM effectivement vérifiés

| Élément | Résultat mesuré ou inspecté |
| --- | --- |
| Image officielle | `apache/kafka:4.3.2`, Linux amd64 |
| Digest d’index du tag | `sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7` |
| Digest amd64 épinglé et ID affiché par ce moteur | `sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30` |
| Taille locale `docker image inspect .Size` | **687 507 092 octets**, soit **655,66 Mio** ; `image ls` arrondit à 688 MB |
| Couches compressées du manifeste | **238 799 351 octets**, soit **227,74 Mio** |
| Version exécutée | Kafka **4.3.2**, commit produit `0a6c96d3b61167f1` |
| JVM exécutée | **Temurin 21.0.12.1+1**, majeure 21 prise en charge par Kafka 4.3 |
| Identité de l’image | `appuser`, UID/GID **1000:1000** ; Alpine **3.24.2** |
| Entrypoint / commande d’origine | `/__cacert_entrypoint.sh` / `/etc/kafka/docker/run` |

L’image exacte était absente localement. Seule cette image a été téléchargée, après contrôle du disque, dans l’enveloppe autorisée de **2 Gio**. Prévision avant téléchargement : 1,25 Gio pour import/image et réserve hôte de 12 Gio ; disque libre alors **148,341 Gio**, contre **147,747 Gio** au dernier relevé. La variation globale d’environ 0,594 Gio n’est pas une mesure exclusive du téléchargement : Docker, WSL et Windows partagent le disque. Les tailles de couches/image ne constituent pas non plus une attribution exacte du VHDX. Aucun build ni autre téléchargement d’image.

**Écart conservé explicitement :** la référence JVM de phase 1 reste **21.0.13.1+2**. L’image officielle épinglée embarque un patch plus ancien ; ne pas prétendre que cette référence est installée ou que tous les correctifs JVM sont présents. Aucun remplacement de JVM ni image personnalisée n’est réalisé. Les réserves ci-dessous conditionnent tout élargissement d’usage.

## Configuration réalisée

Le profil Compose `kafka` ajoute seulement `socialtrend-a-kafka-1` et le volume `socialtrend-a_kafka-data`. Le broker/controller combiné, nœud **1**, utilise un quorum statique à un votant : `controller.quorum.voters=1@kafka:9093`. Identifiant stable, technique et non secret : **`4owjIvk-TKOSyAijAvDUcg`**, versionné dans `infrastructure/kafka/cluster.id`.

```text
socialtrend-a_backend (internal: true)
  namenode, datanode-1, kafka
  hdfs-proxy ── socialtrend-a_edge ── 127.0.0.1:19870

kafka:9092  INTERNAL / PLAINTEXT, annoncé aux clients internes
kafka:9093  CONTROLLER / PLAINTEXT, quorum seulement
aucune publication Kafka, aucun ZooKeeper, aucune Kafka UI
```

Le réseau backend appartient déjà au projet ; aucun nouveau réseau ni réseau externe n’est requis. L’inspection confirme l’absence de `PortBindings`, y compris pour le controller. L’affichage `9092/tcp` dans `docker ps` correspond à `EXPOSE` de l’image, **pas à une publication hôte**. Les anciens TP Kafka/ZooKeeper arrêtés publient 9092/2181 : ils restent inchangés et ne créent aucune collision ici. Le backend interne ne sépare pas ses membres entre eux ; le proxy HDFS est connecté à backend et edge, et conserve sa capacité de sortie documentée. Un membre compromis ou l’administrateur Docker reste une menace. L’isolation ne remplace ni TLS ni authentification.

Le processus Java du broker est **PID 1**, sous 1000:1000, sans capacité, sans mode privilégié, avec `no-new-privileges`, système de fichiers racine et montage de configuration en lecture seule. L’entrypoint SocialTrend remplace la procédure de lancement de l’image pour contrôler précisément l’initialisation. Les répertoires `secrets` et `shared/config` déclarés VOLUME par l’image sont remplacés par des tmpfs de 1 Mio : aucun volume anonyme créé. `/tmp` est un tmpfs de 32 Mio, `noexec,nosuid`, droits 0700.

### Persistance et refus du reformatage

Le volume est monté sur `/var/lib/kafka/data`, avec `logs/` pour les données/offsets et `metadata/` pour KRaft. La première population Docker conserve le propriétaire de l’image ; **ne pas activer `nocopy` pour ce volume Kafka**. Propriétés observées : racine **1000:0, 0700**, sous-répertoires **1000:1000, 0750**. Aucun bootstrap root/chown n’est nécessaire.

`storage-guard.sh` verrouille l’initialisation, refuse liens symboliques, identité inattendue, volume étranger et état partiel. Le formatage est autorisé **uniquement sur une racine vide** ; il n’utilise ni `--ignore-formatted` ni option forcée. Le marqueur de tentative reste présent en cas d’échec ; la prochaine tentative refuse de reformater. Le marqueur de réussite n’est écrit qu’après validation des deux `meta.properties`. À chaque reprise, cluster ID, node ID, version et identifiants distincts des répertoires sont vérifiés. Un verrou résiduel ou un stockage incomplet demande une investigation explicite, sans suppression automatique des données.

### Ressources et conditions de démarrage

| Scénario | Plafonds conteneurs | Marge Windows conservée | Seuil RAM Windows libre avant action |
| --- | --- | --- | --- |
| Kafka seul | 768 Mio / 1 CPU | 1 Gio | **1,75 Gio** |
| HDFS seul, inchangé | 896 Mio / 1 CPU | 1 Gio | **1,875 Gio** |
| HDFS + proxy, inchangé | 960 Mio / 1,10 CPU | 1 Gio | **1,9375 Gio** |
| Kafka + HDFS | 1 664 Mio / 2 CPU | 1 Gio | **2,625 Gio** |
| Kafka + HDFS + proxy | 1 728 Mio / 2,10 CPU | 1 Gio | **2,6875 Gio** |

La comparaison utilise prudemment les plafonds complets, même si HDFS est déjà actif. Vérifier également `MemAvailable` Linux : au moins plafonds du scénario + 1 Gio. Ce seuil est une garde de projet, pas une garantie contre les variations Windows/WSL. Ne pas compter le swap comme de la RAM et ne pas abaisser les anciens seuils. La garde de cycle des tests est explicite ; `compose up` exécuté manuellement ne la réalise pas automatiquement.

Kafka : heap **128–384 Mio**, mémoire directe plafonnée à **128 Mio**, 1 processeur actif vu par Java, G1, sortie sur OOM ; limite Docker **768 Mio**, swap additionnel interdit, **192 PID**, arrêt SIGTERM avec grâce **60 s**. Les **384 Mio hors heap** financent mémoire directe réellement allouée, metaspace, piles, JVM native, cache et CLI de contrôle ; ils ne sont pas tous disponibles pour du cache. Les CLI prennent un heap 16–64 Mio ; les exécuter une à une. Le healthcheck lance lui aussi une petite JVM, incluse dans ce plafond. Docker ne réserve pas automatiquement la mémoire ni les CPU indiqués.

Journalisation console ; pilote Docker `local`, **5 Mio × 3 fichiers**, hors états Kafka. Aucun fichier applicatif de log à croissance libre ; messages GC en avertissement sur stderr. Healthcheck fonctionnel `kafka-broker-api-versions.sh`, intervalle 30 s, timeout 15 s, période initiale 120 s, cinq échecs tolérés. Le premier contrôle peut échouer pendant l’élection ; aucune preuve de disponibilité n’est déduite du seul état `running`.

### Topic et budget disque

`init-topics.sh` crée le topic s’il est absent, puis vérifie partitions, réplication et paramètres. Un topic existant divergent provoque un échec, **sans altération automatique**.

| Paramètre du topic `socialtrend.raw.posts` | Valeur |
| --- | --- |
| Partitions / réplication / ISR minimum | **2 / 1 / 1** |
| `cleanup.policy` | `delete` |
| `retention.ms` | `86400000` : fenêtre configurée de 24 h |
| `retention.bytes` | `536870912` **par partition**, soit environ 1 Gio sur deux partitions |
| `segment.bytes` / `segment.ms` | 64 Mio / 1 h |
| `max.message.bytes` | 32 Kio par batch ; ce n’est pas un contrat métier de taille du texte |
| `max.decompressed.message.bytes` | **64 Kio**, aussi appliqués au broker |

La création automatique de topics est désactivée. Offsets et transactions : une partition, réplication 1, segments 16 Mio ; transaction `min.isr=1`, offsets de groupes inactifs conservés 1 440 minutes. Le topic d’état share est également configuré à une partition/réplication 1, ISR minimum 1, segments 16 Mio ; les share groups et transactions ne sont pas utilisés par ces tests. KRaft : segments 16 Mio et rétention métadonnées 64 Mio ; index des logs 1 Mio. Nettoyage contrôlé toutes les 60 s, délai de suppression 60 s. Les noms de propriétés ont été contrôlés dans la documentation et les valeurs reconnues ont été relues avec `kafka-configs --describe --all` sur le broker effectif.

Enveloppe données Kafka de phase 1 **1,75 Gio**, distincte des **2 Gio autorisés pour l’image**. La cible d’environ 1 Gio du topic laisse 0,75 Gio pour segments actifs, index, offsets, transactions, snapshots et métadonnées. **Aucun quota strict de volume n’est installé.** La rétention est asynchrone et porte sur des segments : 24 h n’est pas une garantie d’effacement individuel à la seconde, et les segments actifs peuvent dépasser l’enveloppe cible. Les topics internes compactés et snapshots ne sont pas bornés globalement par `retention.bytes` du topic principal. Des groupes/topics/transactions non bornés finiraient par dépasser le budget.

Avant chaque session, contrôler `du -sk /var/lib/kafka/data`, le disque Windows et `docker system df`. Politique initiale : aucun nouveau topic/groupe métier sans budget, alerte proposée à **70 % de 1,75 Gio**, suspension de toute nouvelle production à **85 % (1 523,2 Mio)**, réserve hôte **12 Gio**. Cette surveillance reste manuelle, sans monitoring ni arrêt automatique implémenté. Toute suppression corrective demande une autorisation ; ne pas supprimer le volume pour résoudre un manque de place. La qualification de la purge après 24 h et sous charge reste ouverte avant collecte réelle.

## Commandes reproductibles

Depuis la racine, après diagnostic et qualification de sécurité :

```powershell
docker compose -f infrastructure/compose.yaml --profile kafka config --quiet
docker compose -f infrastructure/compose.yaml --profile kafka up -d --no-deps --pull never kafka
docker compose -f infrastructure/compose.yaml --profile kafka ps kafka
docker compose -f infrastructure/compose.yaml --profile kafka exec -T kafka /bin/bash /opt/socialtrend-kafka/init-topics.sh
# Arrêt / reprise : Kafka seulement ; ne pas employer down ou down -v.
docker compose -f infrastructure/compose.yaml --profile kafka stop --timeout 60 kafka
docker compose -f infrastructure/compose.yaml --profile kafka start kafka
```

Les services HDFS n’ont pas à être recréés ou arrêtés. Aucune commande ci-dessus ne tire une image avec `pull_policy: never` ; une image absente est un blocage.

Procédure Producer/Consumer technique, pour un environnement de test autorisé uniquement :

```powershell
'technical-infrastructure-check' | docker compose -f infrastructure/compose.yaml --profile kafka exec -T -e 'KAFKA_HEAP_OPTS=-Xms16m -Xmx64m' -e 'KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=file:/opt/socialtrend-kafka/log4j2-cli.properties' kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic socialtrend.raw.posts --sync --command-property acks=all --command-property max.request.size=32768
```

Pour lire un événement précis sans parcourir de futures données réelles, utiliser les offsets relevés lors de la production :

```powershell
docker compose -f infrastructure/compose.yaml --profile kafka exec -T -e 'KAFKA_HEAP_OPTS=-Xms16m -Xmx64m' -e 'KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=file:/opt/socialtrend-kafka/log4j2-cli.properties' kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic socialtrend.raw.posts --partition 0 --offset 0 --max-messages 1 --timeout-ms 20000
```

L’exemple partition/offset 0 correspond aux preuves présentes ; il ne doit pas être réutilisé aveuglément sur de futures données métier. Le test automatisé initialise **un nouveau groupe technique unique** aux offsets de fin, produit deux messages, les consomme, puis en produit un troisième et reprend avec le même groupe. Aucun offset d’un groupe existant n’est réinitialisé. Pour gzip, la CLI Kafka 4.3.2 impose `--compression-codec gzip` : elle écrase `compression.type` fourni seulement par `--command-property`.

Tests sans installation :

```powershell
python -m unittest discover -s tests/infrastructure -p test_kafka_storage_guard.py -v
$env:SOCIALTREND_KAFKA_INTEGRATION='1'
$env:SOCIALTREND_KAFKA_LIFECYCLE='1' # Autorise arrêt/reprise de Kafka seulement.
$env:SOCIALTREND_KAFKA_EVIDENCE=Join-Path $env:TEMP 'socialtrend-kafka-evidence.json'
python -m unittest discover -s tests/infrastructure -p test_kafka_integration.py -v
```

Sans opt-in, l’intégration est **SKIP**, jamais PASS. Les tests sont compatibles avec la découverte Pytest future ; ici ils ont été exécutés avec Python **3.11.9** déjà installé et `unittest`, sans installation de Pytest. Après une interruption, `SOCIALTREND_KAFKA_RESUME_EVIDENCE` peut désigner le JSON technique précédent hors Git, pour rejouer uniquement les méthodes concernées ; ne pas réécrire les messages avant vérification de persistance. Retirer cette variable pour une nouvelle exécution complète.

## Résultats réels et preuves

| Nº | Critère | Statut | Preuve |
| --- | --- | --- | --- |
| 1 | Syntaxe Compose | PASS | `config --quiet`, configuration résolue ; services HDFS identiques avant/après |
| 2 | Image et versions | PASS | Digest amd64, Kafka 4.3.2, Java 21.0.12.1+1 exécutés ; écart patch explicité |
| 3 | Démarrage broker | PASS | Java PID 1, `Kafka Server started`, broker défencé |
| 4 | Healthcheck fonctionnel | PASS | API broker disponible, conteneur healthy |
| 5 | Quorum KRaft | PASS | Leader 1, un votant, lag 0 ; cluster ID conservé |
| 6 | Création du topic | PASS | Création puis procédure répétée sans altération |
| 7 | Deux partitions | PASS | Partitions 0 et 1 décrites par le broker |
| 8 | Réplication | PASS | Réplicas/ISR 1 sur les deux partitions |
| 9 | Rétention configurée | PASS | Valeurs exactes relues ; pas un test de purge après 24 h |
| 10 | Production technique | PASS | Accusés `acks=all`, cinq petits messages acceptés au total, aucun contenu réel |
| 11 | Consommation | PASS | Deux messages puis un troisième, lus effectivement |
| 12 | Intégrité | PASS | Valeurs exactes comparées ; trois messages de référence et SHA-256 ci-dessous |
| 13 | Offsets et groupes | PASS | Groupe unique, offsets 3/2, lag 0 sur les deux partitions |
| 14 | Reprise de consommation | PASS | Même groupe, troisième message seul reçu après reprise |
| 15 | Arrêt gracieux | PASS | SIGTERM, hook Java et fermeture broker/controller ; exit 143, pas OOM ni SIGKILL du broker |
| 16 | Redémarrage | PASS | Deux reprises contrôlées, retour healthy, HDFS jamais arrêté |
| 17 | Persistance des messages | PASS | Trois événements de référence relus aux offsets initiaux après reprise, sans réécriture |
| 18 | Identifiant du cluster | PASS | Quorum et marqueur identiques ; hashes des métadonnées avant/après identiques |
| 19 | Ressources | PASS | Mesures Docker, volume et Windows ci-dessous, échantillons ponctuels |
| 20 | Isolation réseau | PASS | Backend interne uniquement, zéro binding hôte, un seul volume nommé dédié |
| 21 | Anciens TP préservés | PASS | 14 anciens conteneurs : IDs, état, configuration, montages et réseau inchangés ; images/volumes conservés |
| 22 | Non-régression HDFS | PASS | Neuf tests existants PASS, HTTP Windows 200, fichier initial et SHA-256 conservés |

**Automatisation : 10/10 tests locaux Kafka et 7/7 méthodes d’intégration Kafka PASS après corrections et reprises ciblées ; 9/9 tests existants HDFS PASS.** Il ne s’agit pas d’une exécution unique sans échec : historique ci-dessous. Les 14 tests locaux HDFS déjà acceptés ne sont pas rejoués, leurs fichiers étant inchangés.

Groupe de référence : `socialtrend-infra-f98772edadca4f37bd6943a28a3523ea`. Les valeurs sont `infra-check:<groupe>:0`, `:1`, `:2`, sans donnée personnelle. Partition 0 : offsets initiaux 0,1,2 ; partition 1 : offset de fin 2, déjà occupée par deux messages techniques de la première tentative de test. Ces deux messages sont conservés. Les trois valeurs triées, concaténées avec LF final, ont le SHA-256 **`79e115d3d0309384ae7b24112f9bc694c669c582a8562ee17231ef5b81643916`**.

Hashes identiques avant/après le cycle vérifié :

| Fichier dans le volume Kafka | SHA-256 |
| --- | --- |
| `logs/meta.properties` | `06e846670f1ee20846af1b62768fc786bc8570c488429136ee1d9f4ba2ee6e51` |
| `metadata/meta.properties` | `7a86ea6c11d3a89628b2ecc0b1fb5999f54b4b54b5beb52f0c64e4d841fef53f` |
| `.socialtrend-storage-ready` | `cfc216739ce49d6dcfd0d7f0a46934e6d9b759c03c681194d77c3b7a3037a7d6` |

Les logs montrent un seul formatage initial des deux répertoires, puis deux occurrences de **`Existing Kafka identity verified; no format.`**. Les nouveaux paramètres internes étaient dans le fichier mais pas encore actifs avant la première reprise ; ils ont été contrôlés sur le broker **après** reprise. Aucun reformatage ou effacement de volume.

### Mesures ponctuelles

| Mesure | Valeur observée |
| --- | --- |
| Avant démarrage Kafka, RAM Windows libre | **3,570 Gio**, seuil 2,6875 respecté |
| Docker total | **7,611 Gio**, 20 CPU visibles |
| Dernier `MemAvailable` Linux | **6 444 016 Kio**, environ **6,145 Gio** ; swap 2 Gio inutilisé |
| Dernier Windows / disque C: libres | **2,699 Gio / 147,747 Gio** |
| Kafka, dernier échantillon | **255,5 Mio / 768 Mio**, **1,60 % CPU** Docker |
| Kafka, autres échantillons pendant la session | **243–295,3 Mio**, CPU **1,25–4,01 %** ; ce ne sont pas des maxima mesurés en continu |
| NameNode / DataNode / proxy, dernier échantillon | **261,1 / 172,6 / 5,578 Mio**, CPU **0,44 / 0,18 / 0,00 %** |
| Volume Kafka `du -sk` | **248 Kio** alloués, après les tests ; ce chiffre ne comprend pas image, logs Docker ou coût du VHDX |
| Couche inscriptible du conteneur | `docker ps --size` : **12,3 kB**, indicateur distinct des volumes et de `.Size` image |

Total des quatre échantillons mémoire : environ **694,8 Mio**, contre plafonds agrégés **1 728 Mio**. Ces compteurs Docker ne sont ni toute la RAM WSL, ni le heap Java. RAM disponible variable et proche du seuil final : mesurer à nouveau avant toute prochaine action ; aucune garantie de simultanéité prolongée ou de marge pour Spark.

### Échecs intermédiaires, corrections et logs

1. Bash local a été empêché de créer ses pipes dans le sandbox Windows (erreur 5). Les mêmes tests ont été exécutés avec l’accès système nécessaire : dix PASS ; aucune dépendance installée.
2. La CLI consumer a imprimé une dépréciation sur stdout pour `--consumer-property`, faisant échouer la comparaison de contenu malgré les messages reçus. Remplacement par `--command-property`, vérifié : production/consommation/reprise PASS.
3. La garde a refusé le cycle à **2,6477 Gio**, sous 2,6875 ; aucun arrêt alors. Un relevé ultérieur est remonté naturellement à **3,0077 Gio** ; la garde a été rejouée et a autorisé l’action. Aucun seuil abaissé, service Windows/WSL changé ou HDFS arrêté.
4. Une assertion attendait un libellé absent de Kafka 4.3.2 (`Kafka Server shut down`). Les logs réels prouvaient `BrokerServer ... shut down completed` et fermeture de la file du controller, exit 143 sans OOM. Assertion corrigée ; reprise puis cycle complet rejoué avec succès. Deux reprises au total, aucun SIGKILL du broker. Un healthcheck en cours peut être interrompu à l’arrêt (code 137 du **processus de contrôle**), distinct de l’exit 143 du broker.
5. Le premier test de taille gzip avait seulement fourni `compression.type=gzip`, écrasé par la valeur CLI par défaut `none` : rejet non compressé `RecordTooLargeException`, assertion attendue incorrecte. Source officielle consultée, option corrigée en `--compression-codec gzip` : le record technique de **70 000 octets** est rejeté avec **`InvalidRecordException`**, offsets inchangés, broker healthy. L’erreur d’append correspondante dans les logs est **attendue** ; aucun record surdimensionné n’a été accepté.

Les avertissements d’activation du controller sont attendus. `Attempting to close NetworkClient that has already been closed` apparaît lors des arrêts, sans empêcher leur achèvement. `group.coordinator.rebalance.protocols=classic,consumer` est reconnu mais **déprécié pour Kafka 5.0** ; conserver cette réserve de migration, aucun changement de version anticipé. Le warning sur points/underscores dans les noms de métriques est documenté : le topic demandé utilise uniquement des points. Un diagnostic préliminaire sous réseau `none` a signalé un hostname non résolu ; ce n’est pas une erreur du broker exécuté sur backend.

## Qualification de sécurité et limites restantes

Revue ciblée des sources officielles, **sans scanner/SBOM exhaustif**. Aucun avis bloquant identifié pour ces essais techniques locaux avec configurations et producteurs de confiance. Cette conclusion n’autorise aucune exposition plus large ni réception d’événements non maîtrisés.

| Sujet | Qualification et réduction du risque |
| --- | --- |
| Kafka `CVE-2026-114349` | Correctif 4.3.2 **et** borne de décompression 64 Kio appliqués ; upgrade seul insuffisant. Test gzip négatif réussi |
| Parseurs/ConfigProvider Kafka | Les correctifs 4.3.2 couvrent notamment `CVE-2026-112375`, `111115`, `111108` ; configuration contrôlée, aucun ConfigProvider non fiable |
| OAuth `CVE-2026-110952` | Réserve conservée : le broker n’utilise ni SASL/OAUTHBEARER ni JWT ; absence d’issuer/audience non exploitable par ce mécanisme désactivé |
| JVM `CVE-2026-114938` | Patch manquant dans l’image ; CPU WSL sans AVX-512 VBMI. Mitigation officielle **`-XX:-UseBASE64Intrinsics`** effective dans la JVM PID 1 et vérifiée comme `false` dans le diagnostic ; correctif disponible 21.0.13.1+2 |
| Autres correctifs OpenJDK d’octobre | Java 21.0.12.1 précède le CPU : réserves maintenues, notamment Compiler `CVE-2026-83378` et Networking `CVE-2026-91394`. Pas de preuve permettant de les déclarer absentes. SOCKS5 (`91398`) non configuré ; pas de code/JAR, XML, certificats ou API supplémentaires fournis par une source non fiable. Isolation et confiance locale réduisent l’exposition, **ne corrigent pas la JVM** |
| Alpine / musl | `musl 1.2.6-r2`, correctif r3 pour `CVE-2026-107891` manquant : expressions régulières natives non fiables interdites ; les patterns des scripts sont fixes. Ne pas assimiler regex Java et `regcomp` musl |
| Alpine / BusyBox | `1.37.0-r31`, secdb signale `CVE-2026-140044` à r32 ; avis concernant le service httpd OpenRC root, absent de l’exécution Java non-root |
| Alpine / OpenSSL | `3.5.9-r0`, correctifs r1/r2/3.5.10 non inclus, notamment `CVE-2026-107496`, `107493`, `124709`, `120666`. Pas de CMS, QUIC ou AES-SIV ni traitement PEM fourni par l’utilisateur ; broker PLAINTEXT local, aucun chemin correspondant activé. Réserve de paquets maintenue |
| Dépendances JAR et clients futurs | Inventaire embarqué distinct des clients Spark : aucun audit transitif exhaustif réalisé. Les alertes du **client Kafka 3.4.1 de Spark** restent ouvertes pour tâche 2.3 ; le broker 4.3.2 ne les corrige pas |

Le JMX local ajouté par les scripts Kafka ne comporte aucun `JMX_PORT` configuré ou publié ; ne pas exposer une interface JMX non authentifiée. Toute utilisation sur une autre machine, activation TLS/OAuth/Connect, entrée non fiable ou collecte réelle exige de requalifier les réserves. Le patch Java de référence demeure souhaitable ; une image dérivée ou un autre digest exige justification et autorisation, sans modifier les images des TP. Les alertes HDFS/Nginx précédentes restent intégralement ouvertes dans leur propre documentation.

État en fin de validation : **Kafka, NameNode, DataNode et proxy running/healthy**. Les 14 anciens conteneurs restent arrêtés, leurs paramètres et démarrages inchangés. Les huit réseaux préexistants ont mêmes IDs et options ; seul backend reçoit l’attachement Kafka prévu. Aucune réparation du bridge global. Les 12 volumes précédents et huit images précédentes sont conservés ; un volume Kafka et une image officielle ajoutés, aucun volume anonyme persistant.

## Sources officielles consultées

- [Image/Dockerfile Apache Kafka 4.3.2](https://github.com/apache/kafka/blob/4.3.2/docker/jvm/Dockerfile) ; [registre officiel et tag](https://hub.docker.com/r/apache/kafka/tags?name=4.3.2), manifeste OCI et config obtenus via `registry-1.docker.io/v2/apache/kafka/`.
- [Java pris en charge](https://kafka.apache.org/43/operations/java-version/), [KRaft](https://kafka.apache.org/43/operations/kraft/), [configuration broker](https://kafka.apache.org/43/configuration/broker-configs/) et [topic](https://kafka.apache.org/43/configuration/topic-configs/).
- [Formatage, source exacte 4.3.2](https://github.com/apache/kafka/blob/4.3.2/core/src/main/scala/kafka/tools/StorageTool.scala) ; [ConsoleProducer et priorité de compression](https://github.com/apache/kafka/blob/4.3.2/tools/src/main/java/org/apache/kafka/tools/ConsoleProducer.java).
- [Avis de sécurité Apache Kafka](https://kafka.apache.org/community/cve-list/), [guide Temurin et mitigation Base64](https://adoptium.net/news/2026/11/temurin-november-2026-cspu-java4shell), [CPU OpenJDK octobre](https://openjdk.org/groups/vulnerability/advisories/2026-10-20).
- [Secdb officiel Alpine 3.24/main](https://secdb.alpinelinux.org/v3.24/main.json) et descriptions CNA via [API officielle CVE](https://cveawg.mitre.org/api/cve/CVE-2026-107891) ; mêmes requêtes pour les identifiants cités, dont [Compiler JVM](https://cveawg.mitre.org/api/cve/CVE-2026-83378) et [Networking JVM](https://cveawg.mitre.org/api/cve/CVE-2026-91394).

Les relevés de diagnostic bruts et preuves JSON de cette session restent hors dépôt, dans le dossier temporaire `SocialTrend-Kafka-f0fff959-2a3b-4765-afc1-86a715262588`. Les hashes et résultats utiles sont consignés ici ; ces fichiers temporaires ne sont pas nécessaires pour démarrer le service.
