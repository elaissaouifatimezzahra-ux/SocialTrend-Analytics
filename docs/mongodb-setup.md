# MongoDB A — tâche 2.4

## Périmètre et état au 5 décembre 2026

**Tâche 2.4 clôturée : 26/26 critères PASS**, avec les 25 preuves techniques précédentes conservées et le critère 24 confirmé manuellement par l’utilisateur. La nouvelle enveloppe MongoDB de **3 Gio**, exceptionnellement autorisée, est vérifiée avec la baseline historique intacte. La cause de la variation globale disque reste non déterminée ; cette décision ne constitue pas son explication. Le test Spark–MongoDB reste **NON EXÉCUTÉ et reporté à la tâche 2.5**, sous réserve de qualification de sécurité du connecteur. Aucune tâche 2.5, collecte ou fonctionnalité métier commencée.

**Complément ultérieur — tâche 2.5 :** le paragraphe précédent décrit la clôture historique 2.4. La liaison Spark–MongoDB via PyMongo est désormais validée par groupes : trois agrégats persistants, cohérents avec Parquet, et réécriture idempotente. Le connecteur Java n’a pas été installé ; ses réserves restent ouvertes. L’exception MongoDB de 1024 Mio et le budget disque exceptionnel de 4 Gio concernent uniquement cette intégration ; les 26 preuves individuelles, les mesures précédentes et la baseline restent conservées. Voir [la validation et les gardes applicables](integration-setup.md).

Le dépôt était propre, synchronisé avec `origin/main`, commit **`7939cec`**. Aucun ancien conteneur actif. Diagnostic initial : Windows **15,715 Gio** au total, **3,315 Gio** disponibles ; C: **146,820 Gio** libres ; Docker **7,611 Gio**, `MemAvailable` **7 513 212 Kio**. Ces valeurs sont des relevés, pas des réservations.

## Confirmation manuelle et décision de clôture

L’utilisateur confirme avoir ouvert **SocialTrend technical - read only → socialtrend_technical → records**, appliqué `{run_id: "mongo-20261205-b"}` et observé **« 1–4 of 4 »** : alpha **7**, beta **3**, alpha **5**, beta **11**. Le critère 24 est **PASS par observation manuelle rapportée par l’utilisateur**. Aucun test graphique automatisé ni capture d’écran automatisée n’est revendiqué ; le helper Windows reste indisponible.

L’utilisateur autorise exceptionnellement le passage du budget supplémentaire **MongoDB seul de 2 à 3 Gio**, pour permettre la clôture après la variation disque constatée. La marge de sécurité initiale de 0,1 Gio est conservée : nouvelle garde **2,9 Gio**, limite autorisée **3 Gio**, réserve hôte **12 Gio** inchangée. Aucun budget HDFS, Kafka, Spark, ni budget de rétention des données n’est modifié. Cette autorisation ne permet pas de téléchargement ou de reconstruction supplémentaire dans cette clôture.

Baseline historique exacte : **157 614 321 664 octets libres**, relevée le **5 décembre 2026 à 13:14:59.5750656 UTC**, fichier inchangé. SHA-256 avant/après clôture : **`2e1091c0efb6b6406b40b28e2c1d3cb94094dfbd9b3be9f128501ebfbd8da1ca`**. Les relevés de dépassement antérieurs restent ci-dessous et dans les preuves locales.

Nouveau contrôle réel, sans démarrage : C: **144,465141 Gio** libres, variation globale **2,324635 Gio**, sous **2,9 Gio** et **3 Gio** ; réserve de 12 Gio respectée. **Garde disque PASS.** Windows **3,019810 Gio** disponibles, Docker `MemAvailable` **7 042 092 Kio** au précontrôle ; gardes mémoire existantes conservées.

Attribution connue : une image MongoDB officielle téléchargée et un volume technique dédiés, avec les tailles mesurées ci-dessous ; aucun JAR supplémentaire. Ces compteurs logiques ne constituent pas une mesure exacte de croissance physique attribuable au projet, notamment à cause du partage de couches et du VHDX. **La totalité des 2,324635 Gio de variation globale C: n’est pas imputée à MongoDB** ; la part Windows/VHDX/autres usages reste non déterminée. Aucun chiffre d’attribution physique exact n’est inventé et aucune baseline n’est réinitialisée.

`disk-guard.ps1` centralise la même politique pour le lanceur et ses tests. **Seuls cinq tests ciblés de garde sont exécutés lors de cette clôture**, tous PASS : extension au-delà de l’ancien budget, frontière de sécurité à l’octet, réserve de 12 Gio, limite de 3 Gio sans contournement du seuil prudent, espace récupéré sans remise à zéro. Les anciens tests MongoDB ne sont pas rejoués. Aucun état Docker modifié.

## Image, matériel et budget

| Élément | Vérification réelle |
| --- | --- |
| Référence | `mongo:8.0.38`, Docker Official Image, Linux amd64 |
| Digest amd64 et ID Docker local | `sha256:872223afd9b2ea8688ed47dad8abbc1eef89d8f2ef4c4a1bebfb448f09420ae2` |
| Index multi-plateforme lors de la qualification | `sha256:9441accde1ef1963cd2c03f8b375d0e68fd0eec1ee087fb5735a4a688023e4f4` |
| Octets compressés, somme des couches du manifeste | **322 870 782**, soit **307,91 Mio** |
| Taille locale `.Size` | **1 294 268 001 octets**, environ **1 234,31 Mio** ; compteur distinct du stockage physique |
| Version serveur exécutée | **8.0.38** |
| Shell embarqué | **mongosh 2.14.3** |
| CPU / noyau | AVX et AVX2 présents ; `6.18.58.1-microsoft-standard-WSL2`, hors plage incompatible 6.19–7.0.13 |

Le téléchargement unique a été autorisé dans **2 Gio supplémentaires**, après estimation conservatrice d’environ **1,8 Gio** incluant image, cache compressé et données techniques. Surveillance C: toutes les 2 secondes : plus grande croissance globale observée pendant le pull **1,329185 Gio**, sous garde de sécurité **1,9 Gio**. Pas de reconstruction ni téléchargement d’image de relais. L’ancien `mongo:8` **8.3.17** et son digest restent intacts ; le tag flottant n’est pas utilisé.

La baseline `infrastructure/runtime/mongodb/baseline.json` précède le téléchargement et n’est pas réinitialisée. Après la décision exceptionnelle de clôture ci-dessus, le lanceur refuse un dépassement observé de **2,9 Gio**, dans l’enveloppe autorisée de **3 Gio**, ou une réserve C: inférieure à **12 Gio**. La garde de **1,9 Gio** s’appliquait au téléchargement et à la première validation sous budget de 2 Gio ; son historique reste conservé. Les fluctuations Windows/VHDX ne sont pas attribuées exclusivement à MongoDB. Les tailles compressées, `.Size`, cache Docker et VHDX ne doivent pas être additionnées comme des octets physiques disjoints. Aucun nettoyage global.

## Architecture, stockage et mémoire

- Profil **`mongodb`**, service `mongodb`, réseau **`socialtrend-a_backend` interne uniquement**, port **27017 non publié**. Aucun replica set, sharding ou service d’administration permanent.
- Volume **`socialtrend-a_mongo-data:/data/db`**, séparé de `mongo_data` et de tous les volumes TP. L’autre VOLUME de l’image, `/data/configdb`, est remplacé par un tmpfs de 1 Mio : aucun volume anonyme ajouté.
- Utilisateur **999:999**, racine en lecture seule, capacités supprimées, `no-new-privileges`, **0,50 CPU**, **640 Mio** mémoire totale et swap additionnel interdit, 128 PID. `/tmp` privé 0700, 32 Mio, `noexec,nosuid,nodev`.
- WiredTiger : `cacheSizeGB: 0.256`. Option effective vérifiée par `getCmdLineOpts` ; compteur réel **274 726 912 octets**, soit **262 Mio** de cache maximum. Le cache n’est pas la RAM totale : connexions, journal, index, processus mongosh et cache système sont également à financer dans le plafond.
- 32 connexions serveur maximum, compression réseau désactivée (`disabled`, option officielle). Compression des données WiredTiger conservée. Journal de durabilité conservé ; aucune prétention de quota disque dur.
- Logs stdout avec rotation Docker **5 Mio × 3** ; diagnostics FTDC désactivés. Le healthcheck s’authentifie comme lecteur puis effectue une vraie consultation de la collection technique ; un simple ping sans authentification ne suffit pas.

Seuils conservateurs, incluant **1 Gio de marge système**, avec actualisation avant chaque démarrage :

| Scénario | Windows disponible exigé | Docker MemAvailable exigé |
| --- | --- | --- |
| MongoDB seul | **1,625 Gio** | **1,625 Gio** |
| MongoDB + relais + Compass | **2,1875 Gio** | **1,6875 Gio** |
| Spark local + MongoDB, sans GUI | **3,375 Gio** | **3,375 Gio** |
| Spark + MongoDB + relais + Compass | **3,9375 Gio** | **3,4375 Gio** |

Compass reçoit une enveloppe Windows supplémentaire **512 Mio**, distincte de la marge de 1 Gio. Les plafonds complets des autres services SocialTrend actifs s’ajoutent aux gardes. HDFS/Kafka/Spark sont restés arrêtés pendant cette tâche. Les anciennes gardes Spark/HDFS/Kafka ne sont pas modifiées.

## Authentification et rôles

Trois identités distinctes, authentifiées sur `admin`, sans mot de passe dans les arguments CLI, variables Docker inspectables, fichiers suivis ou logs :

| Identité | Rôle et limites |
| --- | --- |
| `socialtrend_admin` | Administration `root`, utilisée uniquement pour initialisation, diagnostic et contrôle des droits |
| `socialtrend_writer` | Rôle personnalisé : `find`, `insert`, `update` sur les neuf futures collections et les deux collections techniques prévues ; aucun droit de suppression, d’administration ou de création d’utilisateur |
| `socialtrend_reader` | Rôle personnalisé : `find`, `listIndexes` sur ces seules collections ; `listCollections` autorisé pour leur navigation Compass, sans accès documentaire aux autres collections |

Les secrets aléatoires de **32 octets**, encodés sur 43 caractères, sont conservés dans `infrastructure/runtime/mongodb/secrets/`, ignorés par Git. ACL NTFS privées : utilisateur courant et SYSTEM uniquement, sans héritage. `prepare-secrets.ps1` conserve les valeurs existantes et vérifie leurs ACL ; il ne réinitialise pas les comptes. Compose monte les fichiers requis ; les permissions UID/mode des secrets basés sur des bind mounts Windows ne sont pas présentées comme une isolation indépendante du compte du service ou de l’administrateur Docker.

L’entrypoint officiel crée le compte administrateur puis exécute `init.js` sur un serveur temporaire lié à loopback, avant le démarrage authentifié interne. La garde `storage-guard.sh` refuse tout volume non vide inconnu, étranger ou partiellement initialisé. Le marqueur `.socialtrend-storage-ready` n’est écrit qu’après création des comptes/rôles/index et identité. Au redémarrage : marqueur et WiredTiger requis, aucun bootstrap rejoué. En cas d’initialisation interrompue, **audit manuel**, pas de reset automatique ou récupération silencieuse.

Changer un fichier secret ne change pas un utilisateur persistant : une rotation demande une procédure administrative dédiée, hors de cette tâche.

## Base et collections

`socialtrend_db` est préparée avec la seule collection technique `_infrastructure_meta`. Les futures collections métier restent **non créées**, sans schéma prématuré :

`trends`, `hashtag_stats`, `sentiment_stats`, `topic_stats`, `hourly_metrics`, `daily_metrics`, `alerts`, `pipeline_metrics`, `reports`.

Les tests utilisent **`socialtrend_technical.records`** ; `spark_records` est réservée au test complémentaire éventuel. Quatre documents du run **`mongo-20261205-b`** sont conservés. Exemple synthétique publiable, sans secret ni donnée personnelle :

```javascript
{ _id: "technical-run:0", run_id: "technical-run", event_id: "technical-run:0",
  observed_at: ISODate("2026-12-05T00:00:00Z"), category: "alpha", value: 7 }
```

Validation JSON Schema stricte : champs techniques requis, types string/date/int, catégories alpha/beta, entier positif, pas de champ supplémentaire. Index unique **`technical_event_unique`** sur `event_id`, index temporel **`technical_observed_at`** sur `observed_at:-1`, plus `_id` natif. Le test vérifie le rejet du doublon **11000**, du document invalide **121** et l’utilisation de l’index temporel par une requête avec hint ; ce n’est pas une mesure de performance.

Insertion initiale de trois documents ; modification ciblée du premier, upsert d’un quatrième puis répétition sans insertion/modification supplémentaire. Agrégation finale **alpha=12, beta=14**, quatre documents intacts. Neuf opérations non autorisées rejetées **code 13** : lecture/écritures anonymes, écritures/suppression du lecteur, accès administratif et base non approuvée du writer. Aucune suppression technique nécessaire ni exécutée.

### TTL et croissance

Un index TTL sur un champ Date pourrait appliquer une future expiration via `expireAfterSeconds`. Aucun TTL n’est créé : la rétention métier n’est pas validée. TTL est asynchrone, ne constitue pas un quota, ne réduit pas automatiquement le VHDX et ne remplace pas les suppressions à la source. Budget MongoDB de phase 1 **1 Gio avec journal/index**, garde de suspension plutôt que suppression implicite. Les tests actuels ne prouvent pas une charge métier prolongée ; surveiller `dbStats`, `du` et C: avant extension.

## Persistance et tests réels

MongoDB a été arrêté proprement, **exit 0 sans OOM**, log `mongod shutdown complete`, puis repris dans le même conteneur et le même volume, healthcheck authentifié healthy. Comparaison exacte avant/après : documents, index, UUID utilisateurs, rôles, empreintes SHA-256 des structures d’authentification calculées côté serveur (jamais les mots de passe publiés), identité du stockage.

- Génération du stockage : **`39e6fd60-36a3-4263-b923-175a8eb203d0`**, inchangée.
- SHA-256 des quatre documents : **`a8ead22d0e5dfaa86f7ed5b5939d9a044d9333fbdd88eef12b94b8ed94d48c82`**, inchangé.
- Preuve locale : `infrastructure/runtime/mongodb/integration-proof-mongo-20261205-b.json`, exclue de Git. Tests précédents et diagnostics conservés ; le run B n’est pas réinséré lors de la reprise du cycle.

Automatisation : **5 tests locaux PASS** (2 Compose/sécurité, 3 gardes de stockage), **4 méthodes d’intégration PASS après correction et reprise ciblée**, et **1 test réel du relais Windows PASS**. Ce dernier vérifie le binding localhost, les protections du conteneur et une lecture anonyme rejetée via le protocole MongoDB réel, sans installation de client supplémentaire. Console lecteur documentée également vérifiée : quatre documents consultables, aucun mot de passe dans sa sortie ni dans les logs/configuration Docker. Les tests locaux utilisent Git Bash déjà installé, sans téléchargement ; leurs répertoires temporaires sont conservés sous runtime. Les scénarios de stockage vide, partiel, valide et étranger sont vérifiés sans toucher à un volume Docker.

Historique des échecs, sans les assimiler à des PASS initiaux :

1. `assert.eq` n’est pas une API d’assertion compatible avec ce mongosh : remplacement par `require('assert').strict`, puis CRUD complet PASS sous un nouveau run, sans réinitialiser les données.
2. Cycle refusé à **1,139816 Gio**, sous **1,625 Gio**, avant arrêt. Après remontée naturelle, reprise du seul test de persistance, PASS ; garde inchangée.
3. Réapplication d’ACL déjà privées via `Set-Acl` refusée (`SeSecurityPrivilege`). Correction : vérifier et conserver les ACL existantes, utiliser les droits DACL pour les seuls nouveaux fichiers, sans privilège ou réglage Windows global supplémentaire.
4. Référence du relais Python initialement tronquée : Docker refuse le digest avant tout téléchargement. Digest local complet rétabli et assertion SHA-256 de 64 caractères ajoutée aux tests.
5. Compass héritait de `ELECTRON_RUN_AS_NODE` du processus Codex et ne lançait pas de fenêtre : retrait uniquement dans le processus enfant du lanceur, sans changement Windows global, puis fenêtre et authentification Compass confirmées.
6. Helper de contrôle visuel Windows indisponible (`native pipe ... os error 2`) : pas de capture ni de clic automatisé revendiqué ; confirmation visuelle ensuite fournie par l’utilisateur pour la clôture.

## Résultat des 26 critères

| Nº | Critère | Résultat réel |
| --- | --- | --- |
| 1 | Syntaxe Compose | **PASS** |
| 2 | Identification/intégrité image | **PASS**, digest officiel amd64 et image locale concordants |
| 3 | Version MongoDB | **PASS**, 8.0.38 exécutée |
| 4 | Démarrage | **PASS** |
| 5 | Healthcheck fonctionnel | **PASS**, authentification et vraie lecture |
| 6 | WiredTiger | **PASS** |
| 7 | Cache configuré | **PASS**, 0.256 et 274 726 912 octets effectifs |
| 8 | Administration authentifiée | **PASS** |
| 9 | Refus sans authentification | **PASS**, quatre opérations rejetées |
| 10 | Droits writer | **PASS**, périmètre borné |
| 11 | Lecture seule | **PASS**, mutations rejetées |
| 12 | Espace technique isolé | **PASS** |
| 13 | Insertion synthétique | **PASS** |
| 14 | Lecture/intégrité | **PASS** |
| 15 | Modification/upsert idempotent | **PASS** |
| 16 | Index/unicité/temps | **PASS** |
| 17 | Agrégation | **PASS**, 12/14 |
| 18 | Validation de schéma | **PASS**, rejet 121 |
| 19 | Arrêt gracieux | **PASS**, sortie 0, sans OOM |
| 20 | Redémarrage contrôlé | **PASS** |
| 21 | Persistance documents/index | **PASS**, snapshots identiques |
| 22 | Comptes non réinitialisés | **PASS**, identités/rôles/empreintes inchangés |
| 23 | Isolation réseau | **PASS**, serveur privé, relais localhost uniquement |
| 24 | Accès graphique local | **PASS manuel**, utilisateur : filtre du run B, « 1–4 of 4 », valeurs 7/3/5/11 ; aucun test graphique automatisé |
| 25 | CPU/RAM/disque | **PASS**, mesures antérieures conservées, nouvelle garde disque MongoDB 3 Gio vérifiée |
| 26 | Préservation anciens TP/volumes | **PASS**, inventaires comparés, aucun nettoyage |

## Mesures et anomalies de la première clôture, avant extension du budget

MongoDB reste **running/healthy**, relais facultatif **running**, Compass ouvert. HDFS, Kafka et Spark restent arrêtés comme à l’entrée de cette tâche. Aucun ancien service redémarré ni volume supprimé. Dernier échantillon des conteneurs : MongoDB **205,8 Mio / 640 Mio**, **0,40 % CPU** ; relais **16,61 Mio / 64 Mio**, **0,03 % CPU**. `/data/db` occupe **205 496 Kio** alloués, journal inclus ; ce compteur n’inclut pas l’image, le cache ni le VHDX.

Lors de la première clôture : Docker `MemAvailable` **6 885 532 Kio** ; RAM Windows fluctuante, **1,513683 Gio** à un relevé puis **2,482471 Gio** au relevé de budget. C: **144,709270 Gio** libres à ce dernier relevé. Variation globale depuis la baseline **2,080505 Gio**, donc **ancienne garde 1,9 Gio refusée et ancienne limite globale 2 Gio non validée**. Les téléchargements avaient terminé sous le maximum échantillonné de 1,329185 Gio ; aucun nouveau JAR ou image n’a été ajouté ensuite. La taille `.Size` d’image et le volume ne permettent pas d’attribuer toute la variation Windows/VHDX. Aucun nouveau démarrage, téléchargement, nettoyage ou reset de baseline n’a contourné cet écart. La décision explicite de l’utilisateur sur la nouvelle enveloppe et son contrôle sont consignés plus haut ; **l’origine du dépassement reste non déterminée**.

Préservation vérifiée : **27 conteneurs préexistants conservés**, dont **14 TP strictement inchangés** (ID, état, configuration, montages et réseau). Les champs DNS vides de six anciens jobs Spark sont sérialisés `null → []`, sans ajout de valeur DNS ; aucune autre différence de configuration constatée. Toutes les anciennes images et les 14 anciens volumes sont présents ; seules **une image MongoDB** et **un volume mongo-data** sont ajoutés.

Anomalie réseau indépendante à suivre : l’ID du **bridge Docker global** est passé de `6150f1f2ad8c...` à `1541b1372421...` pendant la session. Cause **non déterminée** ; aucune commande de réparation, suppression ou modification globale de réseau n’a été exécutée. Les sept autres IDs de réseaux, notamment backend/edge et les réseaux TP, sont inchangés. Ce constat n’est pas présenté comme une réparation du problème bridge historique.

Les preuves de préservation, budget, persistance et connexion Compass sont locales sous `infrastructure/runtime/mongodb/`, exclues de Git. Le compte lecteur et les quatre documents techniques restent disponibles lorsque le relais est actif ; aucune inspection visuelle automatique n’a pu être réalisée faute de helper Windows disponible.

## Accès Compass et limites réseau

Compass **1.53.2** est déjà installé sous `%LOCALAPPDATA%\MongoDBCompass`. Pas d’installation effectuée. Un relais Python utilisant **l’image 3.11.18 existante** publie **uniquement 127.0.0.1:27018**, destination fixe **`mongodb:27017`**, profils `mongodb`/`mongodb-admin`, utilisateur 65534, racine en lecture seule, **64 Mio / 0,10 CPU**, huit clients maximum et timeout d’inactivité 300 s. Aucun mot de passe ni log de trame dans le relais.

Le serveur reste exclusivement sur backend interne ; le relais rejoint backend et edge pour contourner la limitation Docker de publication sur réseau strictement interne déjà observée en HDFS. Sortie possible via edge : ce n’est pas une interdiction réseau système de toute connexion sortante. La destination applicative est fixe ; pas de proxy ouvert ni TLS ajouté. Authentification SCRAM-SHA-256 requise ; données techniques en clair sur ce réseau local de confiance, sans exposition LAN. Aucun Mongo Express.

La CLI Compass officielle charge un fichier de connexions local protégé `runtime/mongodb/secrets/compass-reader.json` ; ses arguments ne contiennent que le chemin et un identifiant non sensible. Le fichier contient une URI avec credential lecteur : **secret local privé**, jamais à copier, publier ou joindre à un rapport. Aucune connexion existante des TP exportée ou remplacée. Le serveur confirme le client `MongoDB Compass` et son authentification ; la fenêtre Windows existe. Cela ne constitue pas à lui seul une preuve visuelle du contenu des documents.

Si Compass manque sur une autre machine : télécharger séparément depuis la [page officielle Compass](https://www.mongodb.com/try/download/compass), sous une autorisation d’installation distincte ; aucune installation automatique dans cette tâche. Paramètres manuels sans secret publié : hôte `127.0.0.1`, port `27018`, utilisateur `socialtrend_reader`, authentification `admin`, SCRAM-SHA-256, `directConnection=true`, `retryWrites=false` ; saisir localement le mot de passe du fichier privé, sans l’incorporer dans une commande ou capture.

## Qualification Spark Connector et sécurité

**Référence conservée :** `org.mongodb.spark:mongo-spark-connector_2.12:10.7.0`. Documentation éditeur : Spark **3.2 à 3.5**, MongoDB **4.2+** ; Scala 2.12 correspond à Spark 3.5.10/2.12.18. Driver Java 5.1.x compatible Java 17 ; pas de garantie de prise en charge de toutes les fonctions récentes MongoDB 8.

POM réels contrôlés : dépendance runtime `mongodb-driver-sync` **`[5.1.1,5.1.99)`** ; verrouillage initial **5.1.4** à qualifier avec `mongodb-driver-core` et `bson` **5.1.4**. HEAD Maven 200 pour les quatre JAR : **221 672 / 153 556 / 1 706 141 / 508 453 octets**. Ils ne sont **pas téléchargés**, leurs checksums binaires ne sont pas déclarés vérifiés. Le POM du driver cite SLF4J 1.7.6 ; Spark embarque 2.0.7 : aucune duplication ni substitution ajoutée. La qualification exacte du classpath reste ouverte.

| Réserve vérifiée | Applicabilité et limite |
| --- | --- |
| Serveur 8.0.38 | Release publique postérieure aux corrections 8.0.37, notamment CVE-2026-118383 et série 120804–120813. Pas de blocage identifié pour les tests standalone locaux contrôlés ; aucune certification exhaustive |
| OpenSSL Noble embarqué 3.0.13-0ubuntu3.17 | **USN-9466-1 du 3 décembre : correctif 3.18 non embarqué**, notamment CVE-2026-107493, 107496, 121482, 84786. Pas de TLS, CMS, CRL, DANE ou certificats PEM non fiables configurés dans ces tests ; réduction d’exposition, pas de correctif appliqué. Réétudier avant activation TLS ou entrée non fiable |
| glibc 2.39-0ubuntu8.12 | Paquet security Ubuntu du 12 novembre embarqué, correctifs de ce paquet identifiés ; pas de scan OS/transitif exhaustif |
| **CVE-2026-144282**, connecteur 10.7.0 | Avis CNA du 3 décembre : fuite d’URI avec credentials dans les métadonnées du catalogue Spark. **Version affectée**, aucune levée de réserve. Ne pas placer de secrets dans un catalogue ; une stratégie vérifiée est nécessaire avant le test complémentaire |
| **CVE-2026-141347**, driver 5.1.4 | Décodage POJO/discriminators non fiables, correctif 5.16.0. Chemin à qualifier dans le connecteur ; pas de substitution du driver hors plage POM sans étude/autorisation |
| **CVE-2026-129932**, driver 5.1.4 | Redirection via DNS SRV, correctif 5.13.0. Proposition future limitée à une URI standard vers le service fixe, sans `mongodb+srv` ; ce n’est pas un patch |
| **CVE-2026-88032 / 88033**, driver 5.1.4 | Chiffrement réactif avec KMS et GridFS ; aucun usage de ces fonctions dans le test envisagé. Réserves conservées, correctif 5.11.1 hors plage initiale |
| Compass 1.53.2 | Hors plages affectées des avis CVE-2026-144227 et 144244 du 3 décembre ; serveur local connu, aucun export CSV. Pas d’audit exhaustif Electron/Node/de ses dépendances |

**Test Spark–MongoDB complémentaire NON EXÉCUTÉ, reporté à la tâche 2.5 par décision utilisateur**, sous réserve de qualification de sécurité du connecteur. Lors de la première validation, le relevé avec Compass actif **2,599 Gio** était sous **3,9375 Gio** pour ce scénario ; même sans GUI, **3,375 Gio** seraient requis. Aucun téléchargement Maven inutile ni reconstruction de Spark. Pas de remplacement silencieux d’une référence, de change streams, de transaction multidocument ou de replica set. Le standalone convient à l’essai Batch prévu, pas à une source Streaming par change streams. La tâche **2.5 n’est pas commencée**.

## Démonstration pratique PowerShell

Depuis la racine du dépôt, les lanceurs mesurent la mémoire et le disque et refusent les démarrages sous garde. Les secrets existants sont conservés :

```powershell
& ./infrastructure/mongodb/start-mongodb.ps1
docker compose -f infrastructure/compose.yaml --profile mongodb ps mongodb
docker exec -it socialtrend-a-mongodb-1 mongosh --quiet --nodb --shell /opt/socialtrend-mongodb/console.js
```

Dans ce shell **lecteur** :

```javascript
db.records.find({run_id: "mongo-20261205-b"}).sort({_id: 1})
db.records.getIndexes()
db.records.aggregate([
  {$match: {run_id: "mongo-20261205-b"}},
  {$group: {_id: "$category", total: {$sum: "$value"}}},
  {$sort: {_id: 1}}
])
```

Administration diagnostique, sans password en ligne de commande :

```powershell
docker exec -it -e SOCIALTREND_MONGO_ROLE=admin socialtrend-a-mongodb-1 mongosh --quiet --nodb --shell /opt/socialtrend-mongodb/console.js
```

```javascript
db.getSiblingDB("admin").serverStatus().wiredTiger.cache["maximum bytes configured"]
db.getSiblingDB("admin").runCommand({getCmdLineOpts: 1}).parsed.storage
```

Compass facultatif, uniquement si sa garde est satisfaite :

```powershell
& ./infrastructure/mongodb/open-compass.ps1
```

Dans Compass, ouvrir **SocialTrend technical - read only → socialtrend_technical → records**, filtre `{run_id: "mongo-20261205-b"}`. Les quatre valeurs sont **7, 3, 5, 11**. Le compte ne permet pas de les modifier. Lancer et arrêter seulement le relais ne change pas les données :

```powershell
docker compose -f infrastructure/compose.yaml --profile mongodb --profile mongodb-admin stop mongodb-proxy
docker compose -f infrastructure/compose.yaml --profile mongodb stop --timeout 60 mongodb
```

Ne jamais lancer `validate.js` de nouveau avec le même run : il refuse tout écrasement. Pour une nouvelle validation explicitement souhaitée, utiliser un identifiant neuf. Pour reprendre uniquement le test de persistance sans réinsertion :

```powershell
$env:SOCIALTREND_MONGODB_INTEGRATION='1'
$env:SOCIALTREND_MONGODB_LIFECYCLE='1'
$env:SOCIALTREND_MONGO_TEST_RUN='mongo-20261205-b'
$env:SOCIALTREND_MONGODB_RESUME_EVIDENCE=(Resolve-Path './infrastructure/runtime/mongodb/integration-proof-mongo-20261205-b.json').Path
python tests/infrastructure/test_mongodb_infrastructure.py MongoDBIntegrationTests.test_03_graceful_restart_and_persistence -v
```

Sur un clone sans baseline locale, consigner un prédiagnostic et le budget **avant** téléchargement ; ne pas recréer la baseline d’une session existante pour contourner une garde. L’image est épinglée avec `pull_policy: never` et les scripts ne la téléchargent pas implicitement.

## Sources officielles consultées

- [Tag officiel](https://hub.docker.com/_/mongo/tags?name=8.0.38), manifeste et configuration OCI via `registry-1.docker.io/v2/library/mongo/` ; digest amd64 contrôlé avant pull puis localement.
- [Release notes 8.0 et compatibilité noyau](https://www.mongodb.com/docs/v8.0/release-notes/8.0/), [configuration serveur](https://www.mongodb.com/docs/v8.0/reference/configuration-options/), [entrypoint officiel](https://github.com/docker-library/mongo/blob/master/8.0/docker-entrypoint.sh).
- [Alertes MongoDB](https://www.mongodb.com/resources/products/alerts), fiches CNA éditeur via [API CVE](https://cveawg.mitre.org/api/cve/CVE-2026-144282), et mêmes chemins pour les autres identifiants cités ; copies locales hors Git.
- [Ubuntu USN-9466-1](https://ubuntu.com/security/notices/USN-9466-1), [glibc Noble security](https://lists.ubuntu.com/archives/noble-changes/2026-November/060861.html).
- [Compatibilité Spark Connector](https://www.mongodb.com/docs/spark-connector/v10.x/), [POM 10.7.0](https://repo.maven.apache.org/maven2/org/mongodb/spark/mongo-spark-connector_2.12/10.7.0/mongo-spark-connector_2.12-10.7.0.pom), [POM driver 5.1.4](https://repo.maven.apache.org/maven2/org/mongodb/mongodb-driver-sync/5.1.4/mongodb-driver-sync-5.1.4.pom), [compatibilité Java](https://www.mongodb.com/docs/drivers/compatibility/?driver-language=java&java-driver-framework=java-sync).
- [Compass CLI et fichier de connexion](https://www.mongodb.com/docs/compass/connect/connect-from-the-command-line/), [format exporté](https://www.mongodb.com/docs/compass/connect/favorite-connections/import-export-cli/export/).
