# HDFS — mission 2.1

## État réel au 4 décembre 2026

**Les 18 critères sont PASS dans le périmètre local testé.** Les 14 critères acceptés du 3 décembre restent acquis ; les quatre critères restants sont maintenant vérifiés, ainsi que l’arrêt gracieux des JVM. Les trois services `namenode`, `datanode-1` et `hdfs-proxy` sont **running / healthy** au dernier contrôle. Cette validation technique ne lance aucune autre tâche de la phase 2 et ne constitue pas une qualification de production.

L’image Hadoop, les deux volumes et le fichier technique existant sont conservés. Aucun build Hadoop, formatage, réécriture du fichier technique, téléchargement d’autre image ou modification WSL. Le seul pull est celui du proxy Nginx autorisé, sous le budget de 300 Mio. La variation disque du build Hadoop antérieur reste explicitement acceptée par l’utilisateur.

## Architecture réseau effective

```text
Windows localhost:19870
          |
          v
hdfs-proxy:8080 — réseau edge (passerelle et sortie possibles)
          |
          +—— backend interne —— namenode:9870
                         |       namenode:9000 (RPC interne)
                         +—— datanode-1:9864/9866/9867 (internes)
```

- `socialtrend-a_backend` reste `internal: true`. NameNode et DataNode y sont **exclusivement** raccordés ; aucun de leurs ports n’est publié.
- Seul `hdfs-proxy`, connecté à `backend` et `edge`, publie **127.0.0.1:19870 → 8080**. Le mécanisme suit la [recommandation du mainteneur Docker](https://github.com/moby/moby/discussions/53256).
- Le profil **`admin` est optionnel** ; l’exécution HDFS sans administration utilise seulement `hdfs`. Pour le proxy, activer explicitement **les deux profils**.
- Destination HTTP fixe `http://namenode:9870`, sans hôte fourni par le client. GET/HEAD seuls ; POST et CONNECT refusés. Les chemins `fsck`, `logLevel` et `shutdown` restent refusés. Depuis la correction ciblée du 4 décembre, WebHDFS n’autorise que les listings strictement définis ci-dessous ; toutes les autres opérations restent refusées. Ces filtres ne remplacent pas l’autorisation HDFS.
- Le proxy possède une route de sortie sur `edge`. La configuration ne relaie pas de destination arbitraire, mais **aucun pare-feu de sortie dédié n’est configuré**. Un proxy compromis pourrait initier des connexions sortantes ou accéder aux ports internes du backend. Le raccordement double réseau ne rend pas cette frontière hermétique.
- Pas de publication RPC, DataNode, socket Docker ou interface sur le LAN. Les liens DataNode internes peuvent rester inaccessibles au navigateur Windows ; les transferts de fichiers via navigateur sont refusés, même si la consultation des métadonnées est maintenant autorisée.

## Correction ciblée : consultation visuelle des répertoires

Le **4 décembre 2026**, correction du refus dans **Utilities → Browse the file system**, sans reprendre la validation HDFS ni modifier Kafka. Accès direct conseillé : [explorateur SocialTrend](http://localhost:19870/explorer.html#/socialtrend). Actualiser la page après le rechargement de Nginx.

### Diagnostic précis

| Vérification effectuée avant correction | Réponse réelle | Conclusion |
| --- | --- | --- |
| Windows, `/webhdfs/v1/?op=LISTSTATUS` via 19870 | **403**, page HTML signée `nginx` | Refus immédiat par la règle Nginx bloquant tout `/webhdfs` ; ce n’est pas un diagnostic de permissions HDFS |
| Accès HTTP interne direct au NameNode, listing `/` sans identité | **200**, racine contenant `socialtrend` | WebHDFS répond réellement sur le NameNode |
| Accès interne, listing `/socialtrend` avec `user.name=dr.who` | **403 JSON**, `AccessControlException`, accès `READ_EXECUTE` refusé | Les permissions 750 sont appliquées ; l’utilisateur anonyme ne possède pas les droits du propriétaire |
| Même listing interne avec identité `hadoop` | **200 JSON**, cinq répertoires enfants | Pas d’erreur de namespace ni de service WebHDFS ; les modes 750/700 sont cohérents avec l’accès propriétaire |

**Réserve de configuration identifiée :** la propriété historique `dfs.webhdfs.enabled=false` reste présente dans le XML, mais ne désactive pas l’endpoint observé dans Hadoop 3.4.3. La source exacte de `NameNodeHttpServer.start()` appelle `initWebHdfs()` sans ce contrôle. Ne pas utiliser cette propriété comme preuve de désactivation ni comme protection. Aucun XML ou démon Hadoop n’a été modifié pour cette correction ; les règles du proxy constituent la restriction HTTP publiée. Les accès directs au backend restent soumis aux limites de l’authentification simple déjà documentées.

### Solution appliquée : délégation de listing bornée au proxy

Seul `infrastructure/hdfs/proxy/nginx.conf` change côté exécution :

- Une liste blanche compare **l’URI originale complète** (`$request_uri`), avec chemin et chaîne de requête, et non un seul paramètre `op` susceptible d’être dupliqué.
- Seuls **GET/HEAD** avec exactement **`?op=LISTSTATUS`** sont relayés. La racine `/` utilise l’identité anonyme fixe **`dr.who`** ; les **13 répertoires SocialTrend existants** utilisent l’identité fixe **`hadoop`** : `/socialtrend`, ses trois parents bronze/silver/gold et les neuf feuilles déjà décrites dans ce document. Une barre finale est acceptée ; aucun autre descendant n’est autorisé automatiquement.
- Cette identité est une **délégation serveur limitée aux métadonnées**, pas une connexion du navigateur sous `hadoop`. Aucun choix d’utilisateur n’est accepté du client : `user.name`, `doas`, `delegation`, paramètres supplémentaires ou dupliqués sont refusés. Les en-têtes entrants, notamment cookies Hadoop et Authorization, ne sont pas transmis sur cette route. Les réponses n’émettent aucun cookie Hadoop vers le navigateur et portent `Cache-Control: no-store`.
- L’upstream nommé contient exclusivement **`namenode:9870`**. La variable ne peut contenir que l’URI produite par la liste blanche ; elle ne choisit jamais un hôte. Aucun nouveau service, port, image ou montage.
- **OPEN**, téléchargement, aperçu, détails de blocs, GETFILESTATUS, changement de propriétaire/permissions, création, renommage et suppression restent interdits. Les requêtes non canoniques, chemins encodés ou traversées `..` sont refusés. Les liens de fichiers de l’explorateur natif et ses boutons d’édition peuvent encore être visibles, mais leurs opérations renvoient **403** ; cette correction autorise la navigation des répertoires et leur listing uniquement.

Les permissions **hadoop:users, 750 et 700 sont inchangées**, sans chmod ni ACL. Les métadonnées des répertoires 700 deviennent volontairement consultables par les utilisateurs pouvant ouvrir cette administration locale ; le contenu des fichiers ne l’est pas. Cette délégation n’authentifie pas individuellement les utilisateurs Windows. Conserver **127.0.0.1 uniquement** ; ne pas publier cette passerelle sur le LAN ou l’utiliser comme remplacement de Kerberos. Tout nouveau chemin autorisé devra faire l’objet d’une extension explicite et testée de la liste blanche.

### Application et résultats vérifiés

```powershell
docker exec socialtrend-a-hdfs-proxy-1 nginx -t
docker exec socialtrend-a-hdfs-proxy-1 nginx -s reload
$env:SOCIALTREND_HDFS_ADMIN_TESTS='1'
python -m unittest discover -s tests/infrastructure -p test_hdfs_admin_proxy.py -v
```

Le rechargement à **16:48:40 UTC (17:48:40 Casablanca)** remplace gracieusement le worker dans le conteneur existant. **Aucun arrêt, démarrage ou redémarrage de conteneur** : les IDs et `StartedAt` des quatre services restent identiques avant/après, Kafka inclus. Aucun build Hadoop, image téléchargée, montage/volume reconfiguré ou commande d’écriture HDFS. Le réseau et le seul binding **127.0.0.1:19870** sont inchangés.

Les seuils précédents de démarrage sont conservés. La RAM Windows libre initiale était **1,561 Gio**, insuffisante pour un redémarrage du scénario combiné : aucun redémarrage n’a été tenté. Il s’agit uniquement d’un rechargement Nginx sous son plafond existant **64 Mio / 0,10 CPU**, pas d’un démarrage sous un seuil abaissé. Mesure pendant les contrôles : proxy **10,66 Mio / 64 Mio**, compteur cgroup `memory.peak` **22 511 616 octets ≈ 21,47 Mio** depuis le démarrage du conteneur, sans attribuer toute cette pointe au seul reload. Un relevé ultérieur Windows donne **2,122 Gio** libres. Les quatre services sont healthy.

| Contrôle ciblé | Résultat |
| --- | --- |
| Syntaxe Nginx et reload | **PASS** |
| `/explorer.html` et JavaScript natif | **200**, assets disponibles, appels LISTSTATUS conformes à la route autorisée |
| Racine et 13 répertoires SocialTrend, dont checkpoints/rejected 700 | **200**, navigation HTTP vérifiée, propriétaires/groupes et modes attendus conservés |
| HEAD du listing | **200**, corps vide |
| Cookie et identité client imposés | Ignorés ; listing autorisé avec identité fixe, aucun `Set-Cookie` retourné |
| Méthodes d’écriture, opérations hors liste, usurpation par paramètres | **403** |
| Lecture du fichier technique via OPEN | **403**, aucun transfert DataNode |
| Traversée, encodage, paramètres dupliqués et chemins non approuvés | **403** |
| Page d’administration, JMX actif, refus logLevel/POST/CONNECT, ports et identités | Non-régression HTTP vérifiée par la même suite |

**17/17 tests d’intégration HTTP PASS**, en **125,188 s** : les neuf contrôles de non-régression du proxy et huit nouveaux tests avec sous-cas de navigation/sécurité. Les tests sont non destructifs : ils n’envoient jamais une combinaison méthode/opération pouvant supprimer ou modifier un répertoire existant si le filtre régressait. Les résultats HTTP réels sont vérifiés depuis Windows ; aucune donnée métier n’est créée. Les anciens tests de stockage, redémarrage et les tests Kafka ne sont pas rejoués, car ces composants ne sont pas modifiés. Les logs conservent un avertissement de double en-tête `Date` reçu du NameNode et ignoré par Nginx, sans échec HTTP ni OOM ; aucune modification supplémentaire pour cet avertissement.

**Limite de vérification graphique :** les assistants de navigateur et de contrôle Windows ont échoué à démarrer (`os error 3`, chemin du helper introuvable). Aucun téléchargement ou installation pour les remplacer. Le rendu graphique et les clics dans un navigateur ne sont donc **pas déclarés vérifiés** ; les assets natifs, toutes les requêtes de navigation et les refus de sécurité ont été exécutés et contrôlés. L’explorateur natif peut utiliser cette restriction pour la navigation seule ; ses fonctions de lecture de fichiers et d’édition restent volontairement indisponibles.

Sources consultées : [WebHDFS 3.4.3 et authentification](https://hadoop.apache.org/docs/r3.4.3/hadoop-project-dist/hadoop-hdfs/WebHDFS.html), [appels de l’explorateur natif](https://github.com/apache/hadoop/blob/rel/release-3.4.3/hadoop-hdfs-project/hadoop-hdfs/src/main/webapps/hdfs/explorer.js), [initialisation WebHDFS du NameNode](https://github.com/apache/hadoop/blob/rel/release-3.4.3/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/namenode/NameNodeHttpServer.java), [map Nginx](https://nginx.org/en/docs/http/ngx_http_map_module.html), [filtrage des en-têtes proxy](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass_request_headers), [rechargement gracieux Nginx](https://nginx.org/en/docs/control.html).

## Images et permissions

| Composant | Référence effectivement utilisée |
| --- | --- |
| Hadoop | `socialtrend/hadoop:3.4.3-java11@sha256:5e02cbff1cb7b95544dc41d383566efa62754e59819bdf99184208e61c1001a2` ; Hadoop **3.4.3**, Temurin **11.0.33.1+1**, image inchangée |
| Nginx | `nginx:1.30.8-alpine-slim@sha256:2ffee964b2052318d42de4243ea2a4eca5d2260049f872a95f115987e80cc81e` ; manifeste **linux/amd64**, Nginx **1.30.8**, Alpine **3.24.4** |
| Index multiarchitecture Nginx consulté | `sha256:e9eaa7298465eab06d618c51556fdcf3fb5061f9ff40bd28ee898fbd7ee7f900` ; Compose épingle le manifeste amd64 ci-dessus |

La version stable est vérifiée dans les [publications Nginx](https://nginx.org/en/CHANGES-1.30), la [liste des images officielles](https://raw.githubusercontent.com/docker-library/official-images/master/library/nginx) et les manifestes/configs de `registry-1.docker.io`. Le [Dockerfile officiel de la variante](https://github.com/nginx/docker-nginx/blob/d6e8ee84e5fa87b7279a3a25b0b6de7d55c24f3e/stable/alpine-slim/Dockerfile) confirme l’utilisateur nginx 101 et la base Alpine. La variante slim évite les modules additionnels inutiles ; aucune image dérivée du proxy n’est construite.

Le proxy tourne sous **101:101**, sans capacité Linux, avec `no-new-privileges`, rootfs et configuration en lecture seule. Un tmpfs de 8 Mio accueille PID et fichiers temporaires, dans le plafond de 64 Mio. Un worker, 64 connexions et timeouts bornés ; rotation des logs **1 Mio × 2**. L’entrypoint officiel de génération de configuration est contourné au profit de `nginx` directement, sans script modifiant `/etc/nginx`.

### Correction nécessaire de l’arrêt HDFS

L’ancien parent `runuser`, sous root sans `CAP_KILL`, ne permettait pas de certifier la transmission du signal vers les JVM d’UID 1000 ; les logs finissaient par « killing shell ». Le bootstrap prépare toujours la seule racine du volume dédié, puis utilise **`setpriv` déjà présent dans l’image**, via `exec`, pour lancer **PID 1 `dumb-init` sous 1000:100**, comme les JVM. L’entrypoint Compose lance le bootstrap avant cet init. Aucune capacité supplémentaire, aucun changement des gardes et aucune reconstruction Hadoop.

Contrôles réels : PID 1 sous UID/GID 1000:100, `CapEff=0`, `NoNewPrivs=1`. L’arrêt demandé émet SIGTERM vers chaque JVM, avec `RECEIVED SIGNAL 15` et `SHUTDOWN_MSG`. Les codes **143** des deux démons correspondent à ce signal ; Nginx s’arrête par **SIGQUIT**, code **0**. Aucun OOM ni ancien message « killing shell » dans les nouvelles exécutions. Le redémarrage contrôlé des trois services réussit ensuite.

## Ressources et budget

| Service | CPU plafond | RAM conteneur | Heap maximale |
| --- | --- | --- | --- |
| NameNode | 0,50 | 512 Mio | 256 Mio |
| DataNode | 0,50 | 384 Mio | 192 Mio |
| Proxy optionnel | 0,10 | 64 Mio | Sans JVM |
| Total avec administration | **1,10** | **960 Mio** | 448 Mio pour HDFS |

**Seuil HDFS seul : 1,875 Gio**, inchangé. **HDFS + proxy : 1,9375 Gio**, soit 960 Mio de plafonds + 1 Gio de marge Windows. Les tmpfs sont inclus dans les plafonds ; heap et mémoire totale restent distinctes. Aucun swap n’est ajouté aux plafonds (`memswap_limit = mem_limit`). Réserve disque hôte : **12 Gio**, inchangée.

Le premier relevé du 4 décembre donne 1,582 Gio Windows libres : aucun démarrage sous le seuil. La reprise HDFS se fait à **2,622 Gio**, le premier démarrage du proxy à **2,171 Gio**, le cycle complet à **2,875 Gio** avant reprise. Après l’incident Docker décrit ci-dessous, le nouveau contrôle à **2,781 Gio** autorise la reprise des trois services. Les mesures libres sont instantanées, pas une réservation.

| Mesure réelle | Valeur et portée |
| --- | --- |
| Windows | 15,715 Gio physiques visibles ; à 14:52 UTC, **2 633 648 Kio = 2,512 Gio libres** ; affichage local Africa/Casablanca = UTC+1 |
| Docker / Linux | Capacité **7,611 Gio** ; dernier `MemAvailable` **6 812 720 Kio ≈ 6,497 Gio**. Ne pas additionner cette mémoire à la mémoire Windows |
| CPU / RAM NameNode | Échantillon final **1,08 %**, **207,2 Mio / 512 Mio** |
| CPU / RAM DataNode | Échantillon final **0,33 %**, **164,0 Mio / 384 Mio** |
| CPU / RAM proxy | Échantillon final **0,00 %**, **5,043 Mio / 64 Mio**, 2 processus ; premier relevé 4,738 Mio. Ce ne sont pas des moyennes de charge prolongée |
| Volumes HDFS alloués, `du -sk` | NameNode **4 136 Kio**, DataNode **64 Kio**, hors logs et métadonnées Docker ; mêmes volumes conservés |
| Image Nginx avant pull | Couches compressées publiées : **8 218 613 octets**, environ 7,84 Mio ; estimation prudente avant téléchargement : moins de 100 Mio, sous l’enveloppe de 300 Mio |
| Image Nginx après pull | **29 118 359 octets**, environ **27,77 Mio** selon inspect ; seul nouvel artefact image. Pas de cache de build supplémentaire ni volume persistant proxy |
| Disque Windows | Initial **146,449 Gio** libres ; à 14:52 UTC **164 706 455 552 octets ≈ 153,394 Gio**. Les variations globales Windows/VHDX ne sont pas attribuées au proxy ; la taille d’image et les logs sont budgétés séparément |

Les consommations HDFS acceptées du 3 décembre sont conservées comme référence : après initialisation, NameNode 264,1 Mio / 0,55 % CPU, DataNode 171,5 Mio / 0,20 % ; pic échantillonné NameNode avec clients CLI : 330,8 Mio / 51 %. Aucun benchmark supplémentaire ni nouvelle collecte n’est réalisé. Les capacités HDFS virtuelles d’environ 1 To ne remplacent pas le disque Windows libre et ne constituent pas un quota.

## Résultats des 18 critères

| Nº | Critère | Statut | Preuve |
| --- | --- | --- | --- |
| 1 | Démarrage NameNode | PASS | Preuve acceptée du 3 décembre, puis reprises réelles du 4 décembre |
| 2 | Démarrage DataNode | PASS | Preuve acceptée, puis réenregistrement réel dans le même block pool |
| 3 | Healthchecks | PASS | Trois services `healthy`, y compris après reprise ; requête DataNode ciblée conservée |
| 4 | Java des démons | PASS | Preuve `jcmd` acceptée : **11.0.33.1+1** ; image inchangée, PID 1 désormais non-root |
| 5 | Un DataNode vivant | PASS | `dfsadmin -report` et JMX : **1**, un bloc retrouvé, aucun bloc manquant/corrompu au relevé |
| 6 | Safe Mode OFF | PASS | Contrôle CLI après reprise, sans désactivation forcée |
| 7 | Neuf répertoires | PASS | Preuve acceptée ; aucun nouvel appel `init-lake.sh` |
| 8 | Permissions | PASS | Preuve acceptée : `hadoop:users`, sept feuilles 750, checkpoints/rejected 700 ; volumes conservés |
| 9 | Écriture technique | PASS | Écriture acceptée du 3 décembre ; **aucune nouvelle écriture pendant cette finalisation** |
| 10 | Lecture technique | PASS | `verify-storage.sh read`, avant et après reprise contrôlée, puis après récupération Docker |
| 11 | Intégrité | PASS | SHA-256 initial inchangé, valeur ci-dessous |
| 12 | Arrêt et redémarrage | PASS | Cycle réel des trois services, arrêts JVM qualifiés et reprise healthy |
| 13 | Persistance | PASS | Fichier existant relu ; **36 octets**, modification toujours au **3 décembre 2026, 16:10:48 UTC** |
| 14 | Absence de reformatage | PASS | Toutes les propriétés VERSION identiques ; trois messages de conservation, aucun formatage dans les nouveaux logs |
| 15 | Interface Windows | PASS | **HTTP 200** sur `localhost:19870`, page `dfshealth.html` et JMX ; seul port hôte du projet |
| 16 | CPU, RAM et disque | PASS | Preuves antérieures conservées, proxy et nouveaux plafonds mesurés ci-dessus |
| 17 | Logs | PASS | Arrêts et amorçages analysés ; SIGTERM intentionnel classé, aucune nouvelle NullPointer JMX observée ; réserves ci-dessous |
| 18 | Préservation anciens TP | PASS | Comparaison des **14 anciens conteneurs sans différence** sur état/configuration/montages ; images, volumes et réseaux TP conservés |

### Preuves de persistance

Fichier conservé : `/socialtrend/checkpoints/technical-hdfs-check-v1.txt`. Aucune commande `write`, `put`, réinitialisation du Data Lake ou réécriture de ce fichier pendant la finalisation. SHA-256 vérifié après chaque reprise :

```text
55066bc948dedefdba0d3debb5be824a3f1241420c73c680dd8446b0b35bdbc7
```

Comparaison sémantique de **toutes** les propriétés `VERSION` avant/après :

```text
namespaceID=1418481694
blockpoolID=BP-1823375786-172.21.0.2-1796314022948
storageType=NAME_NODE
cTime=1796314022948
clusterID=CID-socialtrend-a-hdfs
layoutVersion=-67
```

Le hash brut passe de **`5a3679a492735e9b68190f6690c3a6827b73c2614e2947d0209117c9456f154e`** à **`5b4cde768b8dd1d83e577dc310a9835dd10c263c0cfc08d0551e2e8f28862a8e`** lors de la première reprise : le commentaire de date devient le 4 décembre à 14:36:20 UTC. **Ce changement est signalé, pas assimilé à une identité binaire inchangée.** Les six propriétés ci-dessus sont identiques ; le second hash reste ensuite identique après le cycle d’arrêt gracieux/redémarrage et la récupération du moteur. Les logs nouveaux contiennent **3** messages `Existing NameNode namespace preserved.`, **0** succès de formatage et **0** « killing shell ».

## Tests ciblés et incident conservé

- **14 tests locaux existants : PASS**, rejoués après modification du bootstrap (6,407 s). Ils gardent leurs limites de tests avec doubles ; les preuves réelles ci-dessus les complètent.
- **9 tests d’intégration : PASS**, dernière exécution 14,732 s : page HTML, HEAD, JMX actif, refus POST, refus CONNECT, destination fixe même avec URI absolue, refus `logLevel`, ports/réseaux/UID du proxy et PID 1 HDFS non-root.
- Une exécution intermédiaire des neuf tests a produit **9 erreurs** : le moteur Docker est devenu inaccessible, sans processus Desktop ni distribution WSL active. La cause n’est pas établie ; aucune commande de fermeture ou de redémarrage global n’avait été exécutée par cette mission. Docker Desktop arrêté a été rouvert, sans changement de réglage ; seuil mémoire reconfirmé, trois services repris, persistance relue et suite réexécutée avec succès. Cet incident n’est pas masqué par les résultats finaux et ne prouve pas une disponibilité prolongée.
- Les `ERROR ... RECEIVED SIGNAL 15` des JVM à l’arrêt et les refus Nginx des requêtes de sécurité testées sont attendus. Les avertissements Hadoop existants (secret HTTP aléatoire, stockage unique, scanner) restent des limites documentées. Aucun OOM ou nouvel échec JMX dans les exécutions de finalisation.

Les tests d’intégration sont opt-in et ne créent ni conteneur ni donnée :

```powershell
$env:SOCIALTREND_HDFS_ADMIN_TESTS = '1'
& 'C:\Program Files\Python311\python.exe' -m unittest discover -s tests/infrastructure -p 'test_hdfs_admin_proxy.py' -v
```

Sans cette variable, cette classe est explicitement ignorée ; les tests de stockage restent exécutables hors Docker.

## Réserves de sécurité restantes

La [liste des avis Nginx](https://nginx.org/en/security_advisories.html) confirme les correctifs de la branche **1.30.8**, dont CVE-2026-132779. HTTP/2, HTTP/3, TLS, mail, SSI et proxy dynamique ne sont pas activés. Le relais utilise HTTP local vers une destination fixe ; aucune exposition plus large n’est qualifiée.

Le rapprochement des versions réellement installées avec les [bases Alpine 3.24 main](https://secdb.alpinelinux.org/v3.24/main.json) et [community](https://secdb.alpinelinux.org/v3.24/community.json), via le comparateur `apk version -t`, effectue **84 comparaisons**. Il relève **9 identifiants CVE associés à 4 seuils de correction**. La présence d’un paquet vulnérable n’est pas effacée ; son applicabilité est distinguée :

| Réserve | Qualification pour cette configuration |
| --- | --- |
| BusyBox 1.37.0-r31, correction r32, **CVE-2026-140044** | La [fiche CNA](https://cveawg.mitre.org/api/cve/CVE-2026-140044) vise le service httpd lancé par OpenRC sans restriction. Aucun service httpd/OpenRC dans ce proxy : nginx direct sous 101:101 ; BusyBox ne sert qu’aux outils, dont wget local. Aucun chemin applicable identifié ici |
| OpenSSL 3.5.9-r1 : **CVE-2026-84785, 84786, 107494, 120666, 121482, 107493, 124709** | Correctifs référencés par Alpine en 3.5.9-r2 / 3.5.10-r0. Les avis concernent QUIC, client DANE, CMS/CRL, pile PEM ou ordre d’appels AES-SIV. Aucune de ces fonctions configurée par le relais HTTP sans certificat ni TLS. Bibliothèques non déclarées exemptes de vulnérabilités ; qualifier une image corrigée avant tout changement de ces fonctions |
| zlib 1.3.2-r1, seuil 1.4-r0, **CVE-2026-4738** | La [fiche CNA](https://cveawg.mitre.org/api/cve/CVE-2026-4738) décrit GDAL et `contrib/infback9`. Aucun GDAL ni décompression Deflate64 utilisée par ce relais. Rattachement de paquet signalé, sans chemin exploitable identifié dans le service testé |

Sources primaires OpenSSL : [17 novembre](https://openssl-library.org/news/secadv/20261117.txt), [24 novembre](https://openssl-library.org/news/secadv/20261124.txt), [1er décembre](https://openssl-library.org/news/secadv/20261201.txt). Aucun paquet n’est mis à jour dans l’image en cours d’exécution ; aucune image supplémentaire n’est téléchargée pour contourner le pin.

**Pas de nouveau blocage identifié pour ce périmètre HTTP local**, mais pas de scan exhaustif OS/JAR ni de garantie d’absence d’autres vulnérabilités. Réplication 1, absence de HA/Kerberos/TLS, confiance envers les processus locaux et sorties possibles du proxy restent des réserves. Les politiques de croissance/rétention et les autres composants ne sont pas implémentés ici.

## Exploitation du seul périmètre validé

Depuis la racine du dépôt ; les images sont déjà locales. Avant chaque démarrage, mesurer à nouveau mémoire, disque, états et port. Exemple avec administration :

```powershell
if ((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB -lt 1.9375) {
    throw 'Mémoire insuffisante pour HDFS et le proxy'
}
$c = @('--project-name', 'socialtrend-a', '--file', 'infrastructure/compose.yaml', '--profile', 'hdfs', '--profile', 'admin')
docker compose @c config --quiet
docker compose @c up --detach --pull never --no-build --wait --wait-timeout 180 namenode datanode-1 hdfs-proxy
docker compose @c exec -T --user 1000:100 -e JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=1 namenode /bin/bash /opt/socialtrend/verify-storage.sh read
```

Pour HDFS seul : seuil **1,875 Gio**, retirer le profil `admin` et ne cibler que `namenode datanode-1`. Pour arrêter seulement l’administration : `docker compose @c stop hdfs-proxy`. Pour un arrêt complet préservant les données : `docker compose @c stop hdfs-proxy datanode-1 namenode`. Aucun `down -v`, suppression ou reformatage. Les images sont épinglées avec `pull_policy: never` ; toute évolution d’image exige une nouvelle qualification.

Les configurations, la liste des neuf répertoires et les choix de stockage initiaux sont conservés dans l’historique ci-dessous. Les passages « non exécuté » de cet historique décrivent les étapes antérieures, pas le résultat présent.

## Historique de construction et diagnostics précédents

Le **3 décembre 2026**, l’utilisateur autorise explicitement le téléchargement de Temurin **11.0.33.1+1** et la construction de `socialtrend/hadoop:3.4.3-java11`, avec un budget additionnel maximal de **2 Gio**. Le JDK est téléchargé et son SHA-256 officiel vérifié. Docker Desktop, initialement arrêté, est ouvert après une remontée ponctuelle de RAM à 2,250 Gio. Après une nouvelle remontée à **2 133 124 Kio = 2,034 Gio**, le **build réussit**, sans pull de base ni réseau pour le `RUN`. Compose épingle le digest résultant avec `pull_policy: never`. **Les tests HDFS restent bloqués par la RAM Windows : 1 056 104 Kio = 1,007 Gio à 15:43 UTC**, sous **1,875 Gio**, seuil conservé. Aucun lancement HDFS, aucune commande de démarrage/arrêt/modification d’ancien conteneur. Le coût attribuable aux artefacts est sous 2 Gio, mais le delta disque global hôte dépasse cette enveloppe : voir les mesures et limites ci-dessous.

## Reprise autorisée du 3 décembre 2026

| Contrôle préalable | Résultat réellement obtenu |
| --- | --- |
| Moteur Docker | Initialement inaccessible ; `docker desktop start --timeout 60` exécuté après remontée à 2,250 Gio libres. Moteur **29.9.2** ensuite accessible ; aucun réglage Docker ou WSL modifié |
| RAM physique Windows | Premier relevé **1,202 Gio** ; puis **0,871 Gio**, remontée à **2,250 Gio** à 15:36 UTC avant ouverture ; à **15:38 UTC / 16:38 Africa/Casablanca**, **929 612 Kio = 0,887 Gio**, sous **1,875 Gio**. Build et HDFS non lancés |
| Disque C: | **156,473 Gio** avant téléchargement ; **156,289 Gio** à 15:36 UTC ; **159 786 188 800 octets = 148,812 Gio** à 15:38 UTC après ouverture Docker. Réserve hôte de 12 Gio conservée |
| RAM Docker | Capacité **8 172 445 696 octets = 7,611 Gio** ; Linux `MemAvailable` **7 168 788 Kio = 6,837 Gio** ; swap 2 Gio inutilisé. Ne pas additionner ces valeurs à la mémoire Windows |
| Inventaire Docker actuel | **6 images, 14 anciens conteneurs, 10 volumes, 6 réseaux** ; `ps` ne montre aucun actif et `inspect` donne 14 `exited`, mais `info` indique 3 actifs/11 arrêtés. Écart non réparé et cause non établie |
| Base Hadoop | Digest demandé présent, ID `sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529`, taille **2 197 440 306 octets** ; image originale conservée |
| Archive JDK | **195 756 795 octets**, SHA-256 conforme au fichier officiel HTTPS et à la valeur approuvée ; archive exclue de Git. Lecture de `release` : Temurin **11.0.33.1+1**, Linux x86_64 GNU HotSpot ; ce sont des métadonnées, pas une exécution Java |
| Port 19870 et WSL | À 15:30 UTC : aucune écoute 19870, aucune exclusion TCP IPv4/IPv6 couvrant ce port ; aucune distribution WSL active. Les bindings des anciens conteneurs restent à contrôler lorsque le moteur sera disponible |
| Image dédiée : ID et taille | **Construite** : `sha256:5e02cbff1cb7b95544dc41d383566efa62754e59819bdf99184208e61c1001a2`, **2 720 932 442 octets** selon inspect, incluant la base partagée ; incrément par rapport à la base **523 492 136 octets** |
| Versions effectives vérifiées | Dans le `RUN` du build : **Temurin 11.0.33.1+1** exécuté, **Hadoop 3.4.3** exécuté et comparé exactement ; réussite du build. Les démons HDFS n’ont pas été exécutés |
| Versions de référence et sécurité | Inchangées. L’annonce officielle Adoptium du 27 novembre reconfirme la release exacte ; les réserves OS et dépendances Hadoop restent ouvertes, sans scan exhaustif |
| Validation hors moteur après modification | **14 tests locaux réussis à nouveau**, Compose adapté valide via `config --quiet`, syntaxe shell du `RUN` vérifiée sans exécution ; archive parcourue sans extraction, **325 847 379 octets** de fichiers réguliers décompressés |

**Blocage précis : libérer suffisamment de RAM Windows en conservant Docker accessible**, puis revérifier le seuil avant démarrage HDFS. Aucune application ou ancien TP n’est arrêté automatiquement. Le port 19870 n’est ni écouté ni exclu dans les relevés, et aucun binding des anciens conteneurs ne le réserve. Le réseau `bridge` est désormais `9f514e773a0f`, stable pendant les lectures après ouverture ; les réseaux TP Hadoop/Spark conservent leurs identifiants historiques. Aucune réparation globale.

Les trois conteneurs supplémentaires `kafka`, `spark`, `zookeeper` appartiennent à l’ancien TP de classification, pas à SocialTrend. Leurs dates de démarrage `StartedAt` sont le **1er décembre**, antérieures à cette mission ; ils apparaissent arrêtés après ouverture, `FinishedAt` à 15:37 UTC, politique `restart: no`. Aucun `start`, `stop` ou `exec` ne leur a été adressé. L’état précédant l’ouverture du moteur n’était pas inspectable : ne pas prétendre avoir prouvé l’absence de toute variation d’état pendant cette ouverture. Depuis le premier inventaire disponible, les **14 conteneurs sont identiques** sur ID, image, état, timestamps, compteur de redémarrage, configuration hôte, montages et configuration réseau ; l’image Hadoop d’origine reste identique. Aucune ressource SocialTrend créée.

La baisse d’environ **7,48 Gio** de disque libre pendant l’ouverture Docker précède le build et n’est **pas une taille de nouvelle image**. La cause exacte n’est pas établie ; le fichier d’échange Windows est relevé à **17 135 Mio alloués**, sans mesure antérieure permettant de lui attribuer la différence. Les variations globales hôte/VM ne doivent pas être confondues avec le stockage attribuable aux artefacts ni masquées par un nettoyage.

## Diagnostic de cette mission

Relevés du **30 novembre 2026**, horodatés en UTC dans les captures temporaires ; affichage utilisateur Africa/Casablanca (UTC+1 ce jour). Les chiffres de phase 1 restent des instantanés historiques.

| Contrôle | Résultat réel |
| --- | --- |
| Git initial | Première préparation : `main`, HEAD `10e3149`, working tree propre ; reprise de validation : mêmes HEAD/branche, fichiers 2.1 déjà présents et non commités, conservés |
| Docker | Engine 29.9.2, 20 CPU ; reprise à 23:09 UTC : 8 172 453 888 octets de mémoire totale, soit 7,611 Gio. Il s’agit de la capacité de la VM, pas de RAM physique Windows libre |
| Ancienne incohérence | Premier `info` : 4 actifs, malgré 11 `exited` dans inspect ; contrôles suivants : **0 actif / 11 arrêtés**, cohérents avec `ps` et `inspect`. Aucune réparation ni aucun arrêt effectué par cette mission ; cause non établie |
| Mémoire Windows | Ancien relevé à 22:23 UTC : **1,869 Gio** ; reprise à 23:09 UTC : **2,849 Gio** ; contrôle final à 23:16 UTC : **2 828 932 Kio = 2,698 Gio** libres sur 16 478 072 Kio physiques visibles. La disponibilité est fluctuante |
| Mémoire Linux Docker | Lecture dans la seule distribution `docker-desktop` déjà active : `MemAvailable` **7 223 244 Kio = 6,889 Gio** ; swap 2 Gio, utilisé 0. Cette mémoire disponible dans la VM ne s’ajoute pas à la RAM Windows libre |
| Seuil de prudence pour HDFS seul | 896 Mio de plafonds + 1 Gio de marge hôte = **1,875 Gio**, inchangé. Contrôle final : seuil franchi d’environ **843 Mio** ; ce résultat ponctuel ne vaut pas autorisation de démarrage ni mesure de consommation HDFS |
| Disque C: | Contrôle final à 23:16 UTC : **36 037 353 472 octets = 33,562 Gio** libres ; réserve hôte de **12 Gio** maintenue |
| Images / volumes / réseaux | 4 images, 5 volumes et 5 réseaux anciens ; aucun nom SocialTrend au diagnostic |
| Stockage Docker | Images 4,94 GB ; volumes 228,5 MB ; cache de build 0 B, selon `docker system df` ; aucun nettoyage |
| Port 19870 | Absent des écoutes et exclusions TCP Windows observées ; absent des bindings des 11 anciens conteneurs, même arrêtés |

Anomalie observée pendant les lectures : le réseau Docker par défaut `bridge` passe de l’ID court `cf0f4511fc8b` à `943fed739589`. Aucune commande de création/suppression de réseau, de redémarrage Docker ou de modification WSL n’a été exécutée par cette mission ; cause non établie. Les réseaux `tp-hadoop_default` et `tp-spark_default` conservent leurs identifiants. Les 11 anciens conteneurs conservent leurs identifiants, états, timestamps de démarrage/arrêt, compteurs de redémarrage, images, bindings de ports, montages et noms de réseaux. Recontrôler le daemon et les ressources avant le futur build/démarrage ; ne pas assimiler le changement du réseau par défaut à une action autorisée sur les TP.

Le budget ne porte que sur les **deux services HDFS**, pas sur tout le pipeline A. Un nouveau relevé sera nécessaire avant démarrage : ne pas additionner naïvement mémoire libre Windows et capacité totale WSL, ni fermer automatiquement des applications ou d’anciens TP.

## Image et qualification de sécurité

Image d’origine retenue comme base, désormais épinglée dans le Dockerfile :

```text
apache/hadoop:3.4.3@sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529
```

`docker image inspect` confirme le digest, l’utilisateur `hadoop`, le répertoire `/opt/hadoop` et l’entrypoint `/usr/local/bin/dumb-init -- /opt/starter.sh`. Les fichiers système ont été lus avec `docker cp` depuis l’ancien conteneur arrêté `namenode`, sans l’exécuter ni le modifier. Le fichier Java `release`, les variables d’image et l’historique concordent : **Temurin 11.0.28+6**, base Ubuntu 22.04. L’utilisateur Hadoop est UID **1000**, GID **100** (`users`). Les utilitaires `runuser`, `flock`, `mountpoint` sont présents ; curl et jq sont installés dans l’image d’origine. Aucun binaire Hadoop/Java n’a été exécuté pendant ces inspections.

| Réserve pertinente | Qualification et décision |
| --- | --- |
| HDFS 3.4.3 | La liste ASF situe CVE-2025-27821 avant 3.4.2. La recherche ciblée OSV sur `org.apache.hadoop:hadoop-hdfs:3.4.3` n’a pas retourné d’avis ; ce n’est pas un scan des dépendances ou du système |
| Hadoop client Spark 3.3.4, Kafka et Parquet | Réserves de phase 1 conservées, mais ces composants ne sont pas déployés ici ; ne pas les confondre avec le serveur HDFS 3.4.3 |
| Compatibilité Hadoop/Java | L’ASF documente Java 11 à l’exécution pour Hadoop 3.3 et suivants. Un correctif dans la même branche Java 11 respecte cette compatibilité de version majeure ; cela ne prouve ni la sécurité du patch ancien, ni la réussite de l’intégration du nouveau |
| JDK de l’image | L’avis **OpenJDK du 21 octobre 2025**, et non la seule matrice Oracle, confirme notamment CVE-2025-53066 et CVE-2025-53057 dans Java 11.0.28 et antérieurs. La référence 11.0.33.1+1 est disponible en binaire officiel, métadonnées vérifiées sans téléchargement de l’archive |
| Limite de la revue | Aucun SBOM exhaustif, scan de couches OS ou test d’exploitation. Les avis OpenJDK, initialement HTTP 403 dans l’outil web, ont finalement été lus avec `Invoke-WebRequest` ; les deux avis ciblés ne constituent pas un inventaire exhaustif de toutes les dépendances/CVE de l’image |
| Isolation prévue | Réseau Docker interne, seuls deux membres, seul port web publié sur loopback, pas de WebHDFS, rootfs en lecture seule, aucun code/donnée distante ou montage de socket Docker |

### Applicabilité et réduction des risques

Les qualifications ci-dessous sont une analyse de configuration, **pas des tests d’exploitation**. Une bibliothèque vulnérable présente ne prouve pas qu’une entrée HDFS permet d’en déclencher la faille.

| Avis confirmé | Conditions et impact | Applicabilité au test HDFS prévu / correctif |
| --- | --- | --- |
| **CVE-2025-53066**, JAXP, CVSS 7,5 | Restrictions de traitement sécurisé et d’entités externes non respectées dans les API `XPathFactory` selon Red Hat ; XML hostile requis, risque de lecture de fichiers et de déni de service | Configuration XML locale maîtrisée, montée en lecture seule ; aucune ingestion de XML externe prévue. Aucun chemin d’exploitation établi dans les deux démons. Corrigée dans la mise à jour OpenJDK 11.0.29, incluse dans les versions suivantes |
| **CVE-2025-53057**, java.security, CVSS 5,9 | Représentation incorrecte de noms de certificats, nécessitant des données spécialement construites ; risque d’intégrité | HDFS en mode simple, sans TLS, certificat client ni code distant. Aucun chemin d’exploitation établi pour cette configuration. Corrigée dans la même mise à jour 11.0.29 |
| **Avis OpenJDK du 20 octobre 2026** | Confirme d’autres correctifs après 11.0.28, notamment dans `java.net`, JAXP, sécurité et bibliothèques clientes. L’avis précise pour chaque ligne les versions Java affectées | Ne pas attribuer toutes les lignes à Java 11 ni tous les composants à HDFS. L’applicabilité de chaque CVE de ce cycle n’est pas close par cette revue ciblée ; la référence 11.0.33.1+1 évite de rester sur le niveau de patch de juillet 2025 |
| **CVE-2026-114938**, « Java4Shell » | Décodage Base64 intrinsèque vulnérable dans certaines versions Java 17 et suivantes sur x64 AVX-512 VBMI | **Java 11 explicitement non affecté selon Adoptium**. Ce n’est pas une justification du blocage ni une raison de changer de version majeure |

Le réseau interne, l’absence de sortie Internet prévue pour les démons et de clients tiers, WebHDFS désactivé et le port HTTP publié seulement sur loopback réduisent l’exposition. La boucle locale n’authentifie pas les programmes de l’hôte : une application locale malveillante reste hors du modèle de confiance. Le rootfs en lecture seule, l’utilisateur Hadoop et les limites mémoire limitent certains impacts mais ne corrigent aucune CVE. Ne pas charger de JAR, XML, certificat, archive ou publication externe pendant les tests techniques.

**Mise à jour autorisée avant démarrage**, en conservant Hadoop 3.4.3 et Java 11. **Aucune compromission ou exploitation HDFS locale n’est démontrée**. L’autorisation du 3 décembre lève l’attente de décision sur l’image ; elle ne valide pas un build ou un test non exécuté. Les versions de référence restent inchangées. Aucun pull d’image ni installation de dépendance n’est réalisé.

### Image dérivée minimale — construite

Le [Dockerfile](../infrastructure/hdfs/Dockerfile) conserve la base Hadoop par digest. Le build a vérifié le SHA-256 de l’archive puis remplacé **le contenu complet de `/opt/java/openjdk` dans la seule image dérivée**. `JAVA_HOME=/opt/java/openjdk`, `JAVA_VERSION=jdk-11.0.33.1+1` et `PATH` sont explicites ; `image inspect` confirme `USER hadoop`. L’image originale et les couches historiques restent intactes. Tag demandé : **`socialtrend/hadoop:3.4.3-java11`**, digest épinglé dans Compose. Aucun build ou pull automatique. Le chemin Java du build exécute le nouveau JDK ; **le contrôle exhaustif des chemins d’exécution et du binaire chargé par les deux démons reste à faire en intégration**, aucun démon n’ayant été lancé.

Artefact vérifié via l’API Adoptium et le JSON de release (métadonnées uniquement) :

```text
Version : Temurin 11.0.33.1+1, Linux x64, HotSpot JDK
URL : https://github.com/adoptium/temurin11-binaries/releases/download/jdk-11.0.33.1%2B1/OpenJDK11U-jdk_x64_linux_hotspot_11.0.33.1_1.tar.gz
SHA-256 : 3119b6dd17543e8e61fd0186f9325414bf2601270bf1edf8a314b9a51c5fb89d
Taille publiée : 195 756 795 octets = 186,7 Mio
```

L’archive est conservée dans `infrastructure/runtime/jdk/`, exclu de Git. Le [filtre de contexte](../infrastructure/.dockerignore) n’admet que le Dockerfile et cette archive exacte. Le `RUN --mount=type=bind` du BuildKit intégré au moteur monte l’archive en lecture seule, sans en retenir une copie supplémentaire dans une couche. Aucun frontend Dockerfile externe, `apt`, autre image de base ou URL « latest ». Base par digest et archive par SHA rendent les entrées reproductibles ; le digest final sera mesuré, pas inventé. La signature éditeur n’est pas vérifiée : le SHA publié sur le canal HTTPS officiel vérifie le contenu attendu, pas une signature indépendante.

Commande réellement exécutée après un contrôle RAM favorable à 2,034 Gio :

```powershell
docker build --pull=false --network=none --tag socialtrend/hadoop:3.4.3-java11 --file infrastructure/hdfs/Dockerfile infrastructure
```

Le build a réussi avec l’archive locale, sans téléchargement d’une autre image ; les contrôles Java/Hadoop ont chacun une heap bornée à 64 Mio. Les métadonnées de base ont été résolues localement. Pour une reconstruction future, si le digest de base manque, **arrêter sans pull** : son téléchargement n’est pas autorisé implicitement. Aucun nettoyage de cache n’est réalisé.

| Coût disque : mesures réelles et limites | Résultat |
| --- | --- |
| Archive conservée hors Git | **195 756 795 octets**, environ 186,7 Mio |
| Nouvelle image / incrément | **2 720 932 442 octets** incluant la base existante ; incrément inspect **523 492 136 octets**, environ 499,2 Mio |
| Cache BuildKit | Total **2,917 GB**, dont **2,721 GB partagés** avec les images et environ **195,8 MB privés**. Ne pas additionner le cache partagé une seconde fois ; aucun cache supprimé |
| Empreinte attribuable archive + incrément image + cache privé | Environ **915 MB décimaux = 0,85 Gio**, sous 2 Gio ; cette comptabilité Docker n’est pas une mesure exhaustive des blocs physiques supplémentaires du VHDX |
| Delta global disque C: du build | Avant build **159 782 637 568 octets** libres ; relevé final **157 293 563 904 octets** : baisse de **2 489 073 664 octets = 2,318 Gio**, hors archive téléchargée avant ce point. **L’enveloppe physique globale de 2 Gio ne peut donc pas être certifiée respectée** ; attribution entre VHDX, build et activités Windows non établie |
| Réserve hôte | Environ **146,491 Gio** libres au relevé final, réserve de 12 Gio préservée. Aucun build supplémentaire ni démarrage HDFS après constat des blocages |

Cette image met à jour la **JVM vérifiée pendant le build**, pas toutes les couches OS/bibliothèques Hadoop. Les anciennes couches de base demeurent partagées ; certains scanners peuvent donc encore signaler des fichiers historiques même si le système de fichiers final remplace le JDK. Aucun nouveau blocage de sécurité n’est identifié par cette revue ciblée des sources officielles, mais **aucun scan exhaustif ni contrôle d’exécution des démons** n’est effectué. Les chemins Java effectifs des services et l’intégration restent à vérifier ; ne pas déclarer HDFS sécurisé ou opérationnel sur la seule réussite du build.

## Configuration préparée

Le fichier [Compose](../infrastructure/compose.yaml) utilise `name: socialtrend-a` et le profil `hdfs`, sans nom global de conteneur. Les futures ressources seront `socialtrend-a_backend`, `socialtrend-a_hdfs-nn` et `socialtrend-a_hdfs-dn1`, sans réutiliser les ressources TP. Seule l’interface NameNode sera publiée sur **127.0.0.1:19870 → 9870**. RPC 9000 et ports DataNode 9864/9866/9867 restent internes.

| Service | CPU max | Mémoire conteneur max | Heap JVM max | Persistance |
| --- | --- | --- | --- | --- |
| `namenode` | 0,5 | 512 Mio | 256 Mio | Volume `hdfs-nn`, namespace dans `/var/lib/hadoop-hdfs/name/namespace` |
| `datanode-1` | 0,5 | 384 Mio | 192 Mio | Volume `hdfs-dn1`, blocs dans `/var/lib/hadoop-hdfs/data` |
| **Total HDFS** | **1** | **896 Mio** | **448 Mio** | Réplication **1**, sans haute disponibilité |

Heap et plafond total sont distincts : mémoire native, threads et éventuels clients CLI doivent tenir dans le reste. Les scripts CLI bornent leur JVM à 64 Mio ; les healthchecks curl/jq n’en lancent aucune. `memswap_limit` égale `mem_limit` pour ne pas compter du swap comme RAM. `/tmp` est un tmpfs de 64 Mio, les fichiers de diagnostic Hadoop un tmpfs de 16 Mio par service : leur utilisation compte aussi dans les limites mémoire. Aucun volume Docker ne constitue automatiquement un quota disque ; conserver l’enveloppe HDFS de phase 1, surveiller la croissance et les petits fichiers.

Les XML sont montés en lecture seule, sans passage par `envtoconf.py`. L’entrypoint officiel comporte une branche `ENSURE_NAMENODE_DIR` avec `-format -force` et tente de copier/générer les configurations : elle est remplacée par le script de projet, tout en conservant `dumb-init`. Le court bootstrap root ne change que propriétaire/mode de la racine du volume dédié, jamais récursivement, puis passe par `runuser` à `hadoop`. Les démons doivent donc tourner sans root ; ce comportement reste à vérifier en intégration. `no-new-privileges` bloque la réélévation via sudo ; seules les capacités du bootstrap sont accordées. Aucun démon YARN/MapReduce ni accès SSH n’est prévu.

Journalisation console avec driver Docker `local`, rotation **5 Mio × 3 fichiers par conteneur**, pas de heap dump illimité. `restart: no` évite une boucle sur un stockage incohérent ; arrêt gracieux de 45 s, limite de 128 processus.

### Formatage et reprise

- `storage-guard.sh` prend un verrou `flock` dans le volume parent. Sur un volume vierge, il inscrit un marqueur de tentative puis invoque `namenode -format -nonInteractive -clusterid CID-socialtrend-a-hdfs`, **sans `-force`**.
- Le namespace à formater est un sous-répertoire distinct des marqueurs : le code Hadoop refuse le formatage non interactif d’un répertoire non vide. Les marqueurs ne peuvent donc pas être placés dans ce namespace.
- Un `namespace/current/VERSION` valide du cluster/type attendu est conservé : pas de formatage au redémarrage. Un volume étranger, partiel, une tentative avortée ou un lien symbolique dangereux provoque un refus ; aucune réparation ou suppression automatique.
- Le DataNode n’est jamais formaté par les scripts ; son éventuel `VERSION` doit appartenir au même cluster. Aucune commande de nettoyage n’est fournie.

### Data Lake et permissions

Le schéma **bronze/silver/gold** demandé en mission 2.1 précise les anciennes zones conceptuelles raw/clean/aggregated de phase 1. Aucune copie ou migration de données n’est réalisée. `init-lake.sh` vérifie d’abord Safe Mode OFF, puis utilise `mkdir -p`, propriétaire `hadoop:users`, modes limités aux chemins explicites :

```text
/socialtrend/bronze/posts                 750
/socialtrend/silver/cleaned_posts         750
/socialtrend/silver/enriched_posts        750
/socialtrend/gold/trends                  750
/socialtrend/gold/hashtags                750
/socialtrend/gold/sentiments              750
/socialtrend/gold/topics                  750
/socialtrend/checkpoints                 700
/socialtrend/rejected                    700
```

Parents `/socialtrend`, `bronze`, `silver`, `gold` en 750 ; umask 027. Pas de chmod 777 ni de changement récursif. Les permissions HDFS en authentification simple ne remplacent pas Kerberos et n’empêchent pas l’usurpation d’identité par un client réseau non fiable : configuration réservée au développement local isolé.

## Procédure préparée — commandes non exécutées sur les services

Depuis la racine du dépôt sous PowerShell :

```powershell
$hdfsCompose = @('--project-name', 'socialtrend-a', '--file', 'infrastructure/compose.yaml', '--profile', 'hdfs')
docker compose @hdfsCompose config --quiet
```

**Après clôture du blocage sécurité et nouveau diagnostic favorable seulement** :

```powershell
docker compose @hdfsCompose up --detach --pull never --no-build --wait --wait-timeout 180 namenode datanode-1
docker compose @hdfsCompose ps
docker compose @hdfsCompose exec -T --user 1000:100 namenode /bin/bash /opt/socialtrend/init-lake.sh
docker compose @hdfsCompose exec -T --user 1000:100 -e HADOOP_HEAPSIZE_MAX=64 -e HADOOP_HEAPSIZE_MIN=16 namenode hdfs dfsadmin -report
docker compose @hdfsCompose exec -T --user 1000:100 -e HADOOP_HEAPSIZE_MAX=64 -e HADOOP_HEAPSIZE_MIN=16 namenode hdfs dfsadmin -safemode get
docker compose @hdfsCompose exec -T --user 1000:100 -e HADOOP_HEAPSIZE_MAX=64 -e HADOOP_HEAPSIZE_MIN=16 namenode hdfs dfs -ls -R /socialtrend
docker compose @hdfsCompose exec -T --user 1000:100 namenode /bin/bash /opt/socialtrend/verify-storage.sh write
```

Si Safe Mode est encore ON, attendre et diagnostiquer les journaux/enregistrements DataNode ; ne pas le désactiver de force pour faire passer les tests. Le healthcheck NameNode vérifie son état actif sans attendre Safe Mode OFF, afin que son DataNode dépendant puisse démarrer. Le healthcheck DataNode vérifie son identité de cluster via JMX. Cela ne remplace pas le contrôle d’un DataNode vivant dans `dfsadmin -report`.

Interface future : [NameNode local](http://127.0.0.1:19870). Elle n’est pas disponible à ce stade. Les liens DataNode peuvent contenir des noms internes non résolus depuis Windows ; WebHDFS est désactivé, aucun upload via navigateur.

Arrêt/redémarrage et vérification de persistance, toujours après autorisation des conditions de démarrage :

```powershell
docker compose @hdfsCompose stop datanode-1 namenode
docker compose @hdfsCompose start --wait --wait-timeout 180 namenode datanode-1
docker compose @hdfsCompose exec -T --user 1000:100 namenode /bin/bash /opt/socialtrend/verify-storage.sh read
docker compose @hdfsCompose logs --no-color --tail 150 namenode datanode-1
docker compose @hdfsCompose ps -q | ForEach-Object { docker stats --no-stream $_ }
docker system df
```

Le fichier technique fixe est `/socialtrend/checkpoints/technical-hdfs-check-v1.txt`. Son contenu ASCII non sensible est comparé par SHA-256 ; aucun écrasement forcé ni suppression. Il doit être relu identiquement après redémarrage. Aucun `down -v`, prune ou arrêt d’un ancien TP.

## Tests de la préparation avant validation réelle — historique

| Contrôle | Résultat |
| --- | --- |
| `docker compose ... config --quiet` et rendu JSON | **Réussis**, sans création de ressource |
| Contrôle du modèle rendu | Préparation initiale **réussie** : exactement 2 services, 2 volumes, 1 réseau interne ; limites 512/384 Mio et 0,5 CPU ; seul port loopback 19870 ; bind mounts existants et lecture seule. Le seul changement Compose du 3 décembre est le tag d’image dédiée ; `pull_policy: never` est conservé et `config --quiet` réussit |
| Parsing XML | **Réussi** : XML valides, pas de propriété dupliquée, URI de namespace séparée, réplication 1 et permissions activées |
| Syntaxe Bash | **Réussie** pour les scripts ; aucune exécution de leur chemin de démarrage HDFS |
| Tests de régression des gardes et initialisation | **14 réussis**, outils déjà installés Python 3.11.9 et Git Bash ; sans Pytest installé ni dépendance ajoutée |
| Image, SHA-256 et versions au build | **Réussis** : JDK officiel conforme ; Temurin 11.0.33.1+1 et Hadoop 3.4.3 exécutés par le build ; image dédiée et base d’origine inspectées |
| Démarrage, healthchecks réels, un DataNode vivant, Safe Mode OFF | **Non exécutés : RAM Windows sous le seuil après build** ; image dédiée construite, budget disque hôte global à clarifier |
| Création des répertoires dans HDFS réel | **Non exécutée** ; seuls les appels/chemins sont testés avec doubles |
| Permissions et propriétaire dans HDFS réel | **Non vérifiés** ; seule la portée des commandes et les modes demandés sont testés avec doubles |
| Écriture/lecture et SHA-256 dans HDFS réel | **Non exécutés** |
| Arrêt/redémarrage et persistance HDFS réelle | **Non exécutés** ; la conservation des fichiers et le refus de second format sont testés hors Hadoop |
| CPU/RAM/disque des deux démons et logs de démarrage | **Non mesurés**, aucun démon SocialTrend lancé ; ne pas substituer leurs plafonds à des mesures |
| Interface NameNode sur `localhost:19870` | **Non validée**, aucun serveur SocialTrend démarré ; la disponibilité du port n’est pas une preuve d’accessibilité HTTP |

Les tests avec doubles ne prouvent ni le verrouillage Linux `flock`, ni `runuser`, les permissions cgroups/tmpfs, la conformité du JMX ou la reprise du véritable NameNode. Ils vérifient les cas à risque : formatage une fois, conservation d’un namespace valide, refus de volume inconnu/étranger/partiel, échec de formatage non retenté, DataNode sans formatage, neuf répertoires demandés, permissions ciblées et refus d’écritures en Safe Mode.

Commande exécutée pour ces tests (compatible avec une découverte Pytest ultérieure) :

```powershell
& 'C:\Program Files\Python311\python.exe' -m unittest discover -s tests/infrastructure -p 'test_*.py' -v
```

La première tentative Git Bash dans le bac à sable a échoué sur les IPC Windows (« signal pipe / Win32 error 5 »). Les tests ont ensuite été exécutés avec accès autorisé hors bac à sable. Le banc de test refuse un code de panne du shell pour éviter de compter un crash comme un bon refus de formatage. Le contrôle JSON a aussi été adapté au rendu Compose qui représente la mémoire par des chaînes d’octets. Ces corrections du banc ne remplacent aucun test d’intégration.

## Commandes de diagnostic exécutées et limites

Lors de la préparation du 30 novembre, lectures réussies : `git status`, `git log`, `docker info`, `docker ps -a`, `docker inspect` (états/ports/montages), `docker image inspect`, `docker images --digests`, `docker volume ls`, `docker network ls`, `docker system df`, `docker stats --no-stream` (vide), `docker history`, `docker context inspect`, `docker cp` des seuls fichiers système inspectés, CIM mémoire, `DriveInfo` disque, écoutes/exclusions TCP et liste WSL. À la reprise du 3 décembre, moteur ouvert via `docker desktop start`, inventaire actualisé, mémoire hôte/VM et fichier d’échange lus, JDK téléchargé et contrôlé, `docker build --pull=false --network=none` réussi, image et stockage inspectés. Aucun `run`, `create`, `up`, `start` de conteneur, `stop` ou pull d’image exécuté.

État de la préparation précédente à 22:23 UTC : **aucun conteneur, volume ou réseau SocialTrend** ; **11 anciens conteneurs arrêtés**, identifiants, états, timestamps, limites, montages et rattachements réseau inchangés par rapport à son instantané initial. À la reprise, les inventaires restent à **4 images, 5 volumes, 5 réseaux**, 0 conteneur actif et 11 arrêtés ; aucune ressource SocialTrend. La lecture précédente de `docker diff namenode` ne signalait aucune modification des fichiers système inspectés dans la couche écrivable. Les captures brutes restent temporaires hors Git ; aucune donnée métier ou personnelle n’est collectée.

La mémoire et les ports doivent être revérifiés au moment de la future exécution. Les quotas/rétentions opérationnels, le checkpoint prolongé du NameNode et les autres composants restent hors mission. Ce document complète les [décisions](technical-decisions.md), sans réécrire l’étude de [compatibilité](compatibility-matrix.md).

## Sources ciblées

- [Image Apache Hadoop](https://hub.docker.com/r/apache/hadoop), [Hadoop 3.4.3](https://hadoop.apache.org/docs/r3.4.3/), [mise en place d’un cluster](https://hadoop.apache.org/docs/r3.4.3/hadoop-project-dist/hadoop-common/ClusterSetup.html).
- [Implémentation de Storage.hasSomeData, release 3.4.3](https://github.com/apache/hadoop/blob/rel/release-3.4.3/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/common/Storage.java) : nécessité d’un répertoire vide pour formater sans forcer.
- [Permissions HDFS](https://hadoop.apache.org/docs/r3.4.3/hadoop-project-dist/hadoop-hdfs/HdfsPermissionsGuide.html), [avis de sécurité Hadoop](https://hadoop.apache.org/cve_list.html), [API de recherche OSV](https://google.github.io/osv.dev/api/).
- [Adoptium, mise à jour 11.0.29](https://adoptium.net/en-GB/news/2025/11/eclipse-temurin-8u472-11029-17017-2109-2501-available), [matrice Oracle octobre 2025](https://www.oracle.com/security-alerts/cpuoct2025verbose.html), [API JDK 11](https://api.adoptium.net/v3/assets/latest/11/hotspot?architecture=x64&image_type=jdk&os=linux&vendor=eclipse).
- [Versions Java prises en charge par Hadoop, ASF](https://cwiki.apache.org/confluence/spaces/HADOOP/pages/100827883/Hadoop+Java+Versions), [avis OpenJDK du 21 octobre 2025](https://openjdk.org/groups/vulnerability/advisories/2025-10-21), [avis du 20 octobre 2026](https://openjdk.org/groups/vulnerability/advisories/2026-10-20), lus directement en HTTPS après le refus de l’outil web.
- [Conditions détaillées CVE-2025-53066, Red Hat](https://access.redhat.com/security/cve/cve-2025-53066), [CVE-2025-53057, Red Hat](https://access.redhat.com/security/cve/cve-2025-53057), [Adoptium : Java 11 non affecté par Java4Shell](https://adoptium.net/news/2026/11/temurin-november-2026-cspu-java4shell).
- [Release officielle Temurin 11.0.33.1+1](https://github.com/adoptium/temurin11-binaries/releases/tag/jdk-11.0.33.1%2B1), [métadonnées de l’archive proposée](https://github.com/adoptium/temurin11-binaries/releases/download/jdk-11.0.33.1%2B1/OpenJDK11U-jdk_x64_linux_hotspot_11.0.33.1_1.tar.gz.json). Aucun binaire téléchargé lors de la qualification.
- [Spécification Compose](https://docs.docker.com/reference/compose-file/services/), [dépendances et healthchecks](https://docs.docker.com/compose/how-tos/startup-order/).
- [Annonce officielle Adoptium du 27 novembre 2026](https://adoptium.net/news/2026/11/eclipse-temurin-8u514-110331-170211-210131-25051-27011-available), [montages de build et frontend intégré Docker](https://docs.docker.com/reference/dockerfile/) consultés le 3 décembre ; pas d’étude générale de compatibilité reprise.
