# Analyses Batch et publication — phase 5

Traitement Spark implémenté dans `services/socialtrend/spark_job.py`, fonctions temporelles/détection testables dans `services/socialtrend/analytics.py`. **Batch, Gold et publication MongoDB exécutés réellement et PASS** sur le run `bluesky-20261205-b`. Les résultats Spark correspondent à la référence indépendante Kafka. La reprise Streaming reste un contrôle distinct, documenté dans [le guide Streaming](streaming-pipeline.md). Aucun calcul NLP ni frontend/API développé.

## Statistiques

Depuis Silver : total Bronze, événements uniques et doublons, posts actifs uniques, hashtags distincts, top 10 par nombre décroissant puis nom, langues, posts par minute/heure/jour UTC, évolution des hashtags par minute et indicateurs de qualité (langue inconnue, texte vide). Un post ne compte qu’une fois par hashtag normalisé.

Les seuils de détection de la première version sont une référence de cinq minutes complètes, au moins dix observations historiques et dix dans la minute cible, ratio cible/moyenne >=3. Les fonctions exposent ces paramètres ; le manifeste Gold conserve la configuration effective. Les minutes absentes sont remplies de zéros dans la couverture observée. Une collecte de moins de six minutes retourne **insufficient_history** : les dates fournies par les auteurs ne constituent pas un historique de collecte. La collecte initiale plafonnée à cinq minutes ne pourra donc pas démontrer une tendance émergente ou un pic réel. **Aucune fausse alerte** n’est créée ; la collection alerts peut légitimement être vide.

Paramètres configurables à la création d’un nouveau run via `scripts/business.py` : `--trend-baseline-minutes`, `--trend-minimum`, `--trend-ratio` ; plages bornées, valeurs enregistrées dans le manifeste. Seules des minutes entièrement couvertes par la collecte entrent dans la détection ; les minutes initiale/finale partielles sont exclues. Les tests vérifient également ce cas.

Les agrégats implémentés sont écrits en Parquet Gold, avec run, période quand applicable, version et temps de traitement. Les zones sentiments/topics restent vides. Le snapshot reste borné à 1 000 posts ; le retour au driver est plafonné à 5 000 lignes par résultat, et à 1 000 pour les classements. Un dépassement bloque explicitement au lieu de tronquer silencieusement.

## MongoDB

Groupe 4 : HDFS/Spark/MongoDB, plafonds NN512/DN256/Spark1024/Mongo1024 Mio, admission **3,75 Gio** ; cache WiredTiger et surveillance conservés. Le groupe Batch réutilise le sous-ensemble HDFS/Spark du groupe C qualifié, sans Kafka/Mongo : NN512/DN256/Spark1024 Mio, admission calculée **2,75 Gio**, même marge de 1 Gio et surveillance. Ce choix évite de facturer le broker absent et réutilise la configuration DataNode déjà qualifiée, au lieu de réduire une réserve système. Les gardes historiques disque restent actives, baselines inchangées ; exceptions explicitement autorisées MongoDB et Spark 4 Gio/garde3,9 pour ces commandes métier, défauts normaux inchangés.

Migration explicite `infrastructure/mongodb/business-schema.js` : six collections `trends`, `hashtag_stats`, `hourly_metrics`, `daily_metrics`, `alerts`, `pipeline_metrics`, validation versionnée, index de run, période et expiration ; index run/hashtag pour les classements. Le compte administrateur reste dans le seul conteneur MongoDB pour cette migration ; Spark ne reçoit que les secrets writer/reader existants. Aucun rôle ou collection technique modifié.

Publication **à partir des Parquet Gold relus**, vérification du hash logique avec le résultat Batch, PyMongo qualifié, lots <=100 upserts et clés SHA-256 déterministes de run/collection/contenu. `$setOnInsert` évite de remplacer un résultat divergent. Deux publications réelles suivies d’une relecture writer et de contrôles reader vérifient l’idempotence et les comptes. Les agrégats MongoDB portent une expiration à sept jours (TTL non instantané). La cohérence n’est pas une transaction distribuée entre HDFS et MongoDB.

```powershell
$runId = 'IDENTIFIANT_EXISTANT'
.\scripts\run-business.ps1 -Group batch -RunId $runId -SparkDiskBudgetGib 4 -MongoDBDiskBudgetGib 5
.\scripts\run-business.ps1 -Group publish -RunId $runId -SparkDiskBudgetGib 4 -MongoDBDiskBudgetGib 5
```

Les commandes de consultation et résultats réels figurent ci-dessous. Les réserves de sécurité des composants et du connecteur Java non installé restent inchangées.

Le groupe Batch peut revalider un Silver déjà écrit (comptes, identifiants uniques et hash) et calculer Gold même si la reprise Streaming reste ouverte ; le champ `streaming_resume_validated` distingue explicitement les deux. Cela ne qualifie jamais rétroactivement un groupe Streaming échoué.

## Résultats métier réels

**1 000 événements**, dont **959 créations**, **une modification**, **40 suppressions** ; **958 posts actifs uniques**, **554 hashtags distincts**, **aucun doublon d’événement** observé. Qualité : **208 langues inconnues**, **46 textes vides** parmi les posts actifs. Les textes vides sont possibles pour des posts sans texte, dont aucun média n’est conservé.

Six datasets Parquet Gold écrits et relus : hashtag_stats, trends (statuts de candidats), hourly_metrics, daily_metrics, pipeline_metrics et évolution minute des hashtags. Les périodes viennent des dates déclarées UTC : **quatre périodes horaires, deux dates journalières**, ce qui ne constitue pas un historique de collecte plus long que les 78,77 s observées.

MongoDB `socialtrend_db` : **1 115 documents** après deux passes réelles d’upserts et relectures authentifiées. Répartition : **554 hashtag_stats**, **554 trends** avec statut `insufficient_history`, **quatre hourly_metrics**, **deux daily_metrics**, **un pipeline_metrics**, **zéro alert**. Les six collections et leurs index sont créés ; aucune collection sentiment/topic/report remplie. Le hash logique commun Gold/MongoDB est `32760913f25fbb16b39811faf670f5c59ff443e36392ebb9c31090d342aff8a6`.

Dans Gold, `processed_at` désigne la référence stable du run, conservée lors des reprises ; ce n’est pas l’heure de fin physique de chaque job. Les commandes, logs horodatés et preuves d’exécution privées assurent la traçabilité des calculs. Les nouvelles preuves comportent aussi début/fin de traitement UTC explicites.

Le top 10 réel, avec ordre déterministe, reste dans `data/business/bluesky-20261205-b/batch.json` et peut être consulté sans exposer les textes :

```powershell
python scripts/show-business.py --run-id bluesky-20261205-b
.\scripts\run-business.ps1 -Group hdfs-view -RunId bluesky-20261205-b -SparkDiskBudgetGib 4 -MongoDBDiskBudgetGib 5
# Lorsque tous les autres services sont arrêtés ; ouverture graphique facultative :
python scripts/open-business-compass.py --run-id bluesky-20261205-b --seconds 180 --launch-compass --spark-disk-budget-gib 4 --mongodb-disk-budget-gib 5
```

Dans Compass, choisir `socialtrend_db`, une des six collections, puis le filtre `{"run_id":"bluesky-20261205-b"}`. Le wrapper réutilise le MongoDB 1 024 Mio qualifié et son relais existant 127.0.0.1:27018, avec compte reader et réserve Compass de 512 Mio. Il vérifie la santé technique préservée avant consultation, puis arrête les services ciblés à la fin de la fenêtre ; aucun mot de passe dans les arguments. Aucune observation graphique Compass des données métier n’est revendiquée avant confirmation manuelle.

Le wrapper a été exécuté réellement pendant une fenêtre d’une seconde **sans ouvrir Compass** : TCP local, authentification reader et comptes exacts des **1 115 documents** après redémarrage PASS, puis arrêt gracieux. Pics mesurés : MongoDB **783,277 Mio**, relais **24,957 Mio**. Cette preuve de lecture et de persistance n’est pas une observation graphique.

## Tests, vérification et limites

**27 tests métier PASS** : parsing, minimisation, schéma, opérations, langue/date, reconnect/backoff avec réseau injecté, curseur après ACK, Unicode/hashtags, déduplication, périodes UTC, couverture de minutes complètes, seuils/historique insuffisant, idempotence/cohérence MongoDB, expiration et gardes. **19 tests existants affectés PASS** : dix lite/mesures cgroup, cinq groupes/gardes et quatre preuves/protection des ressources. Pytest est absent de l’hôte ; les tests compatibles unittest sont exécutés sans installation supplémentaire. Les scénarios synthétiques des tests ne sont pas les résultats réels ci-dessus.

```powershell
python -m unittest discover -s tests -p test_business.py -v
python -m unittest discover -s tests/infrastructure -p test_integration_lite.py -v
python -m unittest discover -s tests/infrastructure -p test_integration_groups.py -v
python -m unittest discover -s tests/infrastructure -p test_integration_evidence.py -v
python scripts/validate-business.py --run-id bluesky-20261205-b
```

La validation croisée exige les dernières tentatives qualifiées de chaque groupe, rapproche collecteur, reçus, comptes, référence indépendante, Gold/MongoDB et checkpoint, et conserve le nombre d’essais refusés. Aucun exactement-une-fois global, aucun SLA quasi temps réel continu ni qualification de charge n’est revendiqué pour ce run borné. L’UI Spark n’est pas maintenue : les commandes affichent les preuves/agrégats réels, sans prétendre ouvrir une application Spark déjà terminée.

## Fichiers du bloc phases 3–5

Créés (24 fichiers) :

- `docs/collector-setup.md`, `docs/streaming-pipeline.md`, `docs/batch-analytics.md`, `docs/data-contracts.md`.
- `infrastructure/compose.business.yaml`, `infrastructure/mongodb/business-schema.js`.
- `scripts/business.py`, `scripts/install-collector-dependencies.py`, `scripts/open-business-compass.py`, `scripts/run-business.ps1`, `scripts/show-business.py`, `scripts/validate-business.py`.
- `services/collector/post-v1.schema.json`, `services/stream-processing/pipeline.py`.
- `services/socialtrend/__init__.py`, `services/socialtrend/README.md`, `services/socialtrend/contracts.py`, `services/socialtrend/collector.py`, `services/socialtrend/verify_kafka.py`, `services/socialtrend/analytics.py`, `services/socialtrend/spark_job.py`, `services/socialtrend/mongo.py`, `services/socialtrend/retention.py`.
- `tests/test_business.py`.

Modifiés (13 fichiers) :

- `README.md`, `docs/roadmap.md`, `docs/technical-decisions.md`, `docs/data-governance.md`, `docs/infrastructure-sizing.md`, `docs/network-and-storage.md`.
- `infrastructure/integration/install_dependencies.py` (options de garde explicites, défauts conservés), `infrastructure/integration/monitor_memory.py` (mesure PID), `infrastructure/integration/view_results.py` (callback facultatif de lecture métier, comportement ancien conservé).
- `services/collector/README.md`, `services/stream-processing/README.md`, `services/batch-processing/README.md`.
- `tests/infrastructure/test_integration_lite.py` (fixture cgroup avec PID).

Données, clé HMAC, secrets, roues, fichiers compilés et preuves d’exécution restent ignorés et ne font pas partie de ces 37 sources. Le fichier Compose normal, les images et les baselines ne sont pas modifiés. Aucun commit ni push.
