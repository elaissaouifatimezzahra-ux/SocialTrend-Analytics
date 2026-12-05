# Streaming et Data Lake — phase 4

**Validation fonctionnelle locale PASS par rapprochement des preuves réelles.** Première lecture Kafka et écritures **1 000 Bronze / 958 Silver**, puis revalidation indépendante Spark Batch des comptes, identifiants uniques et hash, et reprise réussie de la requête depuis son checkpoint HDFS. Le premier processus a rencontré une erreur de threads natifs ; son essai reste FAIL, ses fichiers et traces sont conservés. Une comparaison SQL ultérieure a atteint le timeout de 330 s et a été remplacée par des SHA-256 de lignes bornés à 5 000. Ce contrôle de réutilisation explicite d’une sortie existante reste distinct de la reprise testée : aucun rollback ni crash artificiel au milieu d’un commit n’a été injecté.

Refus historique conservé : garde Spark à **3,128 Gio de variation globale >2,9 Gio**, C: libre **143,233 Gio**. Baseline exacte **157 154 578 432 octets**. Puis refus MongoDB à **3,974304 Gio >3,9 Gio**, C: libre **142,815472 Gio**. Ces variations ne sont pas entièrement attribuées au projet ; les refus ne sont pas transformés en PASS.

**Décision ultérieure explicite : exception Spark de 3 à 4 Gio autorisée uniquement pour les phases 3–5**, garde à 3,9 Gio via `--spark-disk-budget-gib 4` ou `-SparkDiskBudgetGib 4`. Les défauts historiques restent à 2,9 Gio ; aucun reset de baseline, aucune baisse de seuil mémoire, réserve de 12 Gio conservée. Le refus antérieur est conservé comme tel ; cette décision ne résout pas l’origine de la variation globale. Les commandes de reprise ci-dessous demandent explicitement cette exception.

**Deuxième décision explicite : MongoDB 5 Gio / garde 4,9 Gio pour terminer les phases 3–5**, via `--mongodb-disk-budget-gib 5` ou `-MongoDBDiskBudgetGib 5`. Spark reste à 4 Gio/garde3,9 ; baseline MongoDB **157 614 321 664 octets**, réserve de 12 Gio et gardes normales inchangées. Aucun téléchargement, reconstruction ou nettoyage associé à ces exceptions.

Implémentation partagée : `services/socialtrend/spark_job.py`, entrée spark-submit `services/stream-processing/pipeline.py`. Kafka → Spark/HDFS reprend le groupe B qualifié : NN512, DN384, Kafka768, Spark1024 Mio ; admission **3,625 Gio**, puis garde incrémentale Spark 2 Gio, marge système 1 Gio et surveillance existante 80/85/90, arrêt réserve 1,125 Gio. Aucune interface graphique active pendant les calculs, aucun changement du profil normal.

Correction ciblée après le premier calcul réel : limite de tâches Linux Spark **384 PID dans le seul profil métier**, au lieu de 256. Spark 3.5.10 crée deux pools internes pouvant atteindre chacun 100 threads ([master](https://github.com/apache/spark/blob/v3.5.10/core/src/main/scala/org/apache/spark/storage/BlockManagerMasterEndpoint.scala), [storage](https://github.com/apache/spark/blob/v3.5.10/core/src/main/scala/org/apache/spark/storage/BlockManagerStorageEndpoint.scala)). Les actions SQL supplémentaires ont rencontré `pthread_create EAGAIN` et une erreur native ; les écritures initiales sont conservées mais cet essai n’est pas qualifié. Aucune image, JAR, limite RAM, heap, CPU ou garde mémoire n’est relevée. Le plafond PID reste fini, les privilèges inchangés ; la surveillance enregistre désormais `pids.current`. Les erreurs JVM détectées dans les logs empêchent la qualification, même après impression d’un résultat applicatif. La preuve applicative est désormais publiée après l’arrêt de SparkSession.

## Données et reprise

Topic métier `socialtrend.raw.posts` : deux partitions, RF1, rétention 24 h, 512 Mio par partition, segments 64 Mio, événements 32 Kio et taille décompressée 64 Kio. La procédure Kafka existante contrôle les paramètres ; elle ne reconfigure pas silencieusement un topic divergent.

Le manifeste du run capture les offsets **avant** collecte. Structured Streaming `availableNow` traite au plus 1 000 offsets par micro-batch, `failOnDataLoss=true`. La validation partagée rejette tout champ supplémentaire et les événements non conformes ; le rejet HDFS ne contient que run, batch, partition, offset et raison, aucun contenu. Les anciens messages techniques antérieurs aux offsets ne sont pas relus. La déduplication par événement et l’état final par post sont calculés dans le snapshot borné du run : dernière date d’événement, priorité à delete en cas d’égalité, puis event_id déterministe.

| Zone | Emplacement | Contenu / rétention |
| --- | --- | --- |
| Bronze | `/socialtrend/bronze/posts/run_id=RUN/batch-N` | Événements minimisés, Parquet, 24 h |
| Silver | `/socialtrend/silver/cleaned_posts/run_id=RUN` | État final dédupliqué, sans posts supprimés, 48 h |
| Silver enrichi | `/socialtrend/silver/enriched_posts` | Contrat préparé ; aucune donnée NLP inventée |
| Gold | `/socialtrend/gold/hashtags/run_id=RUN` et `/socialtrend/gold/trends/run_id=RUN` | Calculs implémentés uniquement, 7 jours |
| Checkpoint | `/socialtrend/checkpoints/business-v1/RUN` | Offsets/commits/métadonnées de la requête |
| Rejets | `/socialtrend/rejected/business-v1/RUN` | Métadonnées seules |

Un fichier coalescé par dataset et run évite de multiplier les partitions temporelles sur au plus 1 000 événements ; les périodes UTC sont des colonnes Gold. Les snapshots sont immuables : réutilisation seulement si `_SUCCESS`, schéma et contenu concordent ; une sortie partielle provoque un arrêt, sans suppression automatique. Permissions créées avec umask 077, parents 750/700 préservés. Pas de réécriture des chemins techniques.

Le checkpoint assure la reprise de la requête. La preuve compare identifiant, fichiers d’offset/commit et identités Silver après une deuxième exécution sans nouvelles entrées. Ce scénario ne démontre pas une transaction atomique ni une résistance à toutes les interruptions pendant écriture. Il n’y a pas de déduplication globale entre différents run IDs.

## Modification, suppression et expiration

Updates/deletes remplacent ou retirent le post dans l’état final **du run concerné**. Une suppression future ne peut pas être observée lorsque le collecteur borné est arrêté ; elle n’efface pas automatiquement les snapshots d’un ancien run. Prévoir un traitement de rétractation/recalcul sur demande avant usage continu ou redistribution. Bronze garde les événements minimisés au maximum 24 h ; pas de promesse d’effacement immédiat des fichiers Parquet ou sauvegardes.

`services/socialtrend/retention.py` n’expire que les snapshots métier marqués `socialtrend-business-v1`, chemins strictement autorisés et durées 24/48/168 heures calculées depuis l’ingestion. La commande retention applique cette expiration explicitement autorisée ; checkpoints, rejets et preuves sont exclus de la suppression automatique et à inventorier avec revue après sept jours, sans croissance continue autorisée. Les données techniques historiques ne sont jamais candidates. Les tests unitaires vérifient frontière temporelle, marqueur, zone et mode simulation. Une exécution actuelle sans snapshot expiré ne valide pas physiquement la suppression d’un ancien Parquet.

```powershell
$runId = 'IDENTIFIANT_EXISTANT'
.\scripts\run-business.ps1 -Group stream -RunId $runId -SparkDiskBudgetGib 4 -MongoDBDiskBudgetGib 5
.\scripts\run-business.ps1 -Group retention -RunId $runId -SparkDiskBudgetGib 4 -MongoDBDiskBudgetGib 5
```

Le groupe stream soumet le calcul puis sa reprise, sans collecter à nouveau. Les données et résultats restent privés et exclus de Git.

Si le Batch a déjà revalidé les sorties du même run, la commande stream ne recommence pas les écritures : elle termine uniquement la reprise manquante. Run réel : query ID **4888064d-8622-4292-89da-420c9f83897a**, offsets **485 / 520**, fichiers `metadata`, `offsets/0`, `commits/0` identiques, **zéro nouveau batch**, compte Silver et hash d’identités inchangés. Les validations ont été réalisées par groupes successifs, jamais avec les quatre technologies ensemble.

Rétention exécutée pendant cette reprise : **quatre marqueurs vérifiés, zéro snapshot expiré**, aucun effacement. L’expiration effective d’un ancien Parquet n’a donc pas été exercée physiquement ; frontières et exclusions sont couvertes par tests unitaires. Le tableau d’exécution, les preuves et la validation croisée restent privés dans `data/business/bluesky-20261205-b/` et `infrastructure/runtime/integration/business/`.

Consultation HDFS réelle supplémentaire PASS, sans lire de texte : listes Bronze/Silver/Gold par WebHDFS interne, **neuf permissions parentes 750/700 vérifiées**, propriétaire hadoop, groupe users. Le Parquet Silver fait **237 731 octets**, permissions **600**, réplication **1** ; snapshots et dossiers Gold **700**. La taille de bloc déclarée de 128 Mio n’est pas une allocation physique de 128 Mio pour ce fichier. Le groupe de consultation NN512/DN384 conserve l’admission HDFS historique **1,875 Gio** et n’expose aucun port RPC.
