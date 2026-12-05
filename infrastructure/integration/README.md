# Préparation de l’intégration technique 2.5

Ce dossier contient l’intégration technique **validée fonctionnellement par groupes : 29 PASS et un critère de simultanéité NON EXÉCUTÉ**. Le refus historique du profil integration-lite reste conservé. Voir [les preuves réelles, incidents, mesures et 30 critères](../../docs/integration-setup.md).

`dependencies.proposed.json` conserve les noms et empreintes initialement proposés, désormais **autorisés** : PyMongo 4.20.2 et dnspython 2.9.2. Leurs SHA-256 ont été vérifiés sur les roues téléchargées ; imports Linux, versions et connexions authentifiées writer/reader sont réussis, sans écriture.

L’enveloppe supplémentaire de 32 Mio est explicitement autorisée ; roues + extraction mesurées à 6 374 063 octets. Aucune réinstallation pour les groupes, aucune image reconstruite et aucun JAR remplacé. Les configurations Compose des groupes sont distinctes du profil normal inchangé. Artefacts, secrets et preuves restent hors Git.

- `install_dependencies.py` : installation locale des seules roues épinglées après checksum et gardes ; refuse une installation existante, sans écrasement automatique.
- `verify_dependencies.py` : imports et connexions SCRAM minimales, aucune écriture ; réutilisé pour les clients du pipeline.
- `technical_pipeline.py` : traitement Streaming borné, déduplication, Parquet et reprise HDFS validés dans B ; relecture Parquet et upserts PyMongo idempotents validés dans C. Le mode simultané à deux destinations reste non validé.
- `run_groups.py` : admission et exécution surveillée des groupes MongoDB seul, A, B et C ; même identifiant d’exécution.
- `view_results.py` : consultation séquentielle des résultats persistants avec arrêt ciblé et gardes ; interface Compass facultative.
- `validate_groups.py` : rapprochement des preuves, offsets, checkpoint, agrégats et pics ; ne transforme pas les groupes en validation simultanée.
- `run_integration.py` : commandes Windows de précontrôle, reprise des services, production, observation, traitement et résultats ; aucune mutation si la garde refuse le démarrage.
- `run_lite.py` : admission à froid, exclusivité des volumes, démarrage progressif de conteneurs distincts, commandes surveillées et arrêt contrôlé ; les gardes normales ne sont pas modifiées.
- `monitor_memory.py` : plafonds restants, réserve, pics cgroup, événements, pression, swap, CPU, logs GC et refus des métriques manquantes. Toute qualification exige des pics sous 85 %.
- `process_memory.py` : télémétrie Linux Java/Python sans arguments de commande ni secrets ; utilisée pendant la qualification des groupes.
- `spark-lite.conf` : configuration locale dédiée sans UI, heap 512 Mio ; profil normal conservé.

Après la validation par groupes, tous les services sont arrêtés et conservés. MongoDB utilise l’exception autorisée de 1024 Mio, cache inchangé. L’option explicite `--mongodb-disk-budget-gib 4` applique la garde MongoDB à 3,9 Gio ; baseline historique, réserve de 12 Gio et garde Spark de 2,9 Gio restent inchangées. Ne pas lancer globalement les configurations Compose des groupes. Consulter le guide pour les commandes gardées ; une nouvelle production exige un nouvel identifiant.
