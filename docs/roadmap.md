# Roadmap du projet

## Règle d’avancement

**Périmètre actuel : première version fonctionnelle locale des phases 3–5 réalisée par groupes.** Collecte réelle : 1 000 événements, 78,77 s, confirmations et persistance Kafka vérifiées. Bronze 1 000, Silver 958 ; Batch Spark réel, six datasets Gold, 554 hashtags distincts et 1 115 documents MongoDB cohérents/idempotents. Checkpoint HDFS repris avec offsets et identifiant conservés, aucune nouvelle entrée. Expiration vérifiée sur quatre snapshots, aucun expiré. **27 tests métier + 19 tests ciblés de non-régression PASS**, validation des preuves PASS ; Pytest non disponible, exécution via unittest. Les 122 critères antérieurs ne sont pas rejoués globalement. Les échecs intermédiaires restent archivés ; exceptions disque explicitement autorisées Spark4/Mongo5, baselines intactes. Pas de validation simultanée des quatre technologies, de crash en cours de commit ni de suppression physique de données expirées. Guides : [collecte](collector-setup.md), [pipeline](streaming-pipeline.md), [Batch](batch-analytics.md), [contrats](data-contracts.md). Les mentions « phase 3 non commencée » des comptes rendus précédents sont historiques. Phases 6–9 non commencées, validation utilisateur requise avant leur lancement.

La phase 0 est officiellement validée (commit `236f44f`). La phase 1 est validée sur les plans documentaire et architectural ; ses versions sont retenues comme références initiales, sous réserve des tests d’intégration et de la qualification de sécurité de chaque composant. La topologie A est retenue pour le développement quotidien ; B reste conditionnelle aux ressources disponibles. Les réserves ne sont pas levées et les problèmes bloquants devront être traités avant le démarrage du composant concerné. Dans la phase 2, **les missions 2.1 HDFS A et 2.2 Kafka A sont explicitement autorisées et testées localement** ; la mission **2.3 Spark atteint 27 critères techniques PASS en validation séquentielle**, simultanéité non exécutée sous la garde mémoire. Tout démarrage reste conditionné au diagnostic et à la sécurité. Chaque tâche suivante demande une validation explicite de son périmètre avant son lancement. Aucun résultat d’exécution, calendrier ou niveau de performance n’est garanti par la validation documentaire.

| Phase | Tâches prévues | Dépendances | Critères de validation |
| --- | --- | --- | --- |
| 0 — Initialisation | Créer l’ossature, les instructions, les conventions et la documentation | Dépôt local vide | Validée par l’utilisateur ; 21 fichiers audités, commités et poussés par ses soins, commit `236f44f` |
| 1 — Compatibilité et dimensionnement | Étudier versions Spark/PySpark/Kafka/JVM/connecteurs, Hadoop, MongoDB, NLP, frontend et CI ; borner mémoire, disque et débit | Phase 0 validée | Validée sur les plans documentaire et architectural ; versions retenues comme références initiales, A quotidienne et B conditionnelle ; réserves techniques/sécurité maintenues, sans validation d’exécution |
| 2 — Infrastructure minimale | Préparer Compose isolé, réseaux, persistance, contrôles de santé et profils ; documenter démarrage/arrêt | Phase 1 validée | Services nécessaires testés, budgets mesurés, absence de collision, aucune ressource existante affectée |
| 3 — Collecte réelle et contrats | Étudier Jetstream, gouvernance et événements de suppression ; définir schéma et topics ; développer collecteur, limites et reprise | Phases 1–2 validées | Échantillon réel borné et privé, ingestion Kafka vérifiée, erreurs/reconnexion testées, aucun contenu personnel dans Git |
| 4 — Stockage et Streaming | Valider schémas Parquet, zones HDFS, nettoyage, déduplication, événements tardifs et checkpoints | Phase 3 validée | Lecture/écriture réelles vérifiées, reprise testée, doublons et croissance disque contrôlés |
| 5 — Analyse Batch et tendances | Agréger hashtags et fenêtres, établir référence de popularité, détecter pics et produire rapports | Phase 4 validée | Calculs reproductibles sur un périmètre autorisé, comparaisons de résultats, seuils et rétention documentés |
| 6 — NLP et ML | Choisir modèles et licences, évaluer langues/sentiment/thèmes, intégrer Transformers et MLlib | Données nettoyées de phase 4 et phase 5 validée | Qualité et coût mesurés, limites/biais consignés, intégration testée sans poids de modèle dans Git |
| 7 — API et dashboard | Définir contrats FastAPI/MongoDB ; développer React/TypeScript/Vite/ECharts ; exposer alertes et reporting | Phases 5–6 validées | Parcours de consultation vérifiés, filtres et fraîcheur visibles, données personnelles minimisées |
| 8 — Monitoring et CI | Intégrer Prometheus/Grafana et GitHub Actions, finaliser Pytest et contrôles de sécurité | Scénarios intégrés des phases 2–7 validés | Métriques et alertes testées, pipeline CI exécuté sans secrets ni données collectées, consommation documentée |
| 9 — Validation académique | Évaluer bout en bout, documenter limites, préparer démonstration et rapport final | Phase 8 validée | Démonstration reproductible sur le poste cible, preuves de tests et bilan des objectifs |

Les tests accompagnent chaque composant dès sa réalisation ; la phase 8 consolide leur exécution en CI. L’instrumentation minimale des ressources débute en phase 2 ; la supervision complète vient ensuite.

**Avancement technique de la mission 2.1 au 4 décembre 2026 :** 18 critères HDFS A PASS, avec proxy d’administration optionnel, persistance, non-reformatage et arrêt gracieux vérifiés. Les preuves des 14 critères déjà acceptés sont conservées dans [le bilan HDFS](hdfs-setup.md). Cette réussite du sous-ensemble HDFS ne clôt pas toute la phase 2 et n’autorise aucune tâche suivante ; les réserves de sécurité et de ressources restent documentées.

**Avancement technique de la mission 2.2, même date :** [22 critères Kafka PASS](kafka-setup.md), 10 tests locaux et 7 méthodes d’intégration PASS après corrections et reprises ciblées. Quorum, topic, production/consommation, offsets et persistance sont vérifiés, HDFS préservé. Les réserves JVM/OS et la faible marge physique restent explicites.

**Mission 2.3, validation locale du 5 décembre :** [27 critères techniques PASS](spark-setup.md), les 17 preuves antérieures conservées ; Parquet HDFS, Streaming Kafka/reprise et UI Windows exécutés séquentiellement. Échec Snappy corrigé par `exec` explicite sur le tmpfs privé Spark, sans image reconstruite ni JAR remplacé. Garde disque historique de nouveau satisfaite, baseline intacte. Simultanéité supplémentaire NON EXÉCUTÉE : 3,643196 Gio disponibles pour 4,4375 requis. HDFS/proxy et Kafka repris, Spark/proxy UI arrêtés. Les réserves de sécurité sont conservées ; aucune tâche 2.4 commencée.

**Mission 2.4 clôturée, 5 décembre :** [26 critères PASS](mongodb-setup.md), dont Compass par observation manuelle confirmée par l’utilisateur ; les 25 résultats antérieurs sont conservés. Budget MongoDB exceptionnellement étendu à **3 Gio** sur autorisation explicite, garde **2,9 Gio** vérifiée et baseline historique intacte. L’origine de la variation globale disque reste non déterminée ; budgets des autres composants et réserves de sécurité conservés. Le test Spark–MongoDB est **reporté à 2.5**, sous réserve de qualification de sécurité du connecteur.

**Mission 2.5 clôturée fonctionnellement par groupes, 5 décembre :** [29 critères PASS, 1 NON EXÉCUTÉ](integration-setup.md), réserve explicite sur la simultanéité des quatre technologies. Six événements persistés dans Kafka, Spark/HDFS 6→5, trois agrégats exacts, checkpoint HDFS et reprise avec offsets conservés ; relecture Parquet puis PyMongo/MongoDB : trois documents après replay, hash logique identique. Les 93 critères, cinq PASS antérieurs et 17 tests sont conservés ; **28 tests PASS** au total. MongoDB exceptionnellement 1 024 Mio pour les groupes, puis extension disque 4 Gio explicitement autorisée ; autres gardes et baselines intactes. Profil normal conservé, tous les services arrêtés ; aucun téléchargement ou reconstruction. Les essais refusés sont archivés sans être transformés en PASS. Les commandes de consultation séquentielle sont testées ; l’observation graphique Compass reste manuelle. Phase 3 non commencée et soumise à une autorisation distincte.

## Livrables de la phase 1

- [Matrice de compatibilité](compatibility-matrix.md) : versions exactes retenues comme références initiales, métadonnées d’artefacts et sources officielles ; réserves conservées.
- [Dimensionnement](infrastructure-sizing.md) : mesures locales, limites du diagnostic, topologies A/B et budgets estimés.
- [Réseau et stockage](network-and-storage.md) : ports, DNS, profils, volumes et rétentions proposés.

Le diagnostic Docker de phase 1 a été complété sans démarrage de conteneur : mémoire, images, volumes, réseaux, occupation disque et ports déclarés des anciens TP sont relevés. Aucune collision du plan n’est constatée. Les topologies A/B sont retenues, mais les réserves techniques et de sécurité restent à traiter par composant. Les budgets disque et le minimum du cache MongoDB ont été corrigés. Le rapport externe `SocialTrend_Phase1_Audit.txt`, dans le dossier Documents de l’utilisateur, conserve les résultats et les sept fichiers dans leur état au moment de l’audit ; il n’est pas régénéré. Les diagnostics et résultats propres aux missions 2.1 et 2.2 sont consignés séparément dans [hdfs-setup.md](hdfs-setup.md) et [kafka-setup.md](kafka-setup.md) ; les résultats séquentiels de la tâche 2.3 sont dans [spark-setup.md](spark-setup.md). Les états 2.4 et 2.5 sont distingués ci-dessus ; les phases suivantes restent non autorisées.

## Décisions ouvertes avant développement

- Tests d’intégration et qualification de sécurité des versions et artefacts retenus comme références initiales, notamment JVM et connecteurs Spark/Kafka/HDFS/MongoDB.
- Modalités d’accès Jetstream, filtres, reprise et traitement des modifications/suppressions.
- Fenêtres temporelles, déduplication, sémantique de reprise et cohérence des sorties.
- Budget disque, rétention par zone et procédure d’expiration strictement limitée au projet.
- Modèles, langues couvertes, licences, critères de qualité et placement de l’inférence.
- Authentification, exposition des ports, canaux d’alerte et formats de reporting.
- Indicateurs mesurables de latence, débit, fraîcheur et qualité sur le matériel cible.

## Preuves attendues à chaque phase

Consigner le périmètre réalisé, les commandes et tests pertinents, leurs résultats, les limites et les décisions dans la documentation. Ne pas confondre un fichier de configuration écrit avec un service opérationnel. Tout changement de technologie validée requiert une autorisation.
