# Roadmap du projet

## Règle d’avancement

Seule la phase 0 est autorisée dans la mission actuelle. Chaque phase suivante demande une validation explicite de son périmètre avant son lancement. Les critères ci-dessous sont des conditions futures, pas des résultats acquis. Aucun calendrier ni niveau de performance n’est encore garanti.

| Phase | Tâches prévues | Dépendances | Critères de validation |
| --- | --- | --- | --- |
| 0 — Initialisation | Créer l’ossature, les instructions, les conventions et la documentation | Dépôt local vide | Arborescence complète, liens cohérents, exclusions Git vérifiées, contrôle des nouveaux fichiers et bilan remis ; validation utilisateur en attente |
| 1 — Compatibilité et dimensionnement | Étudier versions Spark/PySpark/Kafka/JVM/connecteurs, Hadoop, MongoDB, NLP, frontend et CI ; borner mémoire, disque et débit | Phase 0 validée | Matrice de compatibilité sourcée, versions proposées, topologie et budgets validés avant installation |
| 2 — Infrastructure minimale | Préparer Compose isolé, réseaux, persistance, contrôles de santé et profils ; documenter démarrage/arrêt | Phase 1 validée | Services nécessaires testés, budgets mesurés, absence de collision, aucune ressource existante affectée |
| 3 — Collecte réelle et contrats | Étudier Jetstream, gouvernance et événements de suppression ; définir schéma et topics ; développer collecteur, limites et reprise | Phases 1–2 validées | Échantillon réel borné et privé, ingestion Kafka vérifiée, erreurs/reconnexion testées, aucun contenu personnel dans Git |
| 4 — Stockage et Streaming | Valider schémas Parquet, zones HDFS, nettoyage, déduplication, événements tardifs et checkpoints | Phase 3 validée | Lecture/écriture réelles vérifiées, reprise testée, doublons et croissance disque contrôlés |
| 5 — Analyse Batch et tendances | Agréger hashtags et fenêtres, établir référence de popularité, détecter pics et produire rapports | Phase 4 validée | Calculs reproductibles sur un périmètre autorisé, comparaisons de résultats, seuils et rétention documentés |
| 6 — NLP et ML | Choisir modèles et licences, évaluer langues/sentiment/thèmes, intégrer Transformers et MLlib | Données nettoyées de phase 4 et phase 5 validée | Qualité et coût mesurés, limites/biais consignés, intégration testée sans poids de modèle dans Git |
| 7 — API et dashboard | Définir contrats FastAPI/MongoDB ; développer React/TypeScript/Vite/ECharts ; exposer alertes et reporting | Phases 5–6 validées | Parcours de consultation vérifiés, filtres et fraîcheur visibles, données personnelles minimisées |
| 8 — Monitoring et CI | Intégrer Prometheus/Grafana et GitHub Actions, finaliser Pytest et contrôles de sécurité | Scénarios intégrés des phases 2–7 validés | Métriques et alertes testées, pipeline CI exécuté sans secrets ni données collectées, consommation documentée |
| 9 — Validation académique | Évaluer bout en bout, documenter limites, préparer démonstration et rapport final | Phase 8 validée | Démonstration reproductible sur le poste cible, preuves de tests et bilan des objectifs |

Les tests accompagnent chaque composant dès sa réalisation ; la phase 8 consolide leur exécution en CI. L’instrumentation minimale des ressources débute en phase 2 ; la supervision complète vient ensuite.

## Décisions ouvertes avant développement

- Versions et artefacts réellement compatibles, notamment JVM et connecteurs Spark/Kafka/HDFS/MongoDB.
- Modalités d’accès Jetstream, filtres, reprise et traitement des modifications/suppressions.
- Fenêtres temporelles, déduplication, sémantique de reprise et cohérence des sorties.
- Budget disque, rétention par zone et procédure d’expiration strictement limitée au projet.
- Modèles, langues couvertes, licences, critères de qualité et placement de l’inférence.
- Authentification, exposition des ports, canaux d’alerte et formats de reporting.
- Indicateurs mesurables de latence, débit, fraîcheur et qualité sur le matériel cible.

## Preuves attendues à chaque phase

Consigner le périmètre réalisé, les commandes et tests pertinents, leurs résultats, les limites et les décisions dans la documentation. Ne pas confondre un fichier de configuration écrit avec un service opérationnel. Tout changement de technologie validée requiert une autorisation.
