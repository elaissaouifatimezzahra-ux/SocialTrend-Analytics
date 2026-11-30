# Décisions techniques

## Statuts

**Validé** : contrainte du cahier des charges ou décision explicitement approuvée par l’utilisateur. **Proposé** : orientation à confirmer. **À déterminer** : choix non réalisé. Aucune décision ci-dessous ne constitue une preuve d’exécution.

**Retenu** : choix architectural approuvé, avec conditions de ressources et réserves maintenues. **Référence initiale** : version retenue sans modification, sous réserve des tests d’intégration et de la qualification de sécurité du composant.

La phase 1 est validée sur les plans documentaire et architectural. Cette validation ne résout aucune réserve technique ou de sécurité : tout problème bloquant devra être traité avant le démarrage du composant concerné. Elle n’autorise ni l’implémentation ni le démarrage de l’infrastructure.

| ID | Statut | Décision | Justification et conséquence |
| --- | --- | --- | --- |
| TD-001 | Validé | Phase 0 : structure et documentation uniquement | Étape achevée et validée par l’utilisateur ; commit `236f44f`, aucune fonctionnalité implémentée |
| TD-002 | Validé | Python 3.11, Hadoop HDFS 3.4.3 et MongoDB 8 | Versions imposées ; leur compatibilité avec les autres composants devra être vérifiée |
| TD-003 | Validé | Kafka, Spark/PySpark, Structured Streaming et Parquet | Ingestion découplée, calcul Batch/Streaming et stockage analytique |
| TD-004 | Validé | Bluesky Jetstream pour les publications réelles | Source du projet ; protocole, filtrage, limites et reprise à étudier avant collecte |
| TD-005 | Validé | Spark MLlib et Hugging Face Transformers | Apprentissage distribué et NLP ; rôles exacts, modèles et intégration à déterminer |
| TD-006 | Validé | FastAPI ; React, TypeScript, Vite et ECharts | API et dashboard interactif ; aucun squelette applicatif dans cette phase |
| TD-007 | Validé | Docker Compose ; Prometheus/Grafana ; Pytest/GitHub Actions | Exécution locale, supervision et qualité ; fichiers d’exécution à créer dans les phases autorisées |
| TD-008 | Retenu | Topologie A pour le développement quotidien ; B distribuée sous condition de ressources disponibles, avec scénarios séparés | [Dimensionnement](infrastructure-sizing.md) : 7,611 Gio Docker mesurés ; RAM physique libre insuffisante et marge B non validée, aucune haute disponibilité ; démarrage non validé |
| TD-009 | Proposé | Zones HDFS brute minimisée, nettoyée et agrégée ; MongoDB pour les résultats | Séparer historique analytique et consultation, limiter les copies de contenu personnel |
| TD-010 | Proposé | Déduplication par identifiant stable, fenêtres temporelles et sorties idempotentes | Rendre les reprises maîtrisables ; pas de garantie exactement une fois avant tests |
| TD-011 | Validé | Documentation principale en français, noms techniques et code en anglais | Cohérence du projet et lisibilité du code |
| TD-012 | Validé | UTF-8, LF par défaut ; CRLF pour `.bat` et `.cmd` | Conventions Windows/WSL cohérentes via `.editorconfig` et `.gitattributes` |
| TD-013 | Validé | Données, secrets, caches et poids de modèles hors Git | Dépôt public ; seuls les modèles de configuration fictifs et la documentation sont partageables |
| TD-014 | Référence initiale | Versions exactes et JVM séparées consignées dans [la matrice de compatibilité](compatibility-matrix.md), retenues sans modification | Sources et existence des artefacts vérifiées ; image Spark à adapter à Python 3.11, tests d’intégration, verrouillage transitif et qualification de sécurité de chaque composant encore nécessaires |
| TD-015 | Proposé | Débit et rétentions bornés, ressources propres au projet | [Plan réseau et stockage](network-and-storage.md) ; absence de collision constatée même avec les bindings arrêtés, enveloppes Kafka/monitoring corrigées, seuils à approuver, performances non mesurées |
| TD-016 | Proposé | NLP CPU différé, dans un scénario distinct du pipeline distribué | Éviter la duplication des modèles dans les executors ; modèles, licences et qualité restent à déterminer |
| TD-017 | Validé | Phase 1 achevée et validée sur les plans documentaire et architectural | Étude et diagnostic non destructif ; réserves conservées, aucune validation d’exécution ni autorisation d’implémentation de phase 2 ; pas d’installation, d’image téléchargée, de conteneur démarré, de commit ou de push |
| TD-018 | Proposé | Qualifier les avis de sécurité des dépendances embarquées avant adoption | [Matrice](compatibility-matrix.md) : alertes Kafka client, Hadoop et Parquet, limites du rapprochement Go ; pas de substitution isolée de JAR ou de validation de sécurité déclarée |

## Processus de modification

Avant une décision supplémentaire, consulter les fichiers existants et les contraintes de la phase autorisée. Documenter le contexte, les options, la justification, les risques, les preuves de compatibilité et la validation obtenue. Ne pas installer, démarrer ou remplacer une technologie au seul motif qu’elle apparaît dans une proposition.

Les valeurs de `.env.example` restent celles de l’initialisation et sont indicatives ; les nouvelles propositions de ports/débit n’y sont pas appliquées pendant l’étude. Les digests distants ont été reconfirmés sans téléchargement et les images locales inspectées : Hadoop porte Java 11.0.28+6 ; `mongo:8` désigne 8.3.17, pas le pin 8.0.38 proposé. Aucune ressource existante n’a été modifiée. La phase 2 nécessite une validation et une autorisation explicites.
