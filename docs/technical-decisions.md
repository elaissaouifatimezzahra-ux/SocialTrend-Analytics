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
| TD-019 | Validation technique réussie | Mission 2.1 : HDFS A et administration optionnelle uniquement | [18 critères PASS](hdfs-setup.md) le 4 décembre ; 14 preuves antérieures conservées, reprise/persistance/non-reformatage/HTTP vérifiés. 14 tests locaux et 9 tests d’intégration PASS ; aucune autre tâche autorisée implicitement |
| TD-020 | Construite, conservée et testée | Image dédiée `socialtrend/hadoop:3.4.3-java11` : Hadoop 3.4.3, Temurin 11.0.33.1+1, digest fixe | Conservation et variation disque du build acceptées ; image et données inchangées, JVM des démons confirmée précédemment, persistance désormais vérifiée. Aucun nouveau build Hadoop ; réserves OS/JAR maintenues |
| TD-021 | Vérifié en intégration | Namespace conservé et gardes sans formatage forcé ; neuf répertoires bronze/silver/gold | Toutes les propriétés VERSION identiques avant/après reprise ; commentaire de date initialement réécrit et hashes bruts différents explicités. Fichier initial relu sans réécriture. Bootstrap `setpriv` puis PID 1 `dumb-init` sous 1000:100, arrêt gracieux JVM démontré sans ajout de capacité |
| TD-022 | Autorisé et testé | Proxy optionnel `nginx:1.30.8-alpine-slim`, Linux amd64, digest `sha256:2ffee964b2052318d42de4243ea2a4eca5d2260049f872a95f115987e80cc81e` | [Version, sécurité et budget](hdfs-setup.md) qualifiés : 29 118 359 octets locaux, budget 300 Mio ; 64 Mio / 0,10 CPU. Profil admin, seul port 127.0.0.1:19870, démons exclusivement internes ; proxy edge/backend avec sortie possible. Seuil combiné 1,9375 Gio, HDFS seul 1,875 inchangé ; alertes Alpine/OpenSSL non effacées et applicabilité locale documentée |

## Processus de modification

**TD-023 — Réalisé et testé localement, tâche 2.2 autorisée :** Kafka 4.3.2 officiel amd64 épinglé, broker/controller KRaft combiné, profil `kafka`, réseau backend interne existant, zéro port hôte, volume dédié avec initialisation protégée. Topic `socialtrend.raw.posts`, deux partitions/RF1 ; rétention et borne décompressée explicitement appliquées. [22 critères, preuves et procédures](kafka-setup.md), sans modification des services HDFS ni des TP. Aucune autorisation implicite de tâche 2.3.

**TD-024 — Écart observé et réserves maintenues :** l’image officielle Kafka au digest retenu embarque Temurin **21.0.12.1+1**, pas la référence initiale **21.0.13.1+2**, qui reste inchangée. Essais locaux de confiance avec isolation et mitigation Base64 effective ; correctifs CPU JVM/Alpine non intégralement embarqués, audit JAR non exhaustif, aucune qualification pour exposition/entrée non fiable. Pas de construction personnalisée autorisée. Requalifier et résoudre les problèmes bloquants avant extension de l’usage. Seuils Kafka/HDFS et état mesuré dans le guide ; ne pas abaisser les seuils existants.

Avant une décision supplémentaire, consulter les fichiers existants et les contraintes de la phase autorisée. Documenter le contexte, les options, la justification, les risques, les preuves de compatibilité et la validation obtenue. Ne pas installer, démarrer ou remplacer une technologie au seul motif qu’elle apparaît dans une proposition.

Les valeurs de `.env.example` restent celles de l’initialisation et sont indicatives ; les nouvelles propositions de ports/débit n’y sont pas appliquées pendant l’étude. Les digests distants ont été reconfirmés sans téléchargement et les images locales inspectées : Hadoop porte Java 11.0.28+6 ; `mongo:8` désigne 8.3.17, pas le pin 8.0.38 proposé. Aucune ressource existante n’a été modifiée. L’autorisation partielle de phase 2 est précisée en TD-019 ; tous les autres composants nécessitent une autorisation explicite.
