# Roadmap et périmètre final

## État au 6 décembre 2026

Les acquis des phases 0–5 sont conservés, dernier commit utilisateur `6c69712`. La mission finale autorise la clôture technique NLP et application web, sans nouvelle collecte inutile ni livrables académiques générés. Les résultats détaillés, essais échoués conservés et réserves sont dans les guides techniques.

| Phase | État réel | Preuves et limites |
| --- | --- | --- |
| 0 — Initialisation | Validée par l’utilisateur | 21 fichiers, commit initial `236f44f` |
| 1 — Compatibilité/dimensionnement | Validation documentaire et architecturale | [Matrice](compatibility-matrix.md), [ressources](infrastructure-sizing.md), [réseau](network-and-storage.md) ; réserves par composant conservées |
| 2 — Infrastructure | Fonctionnelle localement par groupes | HDFS 18/18, Kafka 22/22, Spark 27/27, MongoDB 26/26 ; intégration 29/30. Total 122/123 ; simultanéité complète non démontrée |
| 3 — Collecte réelle | Réalisée sur le run conservé | 1 000 événements Kafka, collecte bornée 78,77 s, persistance vérifiée ; [guide](collector-setup.md) |
| 4 — Stockage/Streaming | Réalisée | Bronze 1 000, Silver 958, checkpoint HDFS et reprise avec offsets conservés ; [guide](streaming-pipeline.md) |
| 5 — Batch/tendances | Réalisée | 554 hashtags, six Gold, 1 115 documents MongoDB antérieurs ; historique insuffisant pour déclarer un pic ; [guide](batch-analytics.md) |
| 6 — NLP et MLlib | Validée fonctionnellement par groupes | 912 textes analysés, 46 vides, zéro échec ; sentiments 410/266/236 ; cinq groupes MLlib, 522 assignés, silhouette 0,030783 ; 958 enrichis persistés, neuf documents NLP, cohérence et idempotence ; [preuves](nlp-setup.md) |
| 7 — API/dashboard | Implémentée ; qualifications détaillées dans le guide | Neuf tests API et 49 tests Python au total PASS, build TypeScript/Vite PASS ; 21 contrôles HTTP réels PASS. [Résultats réels et checklist graphique](web-setup.md) |
| 8 — Monitoring et nouvelle CI/CD | **Retirée du périmètre final par l’utilisateur** | Aucun Prometheus/Grafana installé, aucun monitoring d’infrastructure ou nouveau pipeline DevOps/CI/CD développé ; configurations existantes conservées |
| 9 — Démonstration et livrables académiques | **Réalisation manuelle par l’utilisateur** | Rapport, PDF, présentation, ZIP et captures de rapport non créés ; checklist et commandes techniques fournies |

## Réserves conservées

- Exécution par groupes, jamais présentée comme une chaîne continue simultanée des quatre technologies ; les gardes refusent un démarrage insuffisamment provisionné.
- NLP : confiance différente de précision ; pas d’évaluation humaine représentative, biais multilingues, troncature, licence de redistribution du modèle non qualifiée. Groupes MLlib exploratoires faiblement séparés, sans catégorie sémantique inventée.
- Réserves de sécurité des JVM/JAR/OS et futur connecteur Spark conservées ; aucun JAR remplacé ni contrôle désactivé.
- Atomicité globale HDFS/MongoDB et reprise après tous les types de crash non garanties.
- Expiration physique HDFS des nouvelles sorties NLP non qualifiée ; aucun effacement de données pendant la mission. Agrégats MongoDB avec TTL et filtre d’expiration API.
- Groupes publics < 5 masqués, données et modèles privés ignorés par Git. Les petits classements/états vides sont réels, sans remplissage fictif.
- Application uniquement locale, sans authentification HTTP utilisateur ; ne pas exposer ses ports sur un réseau. Swagger UI utilise ses ressources statiques CDN par défaut.

## Validation et maintenance

Chaque résultat est classé PASS, FAIL ou NON EXÉCUTÉ selon les preuves. Les premières erreurs d’import, de chemins et les refus mémoire restent archivés dans le runtime privé. Les comptes, volumes, images, baselines et données des phases précédentes sont conservés ; aucun commit ni push automatique.

Les scripts et tests accompagnent les composants. Le workflow sur un nouveau run complet n’a pas été rejoué par une collecte supplémentaire ; la mission finale réutilise les 958 publications existantes. La checklist graphique du guide web distingue les interactions effectivement vérifiées des essais manuels complémentaires. Une fonction écrite ou un build réussi ne suffit pas à la déclarer opérationnelle.
