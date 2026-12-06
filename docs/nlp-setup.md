# NLP et découverte de sujets — phase 6

## État réel au 6 décembre 2026

**NLP calculé et publié réellement par groupes.** Les 958 lignes Silver du run `bluesky-20261205-b` sont enrichies et relues en Parquet. Cinq sujets MLlib sont calculés ; quatre agrégats de sentiment et cinq agrégats de sujets sont publiés dans MongoDB avec deux passes d’upserts cohérentes. L’inférence existante est réutilisée sans recalcul. Les phases 0–5 et leurs preuves sont conservées. L’API et le dashboard de phase 7 utilisent ces collections réelles ; leurs validations sont distinguées dans [le guide web](web-setup.md).

| Vérification | Résultat réel |
| --- | --- |
| Export privé borné des 958 lignes Silver | PASS : 330 156 octets, 46 textes vides |
| Intégrité du transfert | PASS : SHA-256 `0dbb010d44b711351e2d737f4b1377c843ba68d856b9d7a1b160433bdbcf11ce` |
| Poids et tokenizer existants | PASS : empreintes locales identiques aux empreintes LFS officielles ; aucun retéléchargement |
| Inférence CPU hors ligne | PASS : 912 `processed`, 46 `skipped_empty`, zéro échec |
| Résultats | 410 `neutral`, 266 `negative`, 236 `positive` ; aucun sentiment ni score inventé pour les textes vides |
| Reprise après interruption d’écriture | PASS en exécution : reprise des 252 résultats du fichier temporaire cohérent jusqu’à 958, sans recalcul de ces résultats |
| Schéma local, révision, labels et scores | PASS : 958 résultats vérifiés, scores dans [0,1] pour les seuls résultats traités |
| Découverte de sujets Spark MLlib | PASS : API JVM de MLlib qualifiée sans installer NumPy, TF-IDF/KMeans cosinus |
| Résultats MLlib | PASS : 522 assignés, 436 sans vocabulaire suffisant, cinq groupes ; silhouette 0,030783, séparation faible |
| Silver enrichi et deux datasets Gold Parquet | PASS : 958 lignes enrichies, deux Gold écrits puis relus, contenu et effectifs comparés |
| Publication MongoDB et replay idempotent réels | PASS : quatre documents `sentiment_stats`, cinq `topic_stats`, deux passes d’upserts ; comptes reader et hash Gold cohérents |
| Persistance après redémarrage HDFS | PASS : 958 lignes enrichies et Gold relus après arrêt/reprise, même hash logique ; répertoires NLP en 700 |
| Conservation des fichiers manuels et ressources existantes | PASS : empreintes des deux sources manuelles inchangées ; 89 anciens conteneurs toujours présents, images/volumes conservés lors de la reprise Docker |
| Tests ciblés | PASS : 49 tests finaux, dont six tests de runtime NLP, sept tests de sentiment, neuf API et 27 métier/non-régression ; compilation des sources réussie |

Les sept tests du module de sentiment sont conservés et ont été rejoués à la validation finale, sans modifier le fichier manuel. Les cinq prédictions de démonstration antérieures restent conservées, sans refaire l’inférence complète. Tests finaux : **49 PASS** via unittest (API, sentiment, runtime NLP et non-régression métier), incluant un test supplémentaire de réutilisation sans chargement du modèle.

## Résultats et groupes réellement exécutés

| Sujet exploratoire | Publications | Principaux termes publiables |
| --- | ---: | --- |
| 1 | 319 | love, like, time, please, first, thank, art, need, get, best |
| 2 | 34 | one, think |
| 3 | 35 | new, bad, show |
| 4 | 67 | good, see, people, make, thing, game, nice, back, things, time |
| 5 | 67 | even, next, sure, made, chance, data, moment, heard, mario, week |

193 termes retenus, 522 publications assignées, 436 non assignées dont les textes vides. Silhouette cosinus globale **0,030783** : faible séparation, pas de classification thématique supervisée ni de pertinence sémantique garantie. Les termes doivent apparaître dans au moins cinq documents du groupe. Les sentiments gardent leurs effectifs 410/266/236 et les 46 ignorés.

Le calcul MLlib s’exécute seul sur le transfert privé vérifié : plafond Spark 1 024 Mio, admission 2 048 Mio. Ensuite Spark/HDFS joint les sentiments et affectations aux vraies lignes Silver, écrit et relit Parquet sous admission 2 816 Mio. Enfin MongoDB 1 024 Mio + worker Python 256 Mio utilisent l’image Spark existante sans lancer de JVM, admission 2 304 Mio. Le worker relit le reçu des Gold déjà vérifiés et utilise les comptes writer/reader existants. Cette publication séquentielle ne revendique aucune simultanéité Spark/HDFS/MongoDB.

Hash logique Gold/MongoDB : `05c2d781754baa83496b49df11167b67f42c02d605562944f5faf68d463b260f`. MongoDB contient 1 124 documents pour ce run : hashtag_stats 554, trends 554, hourly_metrics 4, daily_metrics 2, pipeline_metrics 1, alerts 0, sentiment_stats 4, topic_stats 5. Les 1 115 documents précédents sont conservés.

| Groupe réussi | Pics réellement observés | Minimum Windows disponible |
| --- | --- | ---: |
| MLlib seul | Spark 542 343 168 octets | 2 679,52 Mio |
| Enrichissement HDFS | NameNode 381 251 584, DataNode 192 991 232, Spark 613 642 240 octets | 1 918,74 Mio |
| Publication Mongo/Python | MongoDB 894 099 456, worker 34 697 216 octets | 2 512,56 Mio |

MongoDB a franchi le seuil d’alerte de 80 %, mais son pic est resté sous 85 % ; aucune violation/OOM signalée dans ces groupes réussis. Les essais antérieurs refusés restent archivés : import NumPy absent, chemin local initialement interprété en HDFS (corrigé par `file://`), réserve Windows insuffisante et arrêt préventif d’un premier essai combiné. Ils ne sont pas transformés en PASS.

## Modèle et exécution

Modèle : `cardiffnlp/twitter-xlm-roberta-base-sentiment`, révision immuable `f2f1202b1bdeb07342385c3f807f9c07cd8f5cf8`. Environnement existant `%LOCALAPPDATA%\SocialTrend-Analytics\nlp\venv` : Python 3.11.9, Torch 2.15.0+cpu, Transformers 5.24.1, SentencePiece 0.2.3, Safetensors 0.8.0, Protobuf 7.36.2. Les versions effectives ont été relues ; aucune réinstallation. Le `pip check` PASS antérieur est conservé.

| Artefact | SHA-256 vérifié |
| --- | --- |
| `pytorch_model.bin` | `93316a86051c359748c5d5453e7660c69a21a57cfb477892f95f539e3e171196` |
| `sentencepiece.bpe.model` | `cfc8146abe2a0488e9e2a0c56de7952f7c11ab059eca145a0a727afce0db2865` |

Poids/tokenizer vérifiés contre les métadonnées officielles de la révision ; les empreintes de configuration sont inventoriées localement. `local_files_only=True`, `trust_remote_code=False`, `weights_only=True`, télémétrie Hugging Face désactivée, CPU/deux threads, lots de quatre, troncature à 128 tokens. Aucun texte n’est envoyé à une API externe. Le module manuel `sentiment.py` est réutilisé sans modification.

Les résultats portent statut, label nullable, score nullable, modèle, révision, horodatage UTC et statut de langue. `und` reste inconnu ; une langue hors des huit langues de fine-tuning est signalée, sans supposer une qualité équivalente. Le score est une confiance du modèle, pas une précision mesurée. Aucune évaluation humaine représentative des 912 textes n’a été réalisée.

Comptes réels des statuts de langue sur les 958 lignes : **681** dans les langues de fine-tuning, **208** inconnues déclarées, **69** hors langues de fine-tuning. Ces statuts sont conservés dans le Silver enrichi ; aucune langue n’est devinée pour les valeurs inconnues.

Les sources officielles consultées sont la [carte du modèle à la révision utilisée](https://huggingface.co/cardiffnlp/twitter-xlm-roberta-base-sentiment/blob/f2f1202b1bdeb07342385c3f807f9c07cd8f5cf8/README.md) et [ses métadonnées d’artefacts](https://huggingface.co/api/models/cardiffnlp/twitter-xlm-roberta-base-sentiment/revision/f2f1202b1bdeb07342385c3f807f9c07cd8f5cf8?blobs=true). La licence n’est pas indiquée dans les métadonnées de carte vérifiées : **redistribution et qualification de licence non acquises**. Les champs d’avis PyPI des cinq dépendances vérifiées étaient vides ; cela ne constitue ni un audit exhaustif ni une garantie d’absence de vulnérabilités. Les réserves antérieures Python, Spark, Hadoop et MongoDB restent applicables.

## Méthode MLlib qualifiée localement

`services/socialtrend/nlp_job.py` prépare une tokenisation Unicode, les stopwords des neuf langues disponibles sélectionnées dans Spark, CountVectorizer (1 000 termes maximum, fréquence documentaire minimale 5, maximale 95 %), TF-IDF, normalisation L2 et KMeans cosinus (k=5, seed=42, dix itérations maximum). Les documents sans vocabulaire retenu restent explicitement non assignés. Le seuil maximal évite les termes présents dans tout le corpus, d’IDF nulle.

L’API Java MLlib est appelée par la passerelle existante de PySpark, sans ajout de bibliothèque et sans remplacement de JAR. Cette correction remplace l’import Python MLlib dépendant de NumPy, absent de l’image, et **a été qualifiée en exécution dans le groupe Spark seul**. Les méthodes et langues ont été contrôlées dans les sources officielles [CountVectorizer](https://github.com/apache/spark/blob/v3.5.10/mllib/src/main/scala/org/apache/spark/ml/feature/CountVectorizer.scala) et [StopWordsRemover](https://github.com/apache/spark/blob/v3.5.10/mllib/src/main/scala/org/apache/spark/ml/feature/StopWordsRemover.scala). Les stopwords arabes ne sont pas fournis par cette API ; le corpus multilingue peut donc former des groupes de langues plutôt que des catégories sémantiques.

Les sorties prévues contiennent effectifs, dix termes représentatifs au maximum, poids et silhouette cosinus ; aucune catégorie sémantique n’est fabriquée. Ne publier que les groupes d’au moins cinq documents et les termes présents dans au moins cinq documents du groupe. La silhouette mesure la séparation des clusters, pas leur pertinence métier.

## Ressources, pause et incidents

La pause temporaire de Docker Desktop a été expressément autorisée après vérification : 89 conteneurs arrêtés, politiques de redémarrage `no`. `docker desktop stop --timeout 60`, puis inférence, puis `docker desktop start --timeout 90` ont été exécutés. Docker est de nouveau accessible. Aucun réglage Windows/WSL, aucune image, aucun volume ni ancien TP n’a été modifié ; tous les conteneurs sont arrêtés à la clôture de cet essai.

| Mesure réelle | Valeur |
| --- | --- |
| Admission de l’inférence reprise, trois échantillons | 5 102,90 / 5 172,62 / 5 187,35 Mio Windows |
| Plafond expérimental hôte / admission conservée | 3 584 / 4 608 Mio, soit 4,5 Gio à l’admission |
| Pic working set / pic mémoire privée, dernière tentative | 1 063,77 / 1 792,02 Mio |
| Minimum Windows disponible pendant cette tentative | 4 070,49 Mio |
| Temps écoulé / CPU de cette tentative reprise | 55,734 / 101,5 secondes ; ne comprend pas l’essai initial interrompu |
| Première tentative d’inférence | Écriture atomique refusée temporairement par Windows ; 248 résultats engagés et 252 dans le fichier temporaire cohérent |
| Première tentative MLlib, pics NameNode/DataNode/Spark | 337,31 / 162,60 / 378,82 Mio ; essais non simultanés au NLP, aucun résultat MLlib validé |
| Refus progressif avant la seconde tentative MLlib | 2 812,97 Mio disponibles, contre 2 816 Mio requis |
| Dernier relevé Windows / disque C: | 2 735,79 Mio / 138,591 Gio libres |
| Dernière mémoire Docker disponible de la garde | 6 975,91 Mio, swap nul, pression `some/full` nulle |

La reprise tolère les refus transitoires d’écriture avec douze tentatives bornées ; une erreur permanente remonte. Un fichier temporaire n’est repris que s’il référence le même transfert et la même révision, en préservant tous les résultats déjà engagés. Les deux tentatives et leurs journaux restent archivés.

Les seuils Spark/HDFS restent **2 816 Mio Windows et Docker**, et le scénario historique simultané avec MongoDB garde **3 840 Mio** à froid ; réserve incrémentale Spark **2 048 Mio**. Le nouveau groupe de publication sans JVM utilise **2 304 Mio** pour MongoDB + Python + marge, sans modifier le seuil du scénario simultané. La surveillance des groupes reste celle déjà qualifiée : alerte 80 %, qualification sous 85 %, arrêt préventif 90 %, réserves et protections OOM conservées. L’inférence s’arrête si sa qualification mémoire atteint 85 % du plafond ou si Windows descend à 1 152 Mio. Les pics échantillonnés ne garantissent pas une consommation future.

Exceptions disque expressément autorisées pour les phases 6–7 : Spark **10 Gio/garde 9,9**, MongoDB **11 Gio/garde 10,9** ; baselines historiques respectives **157 154 578 432** et **157 614 321 664 octets**, réserve de 12 Gio inchangées. Le nouveau lanceur applique ces exceptions, les lanceurs normaux restent inchangés. L’environnement NLP existant représente **2 035 163 006 octets**, inventoriés séparément ; la variation globale C: n’est pas entièrement attribuable au projet. L’enveloppe supplémentaire API/frontend/Node de **1 Gio** est autorisée mais n’a pas été utilisée pour une installation.

Vérification finale de la garde disque : **PASS**, 138,598858 Gio libres, variation globale Spark 7,762749 Gio et MongoDB 8,190918 Gio, sous les deux seuils autorisés. Les petites variations entre relevés sont conservées, sans réinitialiser les baselines.

## Protection des données et reprise

Le transfert privé contient seulement les cinq champs nécessaires : `post_id`, `event_id`, `text`, `language`, `published_at`, maximum 8 Mio. Il est exclu de Git avec les états, journaux et résultats. `chmod(600)` est appliqué depuis le conteneur ; son application sur un bind mount NTFS ne constitue pas une preuve de restriction ACL Windows. Le répertoire local doit rester réservé au compte Windows et ne pas être partagé.

Les copies de texte et états dérivés relèvent de la rétention Silver 48 h ; les agrégats, sept jours. L’expiration automatique HDFS de ces nouvelles sorties n’est pas validée. Le lanceur historique de rétention ne parcourt pas encore les chemins NLP : aucune garantie de suppression automatique n’est revendiquée. Aucun effacement n’a été effectué. Les transferts privés et sorties NLP doivent être inventoriés lors de la revue d’expiration autorisée, sans conservation indéfinie. Les nouvelles collections MongoDB utilisent `expires_at` et TTL ; l’API exclut les agrégats expirés sans attendre le passage du moniteur TTL.

Commandes de reprise depuis la racine, **seulement après admission des gardes**, sans répéter l’inférence terminée :

```powershell
python scripts/intelligence.py --mode topics --run-id bluesky-20261205-b
python scripts/intelligence.py --mode enrich --run-id bluesky-20261205-b
# Uniquement si l'enrichissement est PASS et ses sorties sont contrôlées :
python scripts/intelligence.py --mode publish --run-id bluesky-20261205-b
python scripts/intelligence.py --mode verify --run-id bluesky-20261205-b
python -m unittest discover -s tests -p test_nlp_runtime.py -v
```

Ces commandes servent de référence ; les preuves actuelles rendent inutile le recalcul de l’inférence ou des sujets. Preuves privées : `data/business/bluesky-20261205-b/nlp-*.json`, `inference-state.json`, `infrastructure/runtime/nlp/`. Essais historiques conservés : `biz-1796516201897676200` (export PASS), `biz-1796517105741584400` (import MLlib FAIL), `biz-1796517659694340500` (refus mémoire). Essais réussis actuels : `biz-1796519640382544400` (MLlib), `biz-1796519718575022600` (HDFS), `biz-1796519918303731900` (MongoDB). Ne pas copier les données de ces répertoires dans Git.

## Fichiers et contrôles Git

L’[inventaire final complet](web-setup.md#inventaire-exact-des-fichiers) distingue les dix fichiers modifiés, 35 créés et deux fichiers manuels antérieurs. Dans le publieur `services/socialtrend/mongo.py`, la liste des collections NLP est passée explicitement ; la liste autorisée par défaut des phases précédentes reste inchangée.

Les fichiers manuels déjà présents et non suivis `services/socialtrend/sentiment.py` et `tests/test_sentiment.py` sont conservés octet pour octet. L’absence de saut de ligne final dans une source manuelle est signalée par l’audit des nouveaux fichiers, sans correction pour préserver cette empreinte. Aucun secret ni dataset n’est ajouté à Git ; exclusions des transferts et états vérifiées avec `git check-ignore`. `git diff --check` est PASS, aucun commit ni push.
