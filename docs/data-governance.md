# Gouvernance des données

## Portée et état

Politique de conception pour un projet académique utilisant des publications publiques réelles. Aucune collecte n’est effectuée pendant l’initialisation. Les mesures décrites devront être implémentées et vérifiées avant utilisation. Le caractère public d’une publication ne vaut pas autorisation générale de conservation ou de redistribution.

## Finalité et minimisation

Limiter les traitements à l’analyse de tendances, de hashtags, de sentiments et de thèmes à l’échelle de groupes de publications. Éviter le profilage individuel et les inférences de caractéristiques sensibles. Avant collecte, documenter la finalité précise, le périmètre, les conditions de la source, les obligations applicables et les validations académiques nécessaires.

Ne collecter que les champs nécessaires aux traitements autorisés : identifiant technique, temps, texte utile, langue et hashtags selon le contrat à définir. Exclure par défaut les médias, coordonnées, informations de profil et enrichissements externes. Le texte libre peut lui-même contenir des données personnelles ; une zone « brute » doit donc rester minimisée et privée.

Un identifiant pseudonymisé peut rester réidentifiable. Ne pas qualifier d’anonymes des données permettant de retrouver une publication ou un auteur.

## Cycle de vie

| Étape | Règle de conception et validation attendue |
| --- | --- |
| Collecte | Filtrage et débit bornés, champs autorisés documentés, pas de capture exhaustive par défaut |
| Transport | Topics à rétention limitée, accès restreint, pas de texte personnel dans les logs d’erreur |
| Stockage | HDFS et MongoDB privés, persistance isolée, inventaire des copies et checkpoints |
| Analyse | Agrégation privilégiée, résultats NLP présentés comme estimations avec limites et biais |
| Consultation | Dashboard centré sur des agrégats ; éviter extraits identifiants et groupes trop petits, seuil à définir |
| Reporting | Exports relus, sans données personnelles ; ne pas publier automatiquement les résultats |
| Expiration | Durées par zone à valider avant collecte, suppression testée sur le seul périmètre explicitement autorisé du projet |

Les durées exactes pour Kafka, HDFS, MongoDB, rejets, checkpoints, caches, exports et sauvegardes ne sont pas encore fixées. La collecte ne doit pas commencer sans ces règles et un budget disque. Les futures opérations d’expiration devront être expressément autorisées et ne toucher aucune ressource existante d’un autre projet.

**Application autorisée aux phases 3–5, 5 décembre 2026 :** Kafka/Bronze 24 h, Silver 48 h, Gold et agrégats MongoDB sept jours. Collecte publique de tendances, limitée à 1 000 événements et cinq minutes, sans redistribution ni profilage ; contrat minimisé, HMAC et réserves dans [le contrat métier](data-contracts.md). L’expiration des seuls snapshots métier marqués est autorisée, avec exclusion des données techniques. Checkpoints, rejets sans contenu et preuves sont limités aux exécutions bornées, inventoriés avec revue après sept jours ; leur effacement reste une procédure explicite, aucune collecte permanente autorisée. Les éventuelles obligations ou validations institutionnelles supplémentaires ne sont pas réputées acquises. Les limites de rétractation des snapshots antérieurs sont décrites dans [le pipeline](streaming-pipeline.md).

## Modifications et suppressions à la source

Étudier les événements de modification et de suppression fournis par Jetstream, leur portée et leurs limites. Définir comment retrouver les copies, invalider les résultats concernés et recalculer les agrégats si nécessaire. Documenter les limites de propagation aux fichiers Parquet, checkpoints et sauvegardes ; ne pas promettre un effacement automatique avant validation.

## Secrets et contrôle d’accès

- Garder les secrets dans une configuration locale ignorée ou un mécanisme adapté lors du déploiement ; ne jamais les placer dans le code, les notebooks, les logs ou les images.
- `.env.example` doit rester fictif. Les variables `VITE_*` sont destinées au client et ne doivent contenir aucun secret.
- Prévoir les droits minimaux, l’authentification et des ports exposés uniquement lorsque nécessaires. Définir la protection du transport si le flux sort du périmètre local de confiance.
- Ne pas exposer MongoDB, HDFS, Kafka, Grafana ou leurs interfaces d’administration publiquement par défaut.
- Vérifier les fichiers avant toute publication : `.gitignore` n’efface pas un fichier déjà suivi et ne détecte pas tous les secrets.

## Dépôt public et traçabilité

Ne jamais publier de données personnelles ou de secrets, y compris dans les tests, captures, rapports et historiques Git. Le dossier `data/` conserve uniquement son README dans Git ; données et poids de modèles sont exclus. Ne pas créer de données fictives pendant l’initialisation.

Avant tout futur téléchargement de modèle ou usage de données, vérifier les conditions d’utilisation, les licences et les contraintes de redistribution. Consigner source, période, filtres, version des schémas, versions des modèles et paramètres de calcul sans exposer de contenu personnel.

Si une fuite est découverte, interrompre la publication, signaler clairement le périmètre, révoquer les secrets concernés et convenir de la correction. Ne pas réécrire automatiquement l’historique Git ni supprimer des ressources sans instruction explicite.
