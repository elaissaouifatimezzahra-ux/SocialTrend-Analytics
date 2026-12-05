# Contrats métier version 1.0

Définition exécutable et validation stricte dans `services/socialtrend/contracts.py`. Aucun événement brut, URI AT, DID, rkey, CID, média ou profil conservé. Les champs supplémentaires sont rejetés.

| Champ | Type / règle |
| --- | --- |
| schema_version | chaîne `1.0` |
| source | chaîne `bluesky-jetstream-v2` |
| run_id | identifiant technique `[A-Za-z0-9-]{1,40}` |
| post_id | HMAC-SHA256 hexadécimal, identité stable du post |
| event_id | HMAC-SHA256 hexadécimal, identité + séquence + opération |
| operation | create / update / delete |
| event_time | date serveur UTC normalisée avec microsecondes |
| published_at | date déclarée UTC ; date de l’événement pour une suppression |
| text | NFKC, espaces normalisés, substitutions d’identifiants/liens, maximum 1 000 caractères ; vide pour delete |
| language | langue déclarée en minuscules, `und` si absente ou invalide |
| hashtags | liste triée et unique, NFKC/casefold, maximum 20, 64 caractères par tag |

Minimisation heuristique, pas anonymisation : les noms dans le texte, les hashtags et les horodatages peuvent permettre de retrouver la source. Pas de profilage ni d’enrichissement individuel. Les données restent privées ; Git ne contient que contrats, code et tests synthétiques explicitement identifiés.

## Contrats analytiques et future API

MongoDB ne reçoit que des agrégats : `run_id`, `_id` déterministe, `schema_version`, `expires_at` BSON UTC et contenu analytique. `hashtag_stats` contient hashtag/count ; `hourly_metrics` et `daily_metrics` period/count UTC ; `trends` hashtag/status et observations de la méthode quand disponibles ; `alerts` type de pic et seuils si détection réelle ; `pipeline_metrics` qualité, totaux, périodes minute, langues et version de traitement. Les Parquet Gold portent aussi `processed_at`.

Les futurs endpoints FastAPI pourront filtrer par run/période, paginer avec limite serveur et lire ces seules collections avec le rôle reader. Aucun endpoint ni contrat HTTP opérationnel n’est revendiqué. Ne pas afficher les textes ni des sous-groupes trop petits sans validation complémentaire de gouvernance.

En version 1, `processed_at` Gold est la référence stable du run (début du workflow), conservée lors d’une reprise. Les instants physiques propres à un job figurent dans les preuves `processing_started_at` / `processing_completed_at` lorsqu’elles sont produites par le code final et dans les journaux horodatés. L’extraction textuelle des hashtags est conservatrice (`\w`) et ne garantit pas une reproduction exhaustive des facettes richtext de Bluesky.

## Enrichissement NLP futur, non rempli

Les futurs enregistrements de `silver/enriched_posts` devront référencer post_id/event_id et ajouter `nlp_status`, `sentiment` nullable, `sentiment_score` nullable, `topic` nullable, modèle/version, langue et date d’inférence. Valeur initiale conceptuelle : `not_processed`, sans score inventé. Les collections `sentiment_stats`, `topic_stats`, `reports` restent des contrats réservés : même enveloppe d’agrégat, périodes UTC, versions de modèles et statuts explicites. Aucun modèle, aucune collection de faux résultats ni inférence exécutée pendant ces phases.
