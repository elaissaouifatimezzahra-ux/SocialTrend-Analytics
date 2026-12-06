# API

API FastAPI en lecture seule des agrégats MongoDB via le compte reader existant. Routes et projections explicites dans `app.py` et `repository.py`, dépendances Windows/Python 3.11 verrouillées avec hashes dans `requirements.lock`.

Voir [installation, lancement, contrat HTTP et validation](../../docs/web-setup.md) et [gouvernance](../../docs/data-governance.md). Aucun texte ni identifiant individuel exposé ; aucune modification de donnée via HTTP. Démarrage depuis la racine avec `scripts/start-web.ps1`.
