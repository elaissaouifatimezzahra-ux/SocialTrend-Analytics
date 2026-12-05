# Infrastructure MongoDB

Configuration standalone isolée de la tâche 2.4. Voir [les preuves, limites et procédures](../../docs/mongodb-setup.md).

- `mongod.conf` : authentification, cache WiredTiger, connexions et diagnostics bornés.
- `start.sh`, `storage-guard.sh`, `init.js` : stockage dédié, refus des états inconnus/partiels, initialisation unique et rôles minimaux.
- `prepare-secrets.ps1`, `connection.js`, `console.js` : secrets locaux privés et consoles authentifiées sans password dans les arguments.
- `start-mongodb.ps1`, `disk-guard.ps1` : gardes mémoire/disque et lancement ciblé ; budget exceptionnel MongoDB 3 Gio, seuil prudent 2,9 Gio, réserve hôte 12 Gio, baseline historique conservée.
- `healthcheck.js` : vraie lecture authentifiée avec le compte lecteur.
- `validate.js`, `snapshot.js` : documents synthétiques isolés, contrôles d’accès et preuves de persistance ; aucun schéma métier final.
- `tcp_proxy.py`, `open-compass.ps1` : accès Compass facultatif sur localhost, image Python déjà disponible, profil et secrets locaux exclus de Git.

Ne pas supprimer le volume, remettre le marqueur à zéro ou régénérer les credentials d’un stockage existant. Les futurs traitements métier ne sont pas implémentés ici.
