# Infrastructure

La mission **2.1** couvre le NameNode, un DataNode HDFS A et le proxy Nginx d’administration autorisé. **18 critères techniques PASS le 4 décembre 2026**, trois services healthy au dernier contrôle, données et volumes conservés. L’interface [localhost:19870](http://localhost:19870) passe uniquement par le proxy ; aucun port HDFS n’est publié directement. Consulter [les résultats, réserves et commandes](../docs/hdfs-setup.md).

| Chemin | Responsabilité |
| --- | --- |
| `compose.yaml` | Projet `socialtrend-a`, profils `hdfs`, `admin`, `kafka`, `spark` et `spark-admin` ; calculs internes, proxies seuls sur backend/edge |
| `spark/` | Image dédiée, artefacts verrouillés, scripts de build/soumission et jobs synthétiques ; validation A réussie, intégrations B/C/D bloquées par la RAM |
| `kafka/` | Configuration KRaft, cluster ID stable, gardes de stockage, démarrage, healthcheck et création vérifiée des topics |
| `hdfs/Dockerfile` | Base Hadoop locale par digest, remplacement du JDK dans la seule image dérivée, SHA-256 fixe |
| `.dockerignore` | Contexte de build limité au Dockerfile et à l’archive JDK autorisée |
| `hdfs/config/` | XML HDFS et journalisation console bornée par Docker |
| `hdfs/proxy/nginx.conf` | Relais HTTP à destination fixe NameNode, sous utilisateur non-root, sans proxy ouvert |
| `hdfs/scripts/start-hdfs.sh` | Préparation du volume et démarrage au premier plan sous l’utilisateur Hadoop |
| `hdfs/scripts/storage-guard.sh` | Protection contre reformatage, volume étranger ou initialisation partielle |
| `hdfs/scripts/healthcheck.sh` | Contrôles HTTP/JMX sans JVM supplémentaire |
| `hdfs/scripts/init-lake.sh` | Initialisation idempotente des seuls répertoires du Data Lake |
| `hdfs/scripts/verify-storage.sh` | Petit fichier technique et vérification SHA-256, sans écrasement |

Depuis la racine du dépôt, validation sans création de ressource :

```powershell
docker compose --project-name socialtrend-a --file infrastructure/compose.yaml --profile hdfs config --quiet
```

Compose épingle Hadoop conservé et **Nginx 1.30.8-alpine-slim amd64** par digest, avec `pull_policy: never`. La finalisation ne reconstruit pas Hadoop. Le bootstrap passe à `setpriv` puis `dumb-init` sous UID 1000 pour transmettre les signaux sans capacité supplémentaire. Le proxy sous 101:101 est optionnel : activer `hdfs` et `admin` pour l’administration, `hdfs` seul sans proxy. Seuils Windows : **1,875 / 1,9375 Gio** ; mémoire conteneurs **896 / 960 Mio**. Voir [les neuf tests d’intégration opt-in](../tests/infrastructure/test_hdfs_admin_proxy.py).

La tâche **2.2 Kafka** est réalisée et testée : **22 critères PASS**, 10 tests locaux et 7 méthodes d’intégration Kafka PASS après corrections ciblées. Le profil `kafka` démarre uniquement le broker/controller, sans port Windows ; consulter [le guide Kafka](../docs/kafka-setup.md) pour seuils, commandes, rétentions et réserves du patch JVM. Ne pas arrêter HDFS pour ces commandes.

Les réserves de sécurité des paquets et les limites de sortie du réseau edge sont documentées ; ces validations ne garantissent pas la sécurité d’une exposition publique. Aucun service NLP, API, frontend, YARN ou MapReduce configuré pour SocialTrend. L’archive JDK reste hors Git dans `infrastructure/runtime/jdk/`.

La tâche 2.3 réutilise `socialtrend/spark:3.5.10-python311` et valide local[2], Parquet HDFS, Streaming Kafka/reprise et UI. [Bilan, commandes et gardes](../docs/spark-setup.md) : **27 PASS en validation séquentielle**, pas de validation simultanée sous la garde de 4,4375 Gio. Le tmpfs privé Spark impose `exec` pour Snappy, tout en conservant 0700, `nosuid,nodev` et ses limites. Le proxy UI réutilise l’image Nginx, dans un conteneur à 64 Mio, sans recréer celui de HDFS ; 127.0.0.1:14040 uniquement pendant démonstration. HDFS/proxy et Kafka repris, Spark/proxy UI arrêtés après les jobs. Aucun service MongoDB ou composant métier ajouté.

Ne jamais modifier, arrêter ou supprimer les conteneurs, réseaux et volumes des autres projets. Aucun nettoyage global Docker, `down -v`, nom global de conteneur ou changement WSL. Voir [l’architecture](../docs/architecture.md) et [les tests des gardes](../tests/infrastructure/test_hdfs_storage_guard.py).

La tâche **2.4 MongoDB** ajoute le profil `mongodb` et son volume isolé, avec authentification obligatoire et cache/ressources bornés. Le profil `mongodb-admin` active uniquement sur demande l’accès Compass local via l’image Python déjà disponible. [Responsabilités des fichiers](mongodb/README.md), [preuves, commandes et réserves](../docs/mongodb-setup.md) ; aucun composant métier, replica set ou intégration complète 2.5 ajouté.
