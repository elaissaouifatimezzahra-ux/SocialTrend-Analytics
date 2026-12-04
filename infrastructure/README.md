# Infrastructure

La mission **2.1** couvre le NameNode, un DataNode HDFS A et le proxy Nginx d’administration autorisé. **18 critères techniques PASS le 4 décembre 2026**, trois services healthy au dernier contrôle, données et volumes conservés. L’interface [localhost:19870](http://localhost:19870) passe uniquement par le proxy ; aucun port HDFS n’est publié directement. Consulter [les résultats, réserves et commandes](../docs/hdfs-setup.md).

| Chemin | Responsabilité |
| --- | --- |
| `compose.yaml` | Projet `socialtrend-a`, profils `hdfs`, `admin` et `kafka`, backend interne et edge distinct pour le seul proxy |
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

Les réserves de sécurité des paquets et les limites de sortie du réseau edge sont documentées ; ces validations ne garantissent pas la sécurité d’une exposition publique. Aucun service Spark, MongoDB, NLP, API, frontend, YARN ou MapReduce configuré pour SocialTrend. L’archive JDK reste hors Git dans `infrastructure/runtime/jdk/`.

Ne jamais modifier, arrêter ou supprimer les conteneurs, réseaux et volumes des autres projets. Aucun nettoyage global Docker, `down -v`, nom global de conteneur ou changement WSL. Voir [l’architecture](../docs/architecture.md) et [les tests des gardes](../tests/infrastructure/test_hdfs_storage_guard.py).
