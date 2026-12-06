# Application locale — FastAPI et dashboard

## Architecture et sécurité

MongoDB → compte `socialtrend_reader` → FastAPI → React/TypeScript/ECharts. Le dashboard affiche les snapshots déjà publiés ; son démarrage ne lance ni collecte ni inférence. Les traitements lourds restent séparés de la consultation.

L’API lit exclusivement les collections d’agrégats MongoDB. Aucun endpoint n’expose texte, `post_id`, `event_id`, `_id` ou secret. Projection explicite des champs, limite de lecture 5 000 agrégats, pagination 1–100 et export maximal 1 000 lignes. Les groupes de moins de cinq documents sont masqués, y compris langues et buckets temporels ; les tendances sont limitées aux hashtags publiables. Cela explique la différence entre le nombre global de hashtags distincts et le classement affiché.

Authentification SCRAM du lecteur existant, mot de passe lu depuis le fichier privé existant, jamais dans une URL ni variable Vite. API liée à `127.0.0.1:18000`, dashboard à `127.0.0.1:15173`, relais MongoDB conservé à `127.0.0.1:27018`. CORS limité aux deux origines localhost/127.0.0.1 du dashboard ; hôtes HTTP autorisés explicitement, réponses sans cache, `nosniff`, aucune chaîne de connexion retournée en erreur. Ce service local n’a pas d’authentification utilisateur HTTP : ne pas l’exposer sur le réseau. Les autres programmes du même compte Windows peuvent accéder aux ressources locales ; localhost n’isole pas les utilisateurs de la machine.

Le dashboard compilé est servi par un petit serveur statique Python, avec CSP limitant les connexions à l’API locale et listing des répertoires interdit. Node sert uniquement à compiler. Swagger natif est disponible ; son interface charge par défaut les ressources statiques de Swagger UI depuis le CDN configuré par FastAPI, qui nécessite Internet. Les données d’API restent locales ; `/openapi.json` reste consultable sans ces ressources.

## Installation reproductible

Prérequis : Windows, Python 3.11, Docker Desktop accessible, images et volumes SocialTrend déjà qualifiés, secrets MongoDB existants. Aucune reconstruction d’image requise. Les scripts ne configurent pas Windows/WSL et ne touchent pas aux anciens TP.

```powershell
Set-Location C:\Users\ep\Documents\SocialTrend-Analytics
# Déjà exécuté et qualifié sur ce poste ; inutile de réinstaller pour consulter :
python scripts/setup-web.py
```

Le bootstrap utilise `services/api/requirements.lock` avec hashes PyPI, l’archive officielle Node 24.22.3 avec SHA-256 officiel, et `frontend/package-lock.json` avec intégrités npm. Environnement séparé sous `infrastructure/runtime/web/`, aucun changement du Python NLP ni du PATH système. À partir du lock existant, les versions transitives ne sont pas résolues de nouveau. Les roues API sont destinées à Windows amd64/Python 3.11 ; le lock n’est pas présenté comme multiplateforme.

Versions de référence effectivement installées : FastAPI 0.165.0, Uvicorn 0.42.0, PyMongo 4.20.2, dnspython 2.9.2, React/React DOM 19.3.1, TypeScript 7.0.2, Vite 8.4.0, plugin React 6.3.0, ECharts 6.1.0, Node 24.22.3/npm 11.19.1. Les versions transitives et hashes sont dans les deux locks. Les avis PyPI par version et `npm audit` étaient sans alerte lors de l’installation ; ce contrôle ne remplace pas un audit exhaustif. Le client de test HTTPX 0.28.1 fonctionne, mais Starlette annonce sa dépréciation au profit de HTTPX2 : réserve de maintenance, aucun remplacement silencieux.

L’enveloppe cumulée autorisée de 1 Gio inclut archive Node, installation, roues, caches npm et `node_modules` ; mesure initiale **552 454 189 octets**, build final à inventorier. L’environnement NLP est compté séparément, les baselines Spark/Mongo et la réserve disque de 12 Gio restent intactes. Le script refuse les avis signalés et les dépassements ; il ne nettoie aucun cache automatiquement.

## Compilation et tests

```powershell
$NodeDir=(Resolve-Path infrastructure/runtime/web/node-v24.22.3-win-x64).Path
$env:PATH="$NodeDir;$env:PATH" # uniquement la session PowerShell courante
& "$NodeDir/node.exe" "$NodeDir/node_modules/npm/bin/npm-cli.js" --prefix frontend run build
& infrastructure/runtime/web/venv/Scripts/python.exe -m unittest discover -s tests -p test_api.py -v
python -m unittest discover -s tests -p test_nlp_runtime.py -v
```

Les tests API utilisent uniquement des fixtures synthétiques identifiées, absentes du code de l’application. Ils vérifient routes, schéma OpenAPI, pagination, UTC et bornes, confidentialité, petits groupes, erreurs MongoDB, CSV et prévention des formules, CORS et expiration. Les tests en mémoire ne remplacent pas les contrôles réels sur MongoDB.

## Démarrage et arrêt

```powershell
.\scripts\start-web.ps1
python scripts/web.py status
Start-Process 'http://localhost:15173'
Start-Process 'http://localhost:18000/docs'
.\scripts\stop-web.ps1
```

Le lanceur réutilise le MongoDB 1 024 Mio déjà qualifié et son relais 64 Mio. Il n’efface/recrée aucun volume, vérifie les ports et exige l’absence de traitements concurrents SocialTrend. Les processus API/serveur statique sont masqués, journaux privés. Arrêt ciblé des seuls processus possédés et services démarrés par cette session ; MongoDB reçoit l’arrêt Docker contrôlé. Les processus web en lecture seule sont terminés sur Windows sans garantie de drainage de toutes les requêtes en vol. Aucun PID arbitraire d’une autre application n’est arrêté.

Budget de consultation à froid : MongoDB 1 024 + relais 64 + API native 384 + serveur statique natif 64 + marge 1 024 + navigateur 512 = **3 072 Mio Windows** ; **2 112 Mio Docker** (services conteneurisés + marge). Ce sont des plafonds/admissions, pas des consommations mesurées. Les réserves progressives sont vérifiées après MongoDB et avant les processus natifs ; une admission initiale ne garantit pas un démarrage réussi si WSL/Windows consomment davantage entre-temps.

Surveillance des cgroups existante, pics et événements OOM conservés : avertissement à 80 %, qualification refusée à 85 %, réserve minimale Windows/Docker 1 152 Mio, swap/pression surveillés. Les pics working set/mémoire privée des processus natifs sont suivis séparément, sans les confondre avec des limites de conteneurs. En cas d’échec, les services démarrés sont arrêtés et la cause enregistrée dans `infrastructure/runtime/web/`. Ne pas forcer un démarrage hors garde.

## Contrat HTTP

| Endpoint GET | Contenu |
| --- | --- |
| `/health` | Ping et lecture authentifiée réelle, 503 si MongoDB indisponible |
| `/api/runs` | Au maximum 100 runs publiés non expirés, plus récent en premier |
| `/api/overview` | KPI globaux du run |
| `/api/hashtags` | Classement public et paginé |
| `/api/trends` | Statuts calculés des hashtags publiables |
| `/api/timeline`, `/api/daily` | Buckets horaires/journaliers UTC |
| `/api/languages` | Langues déclarées, groupes ≥ 5 |
| `/api/sentiments` | Sentiments estimés et textes ignorés |
| `/api/topics` | Sujets exploratoires, mots et qualité MLlib |
| `/api/alerts` | Alertes réellement produites ; vide si historique insuffisant |
| `/api/pipeline` | Qualité et statistiques métier, sans santé d’infrastructure |
| `/api/reports` | Synthèse du run pour reporting |
| `/api/export/{kind}.csv` | Export agrégé UTF-8, mêmes règles de confidentialité |
| `/api/data/{kind}` | Alias générique documenté des lectures ci-dessus |
| `/docs`, `/openapi.json` | Documentation Swagger et schéma HTTP |

Paramètres : `run_id`, `page`, `limit`. Sans `run_id`, sélection du dernier snapshot publié non expiré. `since` et `until` avec fuseau explicite s’appliquent aux **débuts des buckets** sur `timeline`/`daily`, bornes inclusives ; refus 422 sur les autres agrégats afin de ne pas simuler un recalcul sur des données individuelles. Les KPI restent ceux du run complet. Un intervalle vide retourne zéro agrégat. Les séries temporelles suppriment aussi les petits buckets ; leur somme peut différer du total global.

## Pages et démonstration manuelle

Navigation par ancres : Overview, Trending Hashtags, Sentiment Analysis, Topic Discovery, Timeline Analytics, Alerts, Reports, Data Quality and Pipeline Statistics. Design Navy Blue Premium, affichage responsive, graphiques ECharts SVG avec tooltips, sélecteur de run, limites par page, boutons précédent/suivant, export et actualisation. Aucun jeu de données embarqué ni fallback fictif.

Checklist à réaliser manuellement après démarrage sous garde :

- Ouvrir le dashboard et Swagger, vérifier le dernier run et le badge snapshot ; ne pas attendre un flux continu.
- Parcourir les huit pages et utiliser le retour navigateur ; vérifier navigation et graphiques.
- Hashtags : constater le masquage des groupes < 5, sans classement artificiellement complété.
- Sentiments : vérifier les trois effectifs et les 46 textes vides si la publication NLP est PASS ; la confiance n’est pas la précision.
- Sujets : vérifier les effectifs, mots et avertissement sur la faible séparation ; ne pas inventer de catégories.
- Timeline : sélectionner la période de décembre, puis une période vide, puis réinitialiser. Vérifier les labels UTC.
- Choisir une ligne par page sur Sujets/Sentiments ; parcourir les pages, revenir, changer le run si plusieurs runs réellement publiés existent.
- Alerts : vérifier le message d’historique insuffisant lorsque la liste est vide.
- Reports : télécharger les CSV, vérifier le contenu agrégé sans texte ni identifiants individuels ; vérifier aussi le bouton d’export global de page.
- Actualiser : confirmer la relecture du snapshot, sans collecte automatique.
- Tester une largeur mobile, le menu et la lisibilité des tableaux ; inspecter les tooltips et le zoom temporel.
- Arrêter puis redémarrer via les scripts ; aucune perte de données. Les échecs de service doivent produire un état d’erreur explicite.

Cette checklist ne constitue pas une preuve d’exécution graphique. Les vérifications réellement effectuées et les réserves finales sont consignées dans la section de résultats avant clôture.

## Validation réelle finale — 6 décembre 2026

| Critère | Statut et preuve |
| --- | --- |
| Compilation Python | PASS : sources API/NLP/lanceurs compilées |
| Contrats, NLP et non-régression métier | PASS : 49 tests unittest, incluant neuf tests HTTP de contrat API et les sept tests manuels de sentiment conservés |
| MLlib, Silver enrichi, Gold et MongoDB | PASS : cinq groupes calculés, 958 enrichis ; neuf nouveaux agrégats, hash logique cohérent, deux passes d’upserts ; [preuves NLP](nlp-setup.md) |
| Persistance et permissions HDFS | PASS : contrôle après redémarrage, 958 lignes, Gold identiques et permissions 700 |
| API connectée au vrai MongoDB reader | PASS : santé authentifiée, toutes les routes, comptes et contenu NLP cohérents |
| Validation HTTP réelle | PASS : 21 contrôles distincts, dont CSV de tous les types, filtres UTC/intervalle vide, pagination réelle des sujets, petits groupes, CORS, Swagger/OpenAPI, HTML/CSS/JS du frontend |
| TypeScript et build Vite | PASS ; bundle applicatif final environ 837,41 Ko / 278,18 Ko gzip ; avertissement Vite > 500 Ko conservé, sans désactiver l’avertissement |
| Huit pages et navigation | PASS dans Chrome installé en mode headless, sur les vraies données via l’API ; retour navigateur et actualisation vérifiés |
| Graphiques et tooltip | PASS : SVG rendu, tooltip de sentiment contenant un effectif réel ; zoom temporel visuel détaillé à vérifier manuellement |
| Pagination UI | PASS : un sujet par page, suivant/précédent, contenu réel différent |
| Filtres et états vides | PASS : dates UTC, intervalle vide et réinitialisation ; historique insuffisant des alertes correctement affiché |
| Boutons et CSV | PASS : export global et six exports Reports téléchargés, actualisation, réinitialisation, navigation et pagination actifs |
| Erreur et reprise frontend | PASS : requêtes API bloquées par le test puis rétablies, état d’erreur visible, bouton Réessayer recharge les vraies données ; aucune donnée de remplacement |
| Responsive | PASS à 390 × 844 : menu ouvrable, navigation et absence de débordement horizontal |
| Arrêt/reprise de l’application | PASS : cycle réel avec arrêt ciblé Mongo/relais et processus web, ports web libérés, reprise puis contrôles HTTP réussis |
| Contrôle graphique natif / inspection visuelle humaine | NON EXÉCUTÉ : hôte navigateur et canal natif indisponibles ; checklist manuelle fournie. Aucun test headless présenté comme une observation humaine |
| Nouveau run complet et simultanéité intégrale | NON EXÉCUTÉ : pas de nouvelle collecte ; mission exécutée sur le run conservé et par groupes |

Tests frontend : **six scénarios distincts PASS**, consolidés à partir de cinq scénarios réussis puis du dernier test ciblé corrigé. Client de test officiel `@playwright/test` **1.65.2**, Node >= 20, verrouillé dans le lock npm ; Chrome installé `C:/Program Files/Google/Chrome/Application/chrome.exe`, **aucun navigateur téléchargé**. Sandbox activée, requêtes de page limitées à localhost, captures/vidéos/traces désactivées. Ce sont des tests du logiciel local, sans automatisation des fenêtres personnelles de l’utilisateur.

```powershell
# Après démarrage gardé de l’application :
$NodeDir=(Resolve-Path infrastructure/runtime/web/node-v24.22.3-win-x64).Path
& "$NodeDir/node.exe" frontend/node_modules/@playwright/test/cli.js test --config frontend/playwright.config.ts
python tests/verify_web_live.py --run-id bluesky-20261205-b
```

Une première exécution headless a révélé un défaut réel : données de la page précédente rendues pendant le changement de route, provoquant une erreur sur Sentiments/Sujets. Correction : afficher les résultats seulement si leur type et leur run correspondent à la page active. Les tests concernés puis les parcours affectés ont été rejoués. Une assertion de tooltip supposait à tort le secteur négatif ; elle vérifie maintenant l’effectif réel du secteur survolé. Les comptes rendus d’essais échoués sont conservés, pas transformés en PASS. Le chemin des téléchargements du test est fixé relativement au fichier de configuration ; sept CSV du premier essai ont été déplacés sans perte vers le runtime privé prévu, aucun répertoire supprimé.

Les mesures natives incluent le lanceur Windows **et ses interpréteurs enfants**, pour éviter de sous-estimer l’API. Session web qualifiée `web-e81489b6bb1f45609533c0f09bf07f48` : minimum Windows disponible **2 288,93 Mio**, Docker **6 631,19 Mio** ; MongoDB pic **826 556 416 octets**, relais **33 558 528 octets**, API pic working set **67,30 Mio** / mémoire privée **49,58 Mio**, serveur statique **32,55 / 16,32 Mio**. CPU échantillonné maximal : MongoDB **56,63 %**, relais **6,70 %** (échelle un cœur à 100 %) ; CPU cumulé natif observé API **4,41 s**, serveur statique **0,63 s** à ce relevé. Pas d’OOM, swap VM nul, aucune violation de garde dans cette session ; ces mesures ne garantissent pas les pics futurs.

Disque au relevé final : **143,894 Gio libres** ; variations globales depuis les baselines **Spark 2,467 Gio / MongoDB 2,896 Gio**, gardes autorisées 9,9/10,9 PASS et réserve de 12 Gio intacte. L’augmentation globale du libre depuis les relevés précédents n’est pas attribuée au projet. Dépendances/caches/build/preuves web environ **606 millions d’octets**, sous le Gio autorisé ; aucune réinstallation du NLP ni reconstruction d’image. Inventaire détaillé privé : `final-resources.json`.

État laissé pour la démonstration : MongoDB 1 024 Mio **healthy**, relais actif, API et dashboard actifs ; Kafka, HDFS, Nginx HDFS et Spark arrêtés. Le contrôleur garde la surveillance et l’arrêt préventif. Utiliser `scripts/stop-web.ps1` après consultation. Les premiers essais mémoire refusés sont conservés ; aucun seuil n’a été abaissé.

Réserve d’inventaire : l’ID du réseau Docker global `bridge` a varié entre deux relevés ; les réseaux SocialTrend et anciens TP sont stables, aucune commande de suppression/création/réparation globale n’a été exécutée. L’origine exacte de cette variation n’est pas établie. Les configurations des conteneurs antérieurs, états des anciens TP, images, volumes et deux sources manuelles sont contrôlés séparément.


## Inventaire exact des fichiers

Fichiers modifiés (10) :

- `README.md`
- `docs/architecture.md`
- `docs/data-contracts.md`
- `docs/infrastructure-sizing.md`
- `docs/network-and-storage.md`
- `docs/roadmap.md`
- `docs/technical-decisions.md`
- `frontend/README.md`
- `services/api/README.md`
- `services/socialtrend/mongo.py`

Fichiers créés par cette intervention (35) :

- `docs/nlp-setup.md`
- `docs/web-setup.md`
- `frontend/index.html`
- `frontend/package-lock.json`
- `frontend/package.json`
- `frontend/playwright.config.ts`
- `frontend/src/main.tsx`
- `frontend/src/styles.css`
- `frontend/src/vite-env.d.ts`
- `frontend/tests/dashboard.spec.ts`
- `frontend/tsconfig.json`
- `frontend/vite.config.ts`
- `infrastructure/compose.nlp-topics.yaml`
- `infrastructure/mongodb/nlp-schema.js`
- `scripts/analyze-sentiments.py`
- `scripts/intelligence.py`
- `scripts/phase67_resources.py`
- `scripts/run-business-final.py`
- `scripts/serve-dashboard.py`
- `scripts/setup-web.py`
- `scripts/socialtrend.ps1`
- `scripts/start-web.ps1`
- `scripts/stop-web.ps1`
- `scripts/web.py`
- `services/api/__init__.py`
- `services/api/app.py`
- `services/api/repository.py`
- `services/api/requirements.lock`
- `services/api/requirements.txt`
- `services/nlp/job.py`
- `services/nlp/publish.py`
- `services/socialtrend/nlp_job.py`
- `tests/test_api.py`
- `tests/test_nlp_runtime.py`
- `tests/verify_web_live.py`

Sources manuelles déjà présentes, conservées octet pour octet :

- `services/socialtrend/sentiment.py`
- `tests/test_sentiment.py`

Aucune donnée, modèle, dépendance binaire, preuve privée ou secret dans cette liste. Les deux sources manuelles ne possèdent pas de saut de ligne final ; leur empreinte a été préservée. `git diff --check` est vérifié séparément, ainsi que les nouveaux fichiers non suivis.
