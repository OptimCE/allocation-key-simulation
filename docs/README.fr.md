<p align="center">
  <img src="logo.svg" alt="Logo OptimCE" width="160">
</p>

# OptimCE — Simulation Key

[![Site web](https://img.shields.io/badge/Site%20web-optimce.be-2e7d32.svg)](https://www.optimce.be)
[![Licence](https://img.shields.io/badge/Licence-Apache%202.0-blue.svg)](../LICENSE)
[![en](https://img.shields.io/badge/lang-en-lightgrey.svg)](../README.md)
[![fr](https://img.shields.io/badge/lang-fr-43a047.svg)](README.fr.md)
[![de](https://img.shields.io/badge/lang-de-lightgrey.svg)](README.de.md)
[![nl](https://img.shields.io/badge/lang-nl-lightgrey.svg)](README.nl.md)

**Simulation Key** est le microservice de **simulation** de partage d'énergie de
la plateforme OptimCE. À partir d'une clé de répartition existante (lue dans la
base de données du CRM) et d'un fichier de consommation/production téléversé, il
rejoue la clé sur les données mesurées et calcule, par consommateur et par
itération, le **surplus**, l'**autoconsommation**, le **taux
d'autosuffisance** et le **taux de partage** — sous forme de totaux scalaires et
de séries temporelles par pas de temps.

OptimCE est une plateforme open source de gestion des communautés d'énergie
renouvelable, conçue pour le contexte belge du partage d'énergie. Pour en savoir
plus sur le projet, consultez [www.optimce.be](https://www.optimce.be). Ce
service est normalement exécuté au sein de la plateforme complète : voir le
[monorepo de développement](https://github.com/OptimCE/monorepo), qui agrège
tous les services OptimCE et fournit l'environnement Docker Compose pour les
exécuter ensemble.

## Fonctionnement

Le service se compose de deux exécutables construits à partir du même code :

- **API** (`main:app`) — une application HTTP
  [FastAPI](https://fastapi.tiangolo.com/). Elle valide la requête, stocke le
  fichier téléversé, enregistre une exécution `PENDING` et publie une tâche.
- **Worker** (`python -m worker.main`) — un consommateur en arrière-plan. Il lit
  la clé de répartition, analyse le fichier, exécute le calcul (gourmand en
  CPU) et enregistre les résultats.

Ils communiquent via **NATS JetStream** (flux `SIMULATIONS`, sujet
`optimce.simulation.run`). Les fichiers téléversés et les séries de résultats par
pas de temps sont conservés dans un **stockage objet compatible S3** (MinIO en
développement). Deux bases de données **PostgreSQL** sont utilisées : la base du
CRM (source en lecture seule des clés de répartition, communautés et
abonnements) et une base locale pour les exécutions de simulation et leurs
résultats scalaires. Les traces, métriques et journaux sont émis via
**OpenTelemetry**.

Une exécution traverse le système ainsi :

1. `POST` d'un identifiant de clé de répartition et d'un fichier de
   consommation/production.
2. L'API téléverse le fichier vers le stockage objet, écrit une exécution
   `PENDING` et publie un événement `optimce.simulation.run`.
3. Le worker prend la tâche, associe les colonnes du fichier aux consommateurs
   de la clé (par leur nom ou par la correspondance des colonnes envoyée, voir
   [Format de fichier](#format-de-fichier)), et exécute le solveur (`simulation/compute.py`, une
   fonction pure) en dehors de la boucle d'événements. Chaque cellule de ces
   colonnes et de la colonne d'injection doit contenir un nombre : une cellule
   vide fait échouer l'exécution (`parse_failed`, avec la colonne et sa première
   ligne de données concernée).
4. Les totaux scalaires sont écrits dans la base locale ; la série par pas de
   temps est téléversée comme objet JSON. L'exécution est marquée `SUCCESS` (ou
   `FAILED`).

### Comment une clé est calculée

À chaque pas de temps, itération par itération :

- Une itération distribue son pourcentage de l'injection totale, plus tout ce que
  les précédentes ont laissé. Une part égale ou fixe en est une fraction ; `-1`
  désigne le prorata, une part proportionnelle à la consommation du participant à
  ce pas de temps.
- Personne ne reçoit plus que sa consommation. Ce qui n'est pas consommé passe à
  l'itération suivante, et ce qui reste après la dernière est le surplus.
- Dès la deuxième itération, le prorata se calcule sur ce que chaque participant
  doit encore consommer. Un régulateur peut en décider autrement, ou n'avoir
  aucune règle : le worker lit `calculation` dans le fichier partagé
  `reference/key-rules.json` (`KEY_RULES_CONFIG_PATH`) et enregistre la méthode
  avec le résultat (`calculation_method`). Un régulateur absent du fichier garde
  l'ancienne méthode, sur la consommation initiale.
- Un participant absent d'une itération n'y reçoit rien.
- Le taux de partage et le surplus d'une clé portent sur toute l'injection.

Une clé qui distribue plus que ce qui est disponible, ou qui mélange parts fixes et
prorata dans une itération, n'a pas de résultat valable : elle est refusée avec
l'erreur 2125. Ce service ne dit pas si une clé est **standard** : crm-backend
l'évalue.

## Structure du dépôt

| Chemin | Description |
|---|---|
| `api/` | Couche HTTP — routes de santé et de simulation, schémas requête/réponse, logique de service et de dépôt |
| `simulation/` | Logique métier pure — le solveur (`compute.py`), les modèles d'entrée/résultat, le mappage des clés du CRM |
| `worker/` | Worker en arrière-plan — abonnement NATS, répartition et persistance des résultats |
| `shared/` | Code partagé par l'API et le worker — chargement de fichiers, dépôt CRM, modèles de données, utilitaires |
| `core/` | Infrastructure transversale — configuration, base de données, file d'attente, stockage, sécurité, middleware, i18n, traçage, métriques, journalisation |
| `tests/` | Suite de tests (pytest) |
| `locales/` | Messages d'erreur de l'API traduits (en, fr, nl, de) |
| `scripts/` | Utilitaires — export OpenAPI et schéma SQL |

## API

Tous les points d'accès nécessitent une authentification et un abonnement actif
à la communauté (voir [Authentification](#authentification)). La passerelle
fournit le préfixe externe `/simulation` ; les chemins internes sont donc
relatifs :

| Méthode | Chemin | Objet |
|---|---|---|
| `GET` | `/` | Lister les simulations (paginées) avec leur statut |
| `GET` | `/{id}` | Obtenir une simulation avec son arbre de résultats scalaires |
| `GET` | `/{id}/timeseries` | Obtenir la série de résultats par pas de temps ; `?max_points=N` pour un graphique (séries propres à chaque itération, échantillonnées) |
| `POST` | `/` | Démarrer une simulation (`multipart/form-data` : `file`, `name`, `id_key`, `injection_name` ou `column_mapping`) |
| `DELETE` | `/{id}` | Supprimer une simulation et ses résultats stockés |

Les points d'accès de santé sont servis sous `/health` :

| Méthode | Chemin | Objet |
|---|---|---|
| `GET` | `/health/liveness` | Le processus est vivant |
| `GET` | `/health/readiness` | Les dépendances (base CRM, NATS) sont accessibles |
| `GET` | `/health/health` | Alias de readiness |

La documentation OpenAPI interactive (`/docs`, `/redoc`, `/openapi.json`) n'est
activée que lorsque `ENV=local`.

### Authentification

Le service n'effectue aucune connexion propre. Dans la plateforme OptimCE, une
passerelle [KrakenD](https://www.krakend.io/) et
[Keycloak](https://www.keycloak.org/) authentifient la requête et injectent des
en-têtes d'identité (`x-user-id`, `x-community-id`, `x-user-role`,
`x-user-orgs`). L'accès à la fonctionnalité de simulation est conditionné par un
abonnement actif à la communauté.

## Format de fichier

`POST /` accepte un CSV (`.csv`) ou un classeur Excel (`.xlsx`, sa première
feuille) de 50 Mo au plus : une ligne d'en-têtes, puis une ligne par pas de
temps, de la plus ancienne à la plus récente. Chaque colonne contient l'énergie
d'une série, en **kWh par pas de temps**.

- **Présentation d'un CSV.** Le séparateur (virgule, point-virgule ou
  tabulation) et le séparateur décimal (point ou virgule) sont reconnus. Le
  texte est en UTF-8, avec ou sans BOM, ou à défaut en Windows-1252. Au-dessus
  des en-têtes, une ligne commençant par `#` est un commentaire si ses autres
  champs sont vides ; `#id;Alice;Bob` est une ligne d'en-têtes.
- **Dates.** Une première colonne nommée `timestamp`, `date`, `datetime`,
  `horodatage`, `date/heure` ou `datum`, ou dont les cellules sont surtout des
  dates, situe chaque ligne dans le temps. Elle n'est jamais lue comme une
  donnée, et le service ne s'en sert pas : c'est l'ordre des lignes qui compte.
- **Valeurs.** Chaque cellule des colonnes utilisées doit contenir un nombre.
  Une cellule vide ou textuelle fait échouer la simulation ; écrivez `0` là où
  il n'y a rien.
- **Nombres ambigus.** `1.234` est lu comme un nombre décimal, comme `1,234`.
  Mais quand le fichier écrit ses décimales avec l'autre séparateur (`0,5`
  quelque part), il pourrait aussi bien valoir 1234 : il est refusé
  (`FILE_NON_NUMERIC_VALUE`) plutôt que deviné.

Le rôle de chaque colonne s'indique de l'une des deux façons suivantes.

### Par le nom des colonnes

Le fichier a une colonne nommée exactement comme chaque participant de la clé,
et `injection_name` désigne l'unique colonne contenant la production partagée.
Les autres colonnes sont ignorées.

```text
Date;Alice;Bob;Production
01/03/2025 00:00;0,125;0;1,5
01/03/2025 00:15;0,130;0,040;1,2
```

### Avec une correspondance des colonnes

`column_mapping`, un texte JSON, l'indique à la place, quels que soient les
en-têtes. `injection_name` est alors inutile, et ignoré.

```json
{
  "consumers": {
    "Alice": "consumption:541448200000000001",
    "Bob": "consumption:541448200000000002"
  },
  "injection": ["injection:541448200000000003"]
}
```

- `consumers` : la colonne du fichier de chaque participant, par son nom dans la
  clé. Chaque participant de la clé doit y figurer (erreur 2123 sinon).
- `injection` : une ou plusieurs colonnes, additionnées ligne par ligne pour
  former la production partagée.
- Une colonne ne peut servir qu'une seule fois (erreur 2122).

### Le fichier canonique

Le CRM convertit les fichiers des gestionnaires de réseau (RESA, ORES) et les
tableaux génériques en un seul format, avec `POST
/sharing_operations/consumptions/normalize`. Il est lu tel quel, avec une
correspondance des colonnes :

```text
#optimce-consumption-v1;format=ores;restored_cells=0
timestamp,consumption:541448200000000001,consumption:541448200000000002,injection:541448200000000003
2025-03-01T00:00:00Z,0.125,0.000,1.5
2025-03-01T00:15:00Z,0.130,0.040,1.2
```

Une ligne `#`, les en-têtes, puis une ligne par quart d'heure. `timestamp` est
le début du quart d'heure, en UTC ; il est vide quand la source n'avait pas de
dates. Les colonnes sont `consumption:<EAN>` (ce qu'un compteur prélève),
`injection:<EAN>` (ce qu'il injecte) et `series:<libellé>` (une colonne d'un
tableau générique).

### Quand le fichier est inutilisable

La simulation se termine en `FAILED`. `GET /{id}` donne alors `error_code` et
`error_params`, que l'application web traduit, à côté du message technique
`error_message` :

| `error_code` | Signification | `error_params` |
|---|---|---|
| `FILE_UNSUPPORTED_FORMAT` | Ni `.csv` ni `.xlsx` ; un ancien `.xls` non plus |  |
| `FILE_EMPTY` | Pas d'en-têtes, ou aucune ligne en dessous |  |
| `FILE_INJECTION_COLUMN_NOT_FOUND` | Une colonne de production n'est pas dans le fichier | `columns` |
| `FILE_CONSUMER_COLUMNS_MISSING` | Un participant n'a pas de colonne dans le fichier, ou (`consumers`) dans la correspondance, si la clé a changé après la demande | `columns`, `consumers` |
| `FILE_NON_NUMERIC_VALUE` | Une cellule est vide ou n'est pas un nombre | `column`, `row` (1 = première ligne de données) |
| `FILE_UNREADABLE` | Tout autre cas, un classeur endommagé par exemple |  |

## Démarrage

### Prérequis

- Docker et Docker Compose (recommandé), **ou** Python 3.12 pour un
  développement local autonome

### Exécution via la stack OptimCE (recommandé)

Ce service dépend de NATS, MinIO et PostgreSQL. Le plus simple pour l'exécuter
avec toutes ses dépendances est le monorepo de développement :

```bash
git clone --recurse-submodules https://github.com/OptimCE/monorepo.git
cd monorepo
./docker-stack.sh start
```

Le service tourne sous le nom `simulation-key` et est accessible sur le port
hôte `8003` :

```bash
curl http://localhost:8003/health/readiness
```

### Exécution autonome

```bash
git clone https://github.com/OptimCE/allocation-key-simulation.git
cd allocation-key-simulation
python -m venv .venv
# Windows : .venv\Scripts\activate  |  Unix : source .venv/bin/activate
pip install -r requirements/testing.txt
cp .env.exemple .env
```

Démarrez l'API et le worker (chacun a besoin d'instances accessibles de NATS,
MinIO et PostgreSQL — la stack du monorepo est le moyen le plus simple de les
fournir) :

```bash
uvicorn main:app --reload      # API sur http://localhost:8000
python -m worker.main          # worker en arrière-plan
```

## Configuration

La configuration est lue depuis l'environnement ; `.env.exemple` documente
chaque variable. Les principaux groupes sont :

- **Base de données CRM** (`CRM_DATABASE_URL`, réglages de pool `CRM_DB_*`)
- **Base de données locale** (`LOCAL_DATABASE_URL`, réglages de pool `LOCAL_DB_*`)
- **Messagerie** (`NATS_URL`)
- **Règles des clés** (`KEY_RULES_CONFIG_PATH`, le fichier partagé
  `reference/key-rules.json` ; requis par le worker en conteneur)
- **Stockage objet** (`STORAGE_ENDPOINT`, `STORAGE_BUCKET`, `STORAGE_ACCESS_KEY`,
  `STORAGE_SECRET_KEY`, `STORAGE_REGION`)
- **CORS** (`ALLOW_ORIGIN`)
- **Observabilité** (`LOGGING_TOKEN`, `LOGGING_TRACES_URL`, `LOGGING_LOGS_URL`,
  `LOGGING_METRICS_URL`)
- **Sélecteur d'environnement** (`ENV` : `local`, `test`, `staging`,
  `production`)

## Dimensionnement des ressources

Le worker calcule dans un pool de processus, un par CPU attribué moins un (les
fichiers compose lui donnent 2 CPU, d'où un processus de calcul). Le coût d'une
simulation croît avec son nombre de **cellules** : participants × pas de temps ×
itérations. Son résultat contient cinq valeurs par cellule ; une série au quart
d'heure compte 96 pas de temps par jour.

Mesures dans l'image du worker avec 2 CPU, à la limite ci-dessous :

| Entrée | Cellules | Processus principal | Processus de calcul | Conteneur¹ |
|---|---|---|---|---|
| CRM, 142 compteurs × un an, 1 itération | 4 975 680 | 1,25 Go | 1,46 Go | 1,92 Go |
| CRM, même période, 47 des compteurs, 3 itérations | 4 940 640 | 1,25 Go | 1,23 Go | 1,85 Go |
| CSV de 50 Mo (240 compteurs × un an), 142 d'entre eux, 1 itération | 4 975 680 | 0,40 Go | 1,46 Go | 1,70 Go |
| même fichier, 47 des compteurs, 3 itérations | 4 940 640 | 0,36 Go | 1,23 Go | 1,69 Go |

¹ Y compris le cache de pages du fichier de résultat, de 350 à 400 Mo, que le
noyau peut récupérer. Chaque exécution a pris moins de 70 secondes.

- **Limite.** Une simulation de plus de **5 000 000** cellules est refusée avec
  l'erreur 2119 : par l'aperçu CRM et `POST /from-crm` (avec les autres
  blocages, avant toute lecture des relevés), par `POST /` pour un fichier
  envoyé (compté d'après ses lignes), puis par le worker sur les données
  analysées. Cela représente 142 compteurs sur un an avec une itération, ou 47
  compteurs avec trois. La valeur se trouve dans `shared/problem_size.py` ; ne
  l'augmentez qu'en même temps que la mémoire du worker. La lecture CRM reste
  elle-même plafonnée à 5 000 000 relevés (erreur 2116).
- **Où va la mémoire.** Le processus principal du worker porte l'entrée : la
  lecture CRM et son pivot, jusqu'à 1,25 Go pour 5 000 000 relevés, ou le
  fichier analysé. Le processus de calcul porte le résultat. Il écrit les séries
  par pas de temps dans un fichier JSON temporaire et ne renvoie que les totaux,
  et le processus principal transmet ce fichier en flux vers le stockage objet :
  le résultat ne passe jamais par lui.
- **Mémoire du conteneur.** Les fichiers compose du monorepo et de production
  fixent `mem_limit: 2560m`, avec le swap plafonné à la même valeur. Chaque
  processus de calcul se désigne comme premier choix du noyau quand le conteneur
  manque de mémoire (`oom_score_adj` 1000) : le calcul échoue et est retenté,
  alors qu'un processus principal tué arrêterait tout le worker et son message
  reviendrait toutes les 10 minutes jusqu'à la limite de livraisons ci-dessous.
  Ce dimensionnement suppose que le `max_ack_pending` du consommateur vaut le
  nombre de processus de calcul, comme le worker le règle, afin qu'aucune autre
  entrée ne soit lue pendant un calcul.
- **Plantages du calcul.** Un processus de calcul tué faute de mémoire (ou qui
  plante) casse tout le pool. Chaque simulation en cours de calcul est livrée à
  nouveau ; un plantage à sa troisième livraison ou au-delà la marque en échec
  avec `solver_crashed (likely out of memory)`.
- **Limite de livraisons.** Une simulation dont les livraisons finissent sans
  résultat est marquée en échec avec `delivery_limit_reached` à sa
  10e livraison, sans être exécutée à nouveau. Cela couvre les échecs
  transitoires (stockage objet ou base CRM injoignable, retentés toutes les
  30 secondes : les 9 premières livraisons tiennent donc environ quatre minutes
  et demie de panne) et un worker mort ou redémarré en pleine exécution. Le
  `max_deliver` du consommateur vaut 11, un garde-fou que le worker applique au
  consommateur existant à son démarrage : JetStream y arrête un message même si
  son échec n'a pas pu être enregistré, et la simulation reste alors en attente.
- **Relire un résultat.** `GET /{id}/timeseries` transmet l'objet stocké sans
  l'analyser, avec environ 20 Mo de mémoire de l'API quelle que soit sa taille,
  et refuse un objet de plus de 64 Mio (environ 750 000 cellules) avec l'erreur
  2120 : la passerelle décode une réponse JSON en entier, avec environ 10 octets
  de sa mémoire par octet. Un graphique demande plutôt `?max_points=N` : les
  séries propres à chaque itération, un pas de temps sur `stride` (indiqué dans
  la réponse), sans les séries par consommateur. À la limite, cela lit l'objet
  de 430 Mo en moins d'une seconde et répond quelques centaines de ko. Analyser
  puis resérialiser l'objet, comme le faisait l'API, prenait environ 470 octets
  de mémoire de l'API par cellule : 2,4 Go à la limite.

## Tests

La suite de tests utilise [pytest](https://docs.pytest.org/) ; un conteneur
PostgreSQL est démarré automatiquement via `pytest-docker` :

```bash
pytest             # exécuter la suite de tests
ruff check .       # linting
ruff format --check .
mypy .             # vérification des types
```

## Internationalisation

Les messages d'erreur de l'API sont traduits sous `locales/` en **anglais**,
**français**, **néerlandais** et **allemand**. La langue de la réponse est
choisie à partir de l'en-tête `Accept-Language` de la requête.

## Contribuer

Les contributions sont les bienvenues ! Veuillez lire les
[directives de contribution](../CONTRIBUTING.md) et notre
[Code de conduite](../CODE_OF_CONDUCT.md) avant d'ouvrir une issue ou une pull
request.

## Sécurité

Pour signaler une faille de sécurité, veuillez suivre la
[politique de sécurité](../SECURITY.md) — n'ouvrez pas d'issue publique.

## Licence

Ce projet est distribué sous la [licence Apache 2.0](../LICENSE).
