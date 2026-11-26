# Module 09 - Polaris : catalogue Iceberg REST et gouvernance

Labs réalisés sur Onyxia, dans le namespace Kubernetes `user-d-chuvatin-ece`.

- `run-lab-1-deployment.sh` / `lab-1-deployment.log` : déploiement de Polaris avec Helm (Postgres + Polaris + Job de
  bootstrap), puis vérifications de la section *Advanced* : token root, catalogue, principals, rôles
- `polaris/` : chart Helm du lab (`Chart.yaml`, `values.yaml`, `templates/`)
- `lab_polaris.py` : session Spark connectée à Polaris (`dev`, `analyst`, `reader`), avec une étape par principal
- `polaris_rbac.py` : exercice 2, via l'API de management (rôle `silver_reader`, principal `reader`)
- `reset-credentials.sh` : régénère les identifiants `dev` et `analyst` (voir ci-dessous)
- `run-lab-2.sh` / `lab-2.log` : exécution complète du lab 2 et des exercices (identifiants masqués)
- `warehouse/` : métadonnées Iceberg après le lab (sans les fichiers de données)

## Adaptations

- **Patch du StatefulSet VS Code non appliqué** : il redémarre le pod du service. La limite reste à 2000Mi, et Spark
  tourne avec les réglages basse mémoire du module 07, en PySpark 4.1 (Iceberg n'est pas compatible avec Spark 4.3).
- **Identifiants perdus** : `/home/onyxia/.polaris-credentials.env` n'est pas sur le volume persistant (seul `~/work`
  l'est). Le pod VS Code a été recréé pendant le lab, le fichier a disparu, et les logs du Job de bootstrap n'étaient
  plus disponibles. `reset-credentials.sh` applique la procédure *Reset credentials for principal* du lab et réécrit le
  fichier sans afficher les secrets. Une copie est gardée dans `~/work`, hors du dépôt Git.
- Aucun identifiant n'est versionné : les logs sont filtrés (`mask`, suppression des lignes `CREDENTIAL=`).

## Résultats

| Étape | Résultat |
|---|---|
| Déploiement | pods `polaris` et `polaris-postgresql` Running, Job `polaris-bootstrap` Complete, `/q/health` → `UP` |
| Bootstrap | catalogue `user-d-chuvatin-ece` (`s3://user-d-chuvatin-ece/warehouse/`), principals `root`, `dev`, `analyst`, catalog roles `catalog_admin`, `catalog_contributor`, `catalog_reader` |
| `SHOW NAMESPACES` | `lab` → `silver` (catalogue Hadoop) ; `polaris` → vide avant l'enregistrement |
| `register_table` | `silver.orders` enregistrée à partir de `v7.metadata.json` : snapshot `8667138696853092111`, 2829 lignes, 1 fichier |
| Objets sous `warehouse/silver/orders/` | 23 avant, 23 après l'enregistrement |
| Création en tant que `dev` | `polaris.silver.users` (50 lignes), métadonnées `00000-<uuid>.metadata.json` dans `warehouse/silver/users/` |
| Changement de schéma (`ADD COLUMN country`) | nouveau fichier `00001-<uuid>.metadata.json`, toujours 1 seul snapshot |
| Analyste | `SHOW TABLES`, `SELECT ... GROUP BY product` OK ; `INSERT` et `ALTER TABLE` refusés (`FAILED as expected`) |
| Snapshots de `orders` après l'INSERT refusé | inchangés : 5 snapshots, le dernier est l'`overwrite` 8667… |

## Réponses aux questions

**Session Spark**
- `SHOW NAMESPACES IN lab` est traité localement par Spark : le catalogue Hadoop liste les dossiers de
  `s3://…/warehouse/`. `SHOW NAMESPACES IN polaris` est traité par le serveur Polaris via l'API REST
  (`GET /api/catalog/v1/<catalog>/namespaces`). On le voit au résultat (vide côté Polaris, alors que le dossier
  `silver` existe dans le bucket) et à la configuration (`type=rest`, `uri=http://polaris:8181`).
- Le credential (`client_id:client_secret`) est utilisé dans une requête à Polaris : Spark l'échange contre un token
  OAuth2 sur `/oauth/tokens`, puis l'envoie à chaque appel du catalogue. Il n'est jamais envoyé au bucket.

**Enregistrement de la table**
- `register_table` n'écrit rien dans le bucket (23 objets avant comme après). Il crée seulement dans la base de
  Polaris (Postgres) l'entrée `silver.orders`, qui pointe vers le `metadata.json` existant.
- Continuer à écrire via `lab` serait dangereux : les deux catalogues ont chacun leur pointeur « version courante ».
  Un commit via `lab` avance `version-hint.text` sans que Polaris le sache, et inversement. On obtient des historiques
  divergents, des commits perdus, et `remove_orphan_files` ou `expire_snapshots` d'un côté peuvent supprimer des
  fichiers encore utilisés de l'autre. Une table ne doit avoir qu'un seul catalogue propriétaire.

**Tables créées via Polaris**
- Les fichiers de `silver.users` sont dans `s3://user-d-chuvatin-ece/warehouse/silver/users/` : c'est
  `default-base-location` du catalogue + namespace + table. Polaris choisit l'emplacement et vérifie qu'il reste dans
  les *allowed locations* du catalogue. Ses métadonnées sont nommées `0000N-<uuid>.metadata.json` (convention du
  catalogue REST), à côté des `vN.metadata.json` écrits auparavant par le catalogue Hadoop.
- Une table **enregistrée** garde des fichiers (données et métadonnées initiales) écrits par un autre moteur à un
  emplacement choisi hors de Polaris : Polaris ne fait que la référencer. Une table **créée via Polaris** a un
  emplacement décidé et contrôlé par Polaris dès le départ, et tous ses commits passent par lui.

**Changement de schéma**
- Le changement est enregistré dans un nouveau fichier `00001-<uuid>.metadata.json`. Ce n'est pas le fichier pointé
  par `register_table` (celui-là concernait `orders`, et un `metadata.json` n'est jamais modifié : chaque commit en
  écrit un nouveau).
- Polaris vérifie `TABLE_WRITE_PROPERTIES` (ou `TABLE_FULL_METADATA`) sur la table, fourni à `dev` par
  `catalog_contributor`.

**Lecture par l'analyste**
- L'`INSERT` demande `TABLE_WRITE_DATA`. `catalog_reader` ne fournit que la lecture : `CATALOG_READ_PROPERTIES`,
  `NAMESPACE_LIST`, `NAMESPACE_READ_PROPERTIES`, `TABLE_LIST`, `TABLE_READ_PROPERTIES`, `TABLE_READ_DATA`.
- L'`INSERT` refusé n'a pas créé de snapshot : la liste des snapshots de `orders` vue par `dev` est identique avant
  et après. Les fichiers de données ont pu être écrits, mais le commit a été rejeté par Polaris, donc la table n'a pas
  changé. Les éventuels fichiers écrits sont orphelins et relèvent de `remove_orphan_files`.

## Exercices

1. **Suppression de `country`** : `ALTER TABLE polaris.silver.users DROP COLUMN country` ajoute un 3e fichier de
   métadonnées (`00002-…metadata.json`), mais la table a toujours un seul snapshot (`overwrite`). C'est une opération
   de métadonnées : le schéma Iceberg identifie les colonnes par ID, le nouveau schéma ne contient plus l'ID de
   `country`, et les fichiers Parquet existants ne sont pas réécrits (la colonne y est simplement ignorée à la lecture).
2. **Rôle `silver_reader`** : rôle de catalogue avec `NAMESPACE_LIST`, `NAMESPACE_READ_PROPERTIES`, `TABLE_LIST`,
   `TABLE_READ_PROPERTIES` et `TABLE_READ_DATA` sur le seul namespace `silver`, plus `CATALOG_READ_PROPERTIES` (requis
   pour charger la configuration du catalogue). Il est rattaché au rôle principal `silver_reader_role` et au principal
   `reader`. `dev` a créé `polaris.gold.product_counts`. En tant que `reader` :
   - `SELECT count(*) FROM polaris.silver.orders` → 2829 (autorisé)
   - `SELECT … FROM polaris.gold.product_counts` et `SHOW TABLES IN polaris.gold` → refusés (`FAILED as expected`)

   Les privilèges accordés au niveau d'un namespace ne s'appliquent qu'à ce namespace et à ses tables, contrairement
   à `catalog_reader`, accordé au niveau du catalogue entier.
