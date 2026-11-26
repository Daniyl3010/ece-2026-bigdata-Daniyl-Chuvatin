# Module 08 - Lab : explorer les tables Iceberg avec Spark

Lab réalisé sur Onyxia, avec PySpark 4.1.4 et `iceberg-spark-runtime-4.1_2.13:1.11.0`. Le catalogue `lab` est de type
`hadoop`, avec un warehouse `s3a://user-d-chuvatin-ece/warehouse`. Mêmes adaptations que le module 07 : Spark 4.1 dans
un venv et réglages basse mémoire (voir `../07-sparksql-and-dataframes/README.md`).

- `lab_iceberg.py` : création, métadonnées, 2e snapshot, time travel, évolution de schéma, exercices 1 à 4
- `run-lab-iceberg.sh` : liste le warehouse, lance le lab, liste le résultat sur S3
- `lab-iceberg.log` : sortie complète

**Nettoyage** : la section Cleanup du lab supprime le warehouse, ce qui casserait les modules 09 (Polaris) et
10 (Trino) qui enregistrent `lab.silver.orders` et `lab.silver.users`. À la place, le script recrée les deux tables
depuis les Parquet de la couche silver (état final : 2829 commandes, 50 utilisateurs).

## Résultats

| Étape | Résultat |
|---|---|
| Table `lab.silver.orders` | 1 fichier de données Parquet (2829 lignes), `metadata/*.metadata.json`, `snap-*.avro`, `*-m0.avro` |
| Métadonnées | `snapshots` : `committed_at`, `snapshot_id`, `parent_id`, `operation`, `manifest_list`, `summary` |
| 2e snapshot (append de 3 commandes) | snapshot `append` supplémentaire, 2829 → 2832 lignes, nouveau fichier de 3 lignes à côté de l'ancien |
| Time travel | `VERSION AS OF <1er snapshot>` → 2829, version courante → 2832 |
| Évolution de schéma | `ADD COLUMN source` : 2832 lignes avec `source = NULL`, 1 ligne `spark`. Les anciens fichiers ne sont pas réécrits (3 fichiers : 2829 + 3 + 1 lignes) |
| Ex. 1 | `lab.silver.users` : 50 lignes |
| Ex. 2 | append de 2 utilisateurs, donc 2 snapshots (`overwrite`, `append`) |
| Ex. 3 | `users_before` = 50, `users_now` = 52 |
| Ex. 4 | `ADD COLUMN country`, puis insertion d'une ligne `new_user / IL / US` : 53 lignes, dont 1 avec `country` |
| Ex. 5 | voir ci-dessous |

## Réponses aux questions

**Fichiers**
- Les lignes sont dans `data/*.parquet`.
- La table est décrite par `metadata/vN.metadata.json` (schéma, partitionnement, liste des snapshots, snapshot
  courant), les manifest lists `snap-*.avro` (un par snapshot), les manifests `*-m0.avro` (liste des fichiers de données
  avec leurs statistiques) et `version-hint.text` (version courante pour le catalogue `hadoop`).
- Un ensemble de fichiers Parquet ne dit pas quels fichiers font partie de la table à un instant donné, ni quel est le
  schéma officiel ou l'historique. Les métadonnées Iceberg apportent les commits atomiques, les snapshots, l'évolution
  de schéma et l'élagage des fichiers grâce aux statistiques min/max.

**Métadonnées**
- Au début du lab, la table a déjà 2 snapshots : le `overwrite` du module 07 et le `append` de l'exercice 4 du
  module 07, qui reste dans l'historique après le rollback.
- 1 fichier de données appartient à la table courante (2829 lignes).
- La table `snapshots` contient ce que les fichiers Parquet n'ont pas : la date de commit, le parent, le type
  d'opération et le résumé (fichiers et lignes ajoutés ou supprimés). C'est l'historique de la table.

**Deuxième snapshot**
- Après l'append, il y a un snapshot de plus (3 au total pour `orders`).
- Les anciens fichiers Parquet n'ont pas disparu : l'append ajoute un nouveau fichier, et le nouveau snapshot référence
  les deux.
- Iceberg crée un snapshot au lieu de remplacer la table pour que le commit soit atomique (les lecteurs en cours
  gardent l'ancien snapshot). Cela permet aussi le time travel, le rollback et l'isolation entre lecteurs et écrivains.

**Time travel**
- Le time travel lit le snapshot demandé : sa manifest list donne exactement les fichiers de données de cette version.
- Aucune copie n'est faite : les fichiers sont immuables et partagés entre snapshots. Un nouveau snapshot n'ajoute que
  des métadonnées et les nouveaux fichiers.
- Si les métadonnées et les fichiers d'un ancien snapshot sont supprimés physiquement, la lecture de cette version
  échoue (fichier introuvable). Il faut passer par `expire_snapshots` pour retirer proprement un snapshot de
  l'historique avant de supprimer ses fichiers.

**Évolution de schéma**
- Les fichiers Parquet existants ne sont pas réécrits. Les colonnes sont identifiées par un ID dans le schéma Iceberg,
  et une colonne absente d'un ancien fichier est lue comme NULL.
- Le nouveau schéma est enregistré dans un nouveau `metadata.json` (liste `schemas`, `current-schema-id`).
- C'est une opération au niveau de la table, car une table regroupe des fichiers écrits à des moments différents avec
  des schémas différents. Modifier un fichier ne changerait pas la définition que voient les moteurs, et le mapping par
  ID garantit qu'un renommage ou une suppression de colonne ne mélange pas les données.

**Iceberg vs Parquet**
- `silver/spark/orders.parquet/` n'est qu'une collection de fichiers Parquet.
- `warehouse/silver/orders/` a des métadonnées et des snapshots.
- Pour remplacer un répertoire Parquet sans gêner les lectures en cours : écrire dans un nouveau répertoire, puis
  basculer les lecteurs (nouveau chemin, vue ou renommage de pointeur), et ne supprimer l'ancien qu'après la fin des
  lectures.
- Iceberg rend l'état visible atomiquement en écrivant d'abord les fichiers de données et de métadonnées, puis en
  faisant pointer le catalogue sur le nouveau `metadata.json` en une seule opération atomique (compare-and-swap).
- Un catalogue est nécessaire dès que plusieurs moteurs partagent la table : tous doivent voir le même pointeur
  « version courante » et les commits concurrents doivent être sérialisés. Il centralise aussi les noms, les droits et
  la distribution d'identifiants (rôle de Polaris au module 09).

## Exercice 5 : layout S3 de `users` et de `orders`

Les deux tables ont la même structure `data/` + `metadata/`. Après ce lab, `users` a 5 versions `v1..v5.metadata.json`
(create, append, add column, insert, restauration), 4 manifest lists `snap-*.avro` et plusieurs petits fichiers de
données (environ 3 à 7 Ko). Chaque append ou insert ajoute un fichier : les petites écritures fragmentent la table, d'où
l'intérêt de la compaction (`rewrite_data_files`) et de l'expiration des snapshots. `orders` a la même structure avec
plus de snapshots. Aucune table n'est partitionnée : pas de sous-répertoires `col=valeur` dans `data/`.

## Exercice 6 : Parquet, Iceberg et catalogue Iceberg

- **Parquet** : un format de fichier colonnaire (avec stats et row groups). Il ne connaît ni la notion de table ni
  les transactions.
- **Iceberg** : un format de table au-dessus de fichiers Parquet. Ses métadonnées (schéma, snapshots, manifests)
  apportent l'atomicité, le time travel, l'évolution de schéma et de partitionnement, et l'élagage.
- **Catalogue Iceberg** : un service qui associe un nom de table (`silver.orders`) à son `metadata.json` courant,
  garantit des commits atomiques entre écrivains concurrents et gère l'accès (Polaris ajoute RBAC et identifiants
  temporaires). Ici le catalogue `hadoop` n'est qu'un fichier `version-hint.text`, sans verrou ni contrôle d'accès.
