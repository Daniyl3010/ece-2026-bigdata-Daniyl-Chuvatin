# Module 10 - Trino : couche gold et schéma en étoile

Labs réalisés sur Onyxia. Trino 480 est déployé avec Helm, en coordinateur seul, avec un catalogue `lakehouse`
(connecteur Iceberg, catalogue REST Polaris du module 09, principal `dev`). Les requêtes passent par le client
Python `trino` (`uv add trino pandas`).

- `run-lab-1-deployment.sh` / `lab-1-deployment.log` : déploiement (blocs bash du lab, sans le patch du StatefulSet
  VS Code ni l'affichage des identifiants)
- `trino/` : chart Helm / values du lab
- `lab_trino.py` : lab 2 (silver → gold), lab 3 (schéma en étoile) et exercices 1 à 4 de façon reproductible (les
  tables gold sont supprimées puis recréées)
- `run-lab-trino.sh` / `lab-trino.log` : exécution complète
- `run-lab-ex5-spark.sh` / `lab-ex5-spark.log` : exercice 5 côté Spark (étape `trino-ex5` de `../09-polaris/lab_polaris.py`)
- `lab_trino/gold/` : métadonnées Iceberg des tables gold (sans les fichiers de données)

## Lab 2 : silver → gold

| Étape | Résultat |
|---|---|
| Catalogues / schémas | `lakehouse` : `gold`, `information_schema`, `silver`, `system` ; `silver` : `orders`, `users` |
| Types Trino | `order_id` et `user_id` : `varchar` ; `ordered_at` : `timestamp(6) with time zone` ; `quantity` : `integer` |
| Silver | 2829 commandes, 50 utilisateurs, 0 commande orpheline |
| Métadonnées | `orders$snapshots` : 5 snapshots (écrits par Spark aux modules 07-08) ; `$files` : 1 fichier courant de 2829 lignes |
| `gold.orders_by_state_month` | 50 lignes (état × mois) |
| `gold.top_products` | croissant 1523 unités (rang 1), drink 1493, brioche 1424, bread 1420, donut 1390, cookie 1365 |
| `gold.user_activity` | 50 lignes (une par utilisateur, LEFT JOIN) |
| Validation | unités silver = gold = top_products (8615), 50 utilisateurs, 2829 commandes |
| Refresh (`DELETE` + `INSERT`) | snapshots `append` → `delete` → `append` ; `FOR VERSION AS OF <1er>` → 6 produits |

## Lab 3 : schéma en étoile

| Table | Lignes |
|---|---|
| `dim_user` | 50 |
| `dim_product` | 6 |
| `dim_date` | 118 jours (2020-01-01 → 2020-04-27) |
| `fact_orders` | 2829 |

- Validation : 2829 commandes et 8615 unités dans le fait, 0 commande sans ligne de dimension.
- La requête en étoile (fait + `dim_user` + `dim_date`) redonne exactement `orders_by_state_month` (par exemple
  AL, janvier 2020 : 65 commandes, 199 unités, 1 acheteur).

## Exercices

1. **Table partitionnée** `orders_by_state_month_part` (`partitioning = ARRAY['month(month)']`) : 4 fichiers (un par
   mois, de janvier à avril 2020), contre 1 fichier pour la table non partitionnée, pour le même total de 50 lignes.
   Avec un filtre sur un mois, Iceberg élague les partitions et ne lit que le fichier de ce mois. Sur 50 lignes,
   `EXPLAIN ANALYZE` montre des temps du même ordre (quelques ms de CPU, le reste en latence S3). Le gain n'apparaît
   qu'avec des volumes réels, et trop de petits fichiers coûte plus qu'il ne rapporte.
2. **`gold.cohorts`** : 11 décennies de naissance (de 1910 à 2020). La plus représentée est 1960 (10 utilisateurs,
   530 commandes). La moyenne d'unités par commande varie de 2,79 (1980) à 3,19 (1910).
3. **INSERT + MERGE + time travel** : une commande `ex3-…` est ajoutée à `silver.orders`. Le `MERGE` met à jour
   `orders_by_state_month` (un snapshot `overwrite`). `FOR VERSION AS OF <avant>` donne 2829 commandes, la version
   courante 2830. La commande est ensuite supprimée de `silver.orders` (retour à 2829) pour les modules suivants.
4. **`optimize`** sur `top_products` : 1 fichier avant et 1 après. Aucun nouveau snapshot n'a été créé (`append`,
   `delete`, `append`), car la table, réécrite par le refresh, n'a qu'un seul petit fichier : il n'y a rien à
   compacter. Sur une table alimentée par de nombreux petits `INSERT`, `optimize` réécrit les fichiers sous le seuil
   en fichiers plus gros, dans un snapshot `replace`. Les anciens fichiers restent référencés par l'historique jusqu'à
   `expire_snapshots`.
5. **Même agrégation avec Spark via Polaris** (principal `dev`) : Spark voit toutes les tables gold créées par Trino
   (même catalogue). Résultat de Spark : 50 lignes, 2829 commandes, 8615 unités. Table Trino : 50 lignes, 2830
   commandes, 8617 unités. La seule différence (2 lignes au `EXCEPT` dans les deux sens, donc 1 groupe) vient de la
   commande de l'exercice 3 : le `MERGE` l'a intégrée dans la table gold, puis elle a été supprimée de silver. La table
   gold est simplement en retard d'un refresh, ce qui illustre la question sur la fraîcheur des tables gold. Les deux
   moteurs donnent le même résultat sur les mêmes données.

## Réponses aux questions

**Connexion**
- `catalog=` (et `schema=`) de `connect()` fixe le catalogue par défaut de la session : les noms non qualifiés
  (`silver.orders`, `orders`) sont résolus dans `lakehouse`. Les noms complets `catalog.schema.table` restent utilisables.

**Catalogues, schémas, tables**
- `ordered_at` est un `timestamp(6) with time zone` : Trino conserve le type Iceberg `timestamptz`, stocké en UTC et
  affiché avec le fuseau (`+00:00`).
- `order_id` est aussi un `varchar` dans Trino : la table a été écrite par Spark avec des `string`, et le type Iceberg
  est `string`. Trino ne peut pas inventer un type `uuid` qui n'est pas dans le schéma.

**Silver**
- La requête des commandes orphelines remplace le test `relationships` de dbt (`orders.user_id` → `users.user_id`).
  Pour l'exécuter à chaque refresh, on l'ajoute comme assertion dans le job (« 0 ligne attendue », comme dans
  `Validation`), ou comme test dbt-trino / contrôle de qualité exécuté avant la publication du gold.
- Trino répond sans job à soumettre ni session à créer : il convient aux requêtes interactives et aux
  agrégations SQL ad hoc ou de BI sur le lakehouse. Spark reste préférable pour les transformations lourdes, longues,
  en Python, ou qui ont besoin de tolérance aux pannes.

**Métadonnées Iceberg**
- `silver.orders` a 5 snapshots, tous écrits par Spark (modules 07 et 08 : `overwrite`, `append`, `append`,
  `append`, `overwrite`). Trino n'a fait que lire la table, à part l'insertion et la suppression de l'exercice 3.
- `aws s3 ls` liste aussi les fichiers des anciens snapshots et les métadonnées. `$files` ne liste que les fichiers
  de données du snapshot courant. `$files` n'a pas besoin d'accès au bucket côté client : Trino lit les manifests
  lui-même, avec les identifiants du catalogue.

**Gold**
- `user_activity` utilise un LEFT JOIN pour garder les utilisateurs sans commande (0 commande, `units` = 0), alors que
  `orders_by_state_month` part des commandes. Un inner join y perdrait les commandes orphelines. Ce dernier dépend
  donc du résultat de la requête des orphelins (0 ici, sinon des commandes disparaîtraient en silence).
- `current_date` rend `age` dépendant du jour du calcul : la table doit être recalculée régulièrement (par exemple
  chaque jour), ou il vaut mieux stocker `birthdate` et calculer l'âge à la lecture.
- Les fichiers des tables gold sont dans `s3://user-d-chuvatin-ece/warehouse/gold/<table>-<uuid>/`. C'est Polaris
  (`default-base-location` du catalogue) qui fixe l'emplacement, et non Trino ni l'utilisateur.

**Refresh**
- Après le refresh, `top_products` a 3 snapshots : `append` (CTAS), `delete`, `append`.
- Entre le `DELETE` et l'`INSERT`, un tableau de bord lit une table vide : ce sont deux commits séparés. Un `MERGE`
  (ou un `INSERT OVERWRITE` / CTAS `OR REPLACE`) fait tout en un seul commit atomique, et le lecteur voit l'ancien ou
  le nouvel état, jamais un état vide.

**Comparaison avec Spark**
- Trino n'a besoin que du serveur déjà déployé et d'une connexion (utilisateur, catalogue) : les identifiants Polaris
  et S3 sont dans la configuration du serveur. Spark a besoin d'une session (JVM), du package Iceberg (téléchargé au
  démarrage), des identifiants S3 et Polaris dans la configuration, et de la soumission d'un job.
- Les requêtes du lab durent quelques secondes : si un worker est perdu, on relance la requête. Une transformation
  de 10 To dure des heures, et la recommencer entièrement à chaque panne serait trop coûteux. Il faut alors une
  exécution tolérante aux pannes (le `retry-policy` de Trino avec un exchange manager, ou Spark et ses stages
  rejouables).

**Schéma en étoile**
- Les contrôles (nombre de lignes, unités, aucune dimension manquante) ne suffisent pas. Exemple de défaut non
  détecté : deux commandes rattachées par erreur à la mauvaise `user_key` (même nombre total, même somme). Il faudrait
  aussi comparer des agrégats par clé métier (par utilisateur, par produit, par jour) entre silver et fait, vérifier
  l'unicité des clés naturelles dans les dimensions et faire un contrôle ligne à ligne sur `order_id`.
- Grain de `fact_orders` : une ligne par commande (`order_id`). Grain de `dim_date` : une ligne par jour.
- Si `silver.users` contient deux fois le même `user_id`, la jointure duplique des commandes et l'assertion sur le
  nombre de commandes (silver = fait) échoue. Une commande sans produit (`NULL`) ne trouve pas sa ligne dans
  `dim_product`, et c'est l'assertion « chaque commande trouve ses trois dimensions » (`unmatched == 0`) qui échoue.
- Avec des clés de substitution générées par `row_number()`, un nouvel utilisateur décale les `user_key` lors d'une
  reconstruction de `dim_user`. Tout `fact_orders` doit alors être reconstruit en même temps, sinon les clés pointent
  vers les mauvais utilisateurs. Des clés stables (hash de la clé naturelle, séquence persistante) évitent ce problème.
- `dim_user` écrase les attributs (SCD de type 1) : après un déménagement, les commandes passées affichent le nouvel
  état. Pour garder l'historique, il faut une dimension de type 2 : une ligne par version, avec `valid_from`,
  `valid_to`, `is_current` et une nouvelle clé de substitution par version, le fait pointant vers la version valide à
  la date de commande.
- `orders_by_state_month` répond vite et à bas coût à une seule question (état × mois). L'étoile répond à toutes les
  combinaisons (produit × jour, âge × état, etc.) sans nouvelle table, mais chaque requête paie les jointures et
  l'agrégation sur le grain fin.
