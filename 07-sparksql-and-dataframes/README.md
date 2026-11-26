# Module 07 - Lab PySpark : bronze → silver avec les DataFrames

Lab réalisé sur Onyxia (vscode-pyspark). Il lit `bronze/users.csv` et `bronze/orders.csv` depuis S3 (SeaweedFS) et
écrit la couche silver en Parquet (`silver/spark/`) et en tables Iceberg (`warehouse/silver/`, catalogue `hadoop`).

- `lab_silver.py` : tout le lab et les exercices 1, 2, 3 (cache des CSV bronze) et 4
- `run-lab-silver.sh` : lance le lab, liste les objets S3, versionne les métadonnées Iceberg et compare avec dbt
- `iceberg-package.sh`, `../setup-spark41.sh`, `../spark-conf/spark-defaults.conf` : adaptations à l'environnement (voir ci-dessous)
- `warehouse/` : métadonnées des tables Iceberg (`metadata.json`, manifest lists, manifests), sans les fichiers de données
- `lab-silver.log` : sortie complète (identifiants masqués)

## Adaptations à l'environnement

1. **Spark 4.3 vs Iceberg** : l'image fournit Spark 4.3.0, mais le seul runtime Iceberg publié est
   `iceberg-spark-runtime-4.1_2.13` (1.11.0 et 1.12.0). Avec Spark 4.3, `CREATE NAMESPACE` échoue :
   `IncompatibleClassChangeError: class org.apache.iceberg.spark.source.SparkView can not implement
   org.apache.spark.sql.connector.catalog.View, because it is not an interface` (l'API `View` a changé).
   Les labs 07 à 09 tournent donc sur **PySpark 4.1.4**, installé dans un venv séparé par `setup-spark41.sh`.
   Ce venv réutilise le connecteur S3A de l'image (hadoop-aws 3.5.0, SDK AWS, analytics-accelerator).
2. **Mémoire** : le service a une limite de 2000Mi, alors que le lab demande 4000Mi. Avec les réglages par défaut,
   le conteneur était `OOMKilled`. `spark-conf/spark-defaults.conf` limite donc la JVM : SerialGC, metaspace,
   code cache et mémoire directe plafonnés, `--driver-memory 512m`, `local[2]`.

## Résultats principaux

| Étape | Résultat |
|---|---|
| Bronze | `users` : 7 colonnes `string` + `birthdate: date` (adresse multiligne lue avec `multiLine=True`) |
| Déduplication par fenêtre | 2829 → 2832 avec 3 doublons injectés → 2829 |
| Version Spark SQL | identique à la version DataFrame (`asserts OK`) |
| Plan physique | `Exchange hashpartitioning(order_id)` → `Sort` → `WindowGroupLimit` (Partial puis Final) → `Window row_number()` |
| Parquet | 50 users, 2829 orders, 1 part-file par table |
| Iceberg | `lab.silver.users` et `lab.silver.orders` : 1 snapshot `overwrite`, 1 fichier de données (2829 lignes, 84 Ko) |
| Temps de construction de la couche silver | 44,4 s (session déjà démarrée) |
| Comparaison avec dbt (DuckDB) | orders 2829 / 2829, quantity 8615 / 8615, users 50 / 50 |

## Exercices

1. **`birthdate_is_valid`** : jointure avec la date de la première commande. 45 utilisateurs valides et 5 non valides.
   La version DataFrame et la version SQL donnent le même résultat (`rows differing: 0`). C'est aussi le même
   résultat que dans le lab dbt (5 dates de naissance incohérentes).
2. **Extraction du `zip_code`** (moyenne sur 5 exécutions) :

   | Version | Temps |
   |---|---|
   | `regexp_extract` | 202,5 ms |
   | UDF Python | 609,1 ms |
   | `pandas_udf` | 769,4 ms |

   Les trois versions donnent le même résultat (0 différence). La fonction native est 3 fois plus rapide : elle reste
   dans la JVM et Catalyst peut l'optimiser. Les UDF, elles, sérialisent les lignes vers des workers Python. Sur
   50 lignes, le coût fixe d'Arrow rend la `pandas_udf` plus lente que l'UDF simple. Elle ne devient intéressante
   qu'avec de gros volumes, quand la vectorisation compense ce coût.
3. **Cache** : `users_bronze` et `orders_bronze` sont mis en cache après la première lecture. Les plans suivants
   lisent alors `InMemoryRelation` / `InMemoryTableScan` au lieu de `FileScan csv` : S3 n'est plus relu et l'onglet
   Storage de l'UI montre les deux DataFrames.
4. **Append et time travel** : l'append crée un 2e snapshot (`append`) et la table passe de 2829 à 2830 lignes.
   `VERSION AS OF 5438519476788806489` relit bien l'état précédent (2829). Le répertoire Parquet passe lui aussi à
   2830 lignes, mais sans historique : l'état précédent est perdu. Il est ensuite restauré avec
   `rollback_to_snapshot` pour Iceberg, et en réécrivant le répertoire pour le Parquet.

## Réponses aux questions

**Session S3**
- Les identifiants sont temporaires (STS) et lus une seule fois, à la création de la session. Si le service redémarre,
  le job en cours est tué avec le pod (le driver est local). Une nouvelle session doit relire les variables
  d'environnement, renouvelées au démarrage du service. Un job qui dure plus longtemps que la validité du token
  échoue en `403 ExpiredToken`.
- `SimpleAWSCredentialsProvider` n'envoie que la clé d'accès et la clé secrète. Des identifiants temporaires exigent
  aussi le `session token`, d'où l'usage de `TemporaryAWSCredentialsProvider`.

**DataFrame vs SQL**
- Les deux versions produisent le même plan logique et les mêmes résultats (asserts OK).
- Pour une exploration ponctuelle, le SQL est plus rapide à écrire et plus lisible. Pour un modèle réutilisé par
  plusieurs collègues, je choisirais l'API DataFrame : elle se factorise en fonctions, se teste unitairement et les
  erreurs de colonnes sont détectées plus tôt.
- `regexp_extract()` renvoie `""` au lieu de NULL. Le même piège concerne l'extraction de `state` et `zip_code`, ainsi
  que les `split()` ou `element_at()` sur une adresse sans 2e ligne. Une chaîne vide est comptée comme une valeur
  dans un `groupBy` ou un `count`, alors qu'un NULL serait exclu. D'où le `nullif` ou le `when(col == "", None)`.

**Parquet**
- Il y a un seul part-file par table, car il n'y a qu'une partition à l'écriture (petit fichier source, puis
  `coalesce`/AQE). En général, Spark écrit un fichier par partition, en parallèle.
- `coalesce(1)` force une seule tâche d'écriture : on perd le parallélisme, une seule tâche doit traiter toutes les
  données (risque d'OOM ou de lenteur), et le fichier final est énorme et difficile à paralléliser à la lecture.

**Iceberg**
- Les données sont dans les fichiers `data/*.parquet`. Le reste décrit la table : `metadata/v*.metadata.json`
  (schéma, snapshots), les manifest lists `snap-*.avro`, les manifests `*-m0.avro` et `version-hint.text`.
  `silver/spark/orders.parquet/` ne contient que des données et un `_SUCCESS`.
- Pendant un overwrite d'un répertoire Parquet, un lecteur peut voir un mélange d'anciens et de nouveaux fichiers,
  voire des fichiers absents (lecture incohérente ou en erreur). Avec Iceberg, le commit est atomique : le lecteur
  voit soit l'ancien snapshot soit le nouveau, jamais un état intermédiaire.
- Avec le catalogue `hadoop`, le pointeur est `version-hint.text`, et S3 n'offre pas de renommage atomique ni de
  verrou. Deux commits simultanés peuvent écrire le même `vN+1.metadata.json`, et un commit est perdu. Un service
  de catalogue (REST/Polaris, Nessie, Glue, Hive) fait un compare-and-swap atomique du pointeur, détecte les conflits
  et ajoute aussi le contrôle d'accès.

**Comparaison avec dbt**
- Schémas : dbt/DuckDB produit `uuid` et `timestamp with time zone`, Spark produit `varchar` (string) et `timestamp`.
  Spark n'a pas de type UUID, donc les identifiants restent des chaînes. Les consommateurs perdent la validation du
  format et une jointure avec une colonne `uuid` demande un cast. Le stockage est aussi plus lourd (36 caractères
  au lieu de 16 octets).
- Disposition : dbt écrit un objet par modèle, plus simple à lire pour un consommateur. Spark écrit un répertoire de
  part-files, qui passe à l'échelle (écriture parallèle, fichiers de taille maîtrisée). Il faut alors lire avec un
  glob (`*.parquet`) ou passer par une table Iceberg.
- Au lieu des tests dbt, ce lab utilise des `assert` Python (comptes, unicité de `order_id`, absence de NULL). Pour
  avoir les mêmes garanties, il faudrait écrire des contrôles d'unicité (`groupBy().count() > 1`), de non-nullité,
  de valeurs acceptées (`isin`) et d'intégrité référentielle (anti-jointure orders → users), ou utiliser une
  bibliothèque de qualité de données (Great Expectations, Deequ, Soda).
- Le rôle de `ref()`/`source()` est joué par l'ordre des cellules et les variables Python : les DataFrames sont passés
  d'une étape à l'autre, sans graphe déclaré ni exécution sélective.
- dbt build prend quelques secondes sur DuckDB, contre 44 s ici. Ce n'est pas comparable : Spark a le coût du
  démarrage de la JVM, du téléchargement des jars, de la planification distribuée et des commits Iceberg. Ici il est
  en plus en local avec 512 Mo, alors que DuckDB est un moteur embarqué optimisé pour une seule machine.
- 10 Go par jour : dbt + DuckDB, sur une seule machine. 10 To par jour : Spark, pour le calcul distribué. Une équipe
  d'analystes qui ne connaît que SQL : dbt (avec DuckDB, ou avec Spark SQL comme adaptateur si le volume l'exige).
