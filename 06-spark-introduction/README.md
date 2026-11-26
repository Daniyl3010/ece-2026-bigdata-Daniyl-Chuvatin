# Module 06 - Lab PySpark RDD

Lab réalisé sur Onyxia (service vscode-pyspark, Spark 4.3.0, Scala 2.13, Java 21), en `local[2]` avec 1 Go de
mémoire driver (limite mémoire du pod). Les données sont `bronze/users.csv` et `bronze/orders.csv` du bucket
`user-d-chuvatin-ece`.

- `lab_rdd.py` : tout le lab et les 4 exercices
- `run-lab-rdd.sh` : télécharge les CSV, lance `spark-submit` et écrit `lab-rdd.log`
- `lab-rdd.log` : sortie complète. L'exception `ValueError` qu'on y voit est provoquée volontairement (ligne malformée).

## Résultats principaux

| Étape | Résultat |
|---|---|
| Partitions de `textFile()` (users / orders) | 2 / 2 (`defaultMinPartitions = 2`) |
| `repartition(8)` / `coalesce(1)` | 8 / 1 |
| `orders_data.count()` appelé deux fois | 2829 et 2829, avec 2 stages créés (le fichier est relu) |
| `users_lines.count()` / lignes commençant par un UUID | 101 / 50 (adresses sur 2 lignes) |
| Ligne de commande avec une virgule en trop | `ValueError: too many values to unpack (expected 5, got 6)` |
| `reduceByKey` et `groupByKey` | mêmes résultats (`same result: True`) |
| Shuffle écrit : `reduceByKey` / `groupByKey` | 2513 o / 6230 o (8 enregistrements chacun) |
| Déduplication manuelle | 2829 → 2829 (aucun doublon) |
| `join` / `leftOuterJoin` | 2829 / 2829 |

## Exercices

1. **`aggregateByKey`** : calcule `(order_count, total_quantity)` en une seule passe, par exemple
   `09a0a0f6… 83 commandes, 253 unités, moyenne 3,05`. Le résultat est identique à `reduceByKey`
   (`consistent with reduceByKey: True`).
2. **Commande orpheline** : on ajoute un `user_id` inexistant, puis on fait un `leftOuterJoin` et on filtre les
   lignes où l'utilisateur vaut `None`. Résultat : `orders without user: 1 ['fake-order']`.
3. **API DataFrame** : `groupBy("user_id").sum("quantity")` s'écrit en 1 ligne, contre environ 10 pour la version
   RDD (parsing + map + reduceByKey).
   - `.explain()` montre `FileScan csv → HashAggregate(partial_sum) → Exchange hashpartitioning(8) → HashAggregate(sum)`.
   - `toDebugString()` montre une chaîne `HadoopRDD → MapPartitionsRDD → PythonRDD → PairwiseRDD → ShuffledRDD`.
   - Le DataFrame fait donc lui aussi une pré-agrégation avant le shuffle, mais sans passer par les workers Python.
4. **`cache()`** :

   | | `orders_rdd.count()` | `user_quantity.count()` |
   |---|---|---|
   | avec cache | 151,5 ms | 123,8 ms |
   | sans cache | 183,8 ms | 396,2 ms |

   Avec le cache, l'onglet Storage affiche le RDD 17 (2 partitions en mémoire, 168 Ko). Sans le cache, il est vide.
   Le gain est faible ici car le fichier est petit, mais sans cache chaque action relit et reparse le CSV.

## Réponses aux questions

**Partitions**
- Pour un petit fichier, `textFile()` utilise `minPartitions = defaultMinPartitions = min(defaultParallelism, 2)`, donc 2.
  Sur un gros fichier, c'est la taille de bloc / split Hadoop qui fixe le nombre de partitions (un split par bloc).
- `repartition()` fait toujours un shuffle complet. `coalesce()` ne fait que fusionner des partitions existantes,
  sans shuffle, et ne peut que réduire leur nombre.

**Évaluation paresseuse**
- Oui, un deuxième `count()` crée un nouveau stage : sans cache, Spark ré-exécute toute la lignée depuis la
  lecture du fichier. Les transformations ne sont que des plans, seule l'action déclenche un calcul.
- Un `.cache()` sur `orders_data` (ou sur `orders_rdd` à l'étape de parsing) change ce comportement : la deuxième
  action relit les partitions en mémoire.

**Adresses sur plusieurs lignes**
- `spark.read.csv(multiLine=True)` utilise un vrai parser CSV qui gère les guillemets. Il lit chaque fichier en
  entier, sans le découper, pour ne pas couper un champ entre guillemets. `textFile()` découpe simplement sur `\n`.
- Un lecteur ligne par ligne n'est sûr que si chaque enregistrement tient sur une seule ligne, sans saut de ligne
  dans les valeurs. C'est le cas du JSON Lines ou d'un CSV sans champ multiligne.

**Parsing manuel**
- Avec une virgule en trop, `line.split(",")` renvoie 6 champs et le dépaquetage lève `ValueError`. La tâche
  échoue et le job entier est annulé (voir le log).
- Le DataFrame API applique le schéma et le mode du lecteur CSV (`PERMISSIVE`, `DROPMALFORMED`, `FAILFAST`) au
  moment de l'exécution, quand les lignes sont lues. En `PERMISSIVE`, une ligne invalide donne des NULL au lieu
  d'une exception.

**reduceByKey / groupByKey**
- `groupByKey` envoie toutes les valeurs individuelles sur le réseau : 6230 octets écrits en shuffle, contre
  2513 pour `reduceByKey`, qui ne transfère qu'une somme partielle par clé et par partition. Il consomme aussi plus de
  mémoire côté réception.
- `groupByKey` est nécessaire quand l'opération a besoin de toutes les valeurs d'une clé et ne se décompose pas en
  combinaison associative. Exemples : la médiane, un tri complet des commandes d'un utilisateur, ou une liste
  complète de valeurs.

**Déduplication**
- Ici, c'est le shuffle de `reduceByKey` sur la clé `order_id` qui joue le rôle du `partitionBy()` : toutes les
  lignes d'un même `order_id` arrivent dans la même partition.
- La fonction fenêtre (`row_number() OVER (PARTITION BY order_id ORDER BY …)`) exprime l'intention plus directement.
  La version `reduceByKey` cache la règle de choix dans le combiner.

**Jointure**
- Pour éviter le shuffle, les deux RDD doivent être co-partitionnés : même `Partitioner` (par exemple
  `partitionBy(n)` avec le même `HashPartitioner`) et même nombre de partitions, de préférence persistés.
- Avec `leftOuterJoin()`, une commande sans utilisateur est conservée avec `(order, None)` au lieu d'être supprimée
  (exercice 2).
- Un `.collect()` sur `enriched` rapatrie tout dans le driver. Sur un gros jeu de données, le driver manque de
  mémoire (OOM), ce qui est critique ici avec 1 Go de driver. Il vaut mieux filtrer ou agréger d'abord, ou utiliser
  `take()` ou une écriture distribuée.
