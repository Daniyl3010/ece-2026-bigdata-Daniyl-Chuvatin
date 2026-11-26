# Module 05 - Lab dbt : bronze → silver avec dbt et DuckDB

Projet dbt `lab_medallion` (adaptateur `dbt-duckdb`), sources = CSV du bucket `s3://user-d-chuvatin-ece/bronze/`.

- `run-lab-dbt.sh` : exécution complète du lab (debug, show, seed, run, test, build, ls, docs, export Parquet,
  expérience de matérialisation) ; sortie dans `lab-dbt.log`
- `models/bronze/sources.yml`, `models/silver/stg_users.sql`, `models/silver/stg_orders.sql`, `models/silver/silver.yml`
- `tests/` : tests singuliers ; `seeds/` : données de référence

Remarque : le lab utilise `relationships: to: ref('states')` sans fournir ce seed ; il a été créé
(`seeds/states.csv`, 50 États + DC + territoires + régions militaires AA/AE/AP).

## Résultats

| Étape | Résultat |
|---|---|
| `dbt debug` | All checks passed |
| `dbt build` | `PASS=22 WARN=1 ERROR=0` (seeds + 2 vues + tests) |
| Test ZIP/État (exercice 4) | `WARN 49` : 49 utilisateurs sur 50 ont un code postal incohérent avec leur État (générateur aléatoire) |
| `birthdate_is_valid` (exercice 3) | 5 utilisateurs nés après leur première commande → `birthdate` = NULL ; `assert_orders_after_user_birth` passe |
| Export Parquet `silver/dbt/orders.parquet` vs vue `stg_orders` | 2829 = 2829 lignes, 0 ligne différente (`EXCEPT`) |
| Matérialisation `table` vs `view` (exercice 5) | base DuckDB 1,3 Mo en `table`, 780 Ko en `view` |

## Exercices

1. **`username_normalized`** : `lower(trim(username))`, documenté, testé `not_null` + `unique`.
2. **Validation des commandes** : `accepted_values` sur `product` et `quantity`, `relationships` vers `stg_users`,
   test singulier `assert_orders_quantity_positive` (quantité > 0).
3. **Dates de naissance invalides** : jointure avec la première commande (depuis la source) ; une date postérieure
   devient NULL, la colonne `birthdate_is_valid` garde l'information ; le test singulier passe.
4. **ZIP incohérents** : seed `state_zip_ranges` (préfixes USPS à 3 chiffres) + test singulier en `warn`.
   - Origine : une source officielle (USPS / recensement), stockée en seed car petite, stable et versionnée avec le code.
   - La validation se fait en silver (qualité de la donnée), en `warn` pour surveiller sans bloquer le pipeline.
   - Si la référence change, on met à jour le seed et on relance `dbt build` : historique visible dans Git.
5. **Matérialisation** : en `view`, la requête est stockée et exécutée à chaque lecture (relit le CSV sur S3, toujours
   à jour, aucun stockage) ; en `table`, les données sont copiées dans DuckDB au moment du `dbt build` (lectures
   rapides, plus de stockage, données figées jusqu'au prochain build). Configuration remise en `view`.

## Réponses aux questions

- **Bronze intact** : si un bug de transformation est découvert 6 mois plus tard, on corrige le modèle et on
  reconstruit le silver depuis le bronze brut, sans rien perdre ni redemander les données à la source.
- **Format pour une ingestion horaire sur des années** : Parquet (colonnes, compression, statistiques) partitionné par
  date (`date=YYYY-MM-DD/`), voire une table Iceberg, au lieu d'un gros CSV relu en entier.
- **Vue** : interroger une vue exécute sa requête (donc relit les sources). Préférable si les données sont petites,
  changent souvent, ou si la fraîcheur prime sur la performance ; une table est préférable pour des lectures
  fréquentes et coûteuses.
- **UUID** : 16 octets en binaire contre 36 caractères (≈ 36 octets + en-tête) en `VARCHAR`.
- **Stratégies pour les dates de naissance** : dashboard d'âge → remplacer les dates invalides par NULL (ou rejeter
  ces lignes) pour ne pas afficher d'âges faux ; dashboard des ventes par région → garder toutes les commandes,
  la date de naissance n'intervient pas (simple warning).
- **ZIP aléatoires** : un test de relation État ↔ plage de codes postaux, avec une table de référence des préfixes ZIP
  par État (c'est l'exercice 4).
