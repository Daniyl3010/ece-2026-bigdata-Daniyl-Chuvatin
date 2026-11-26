# Module 04 - Lab DuckDB : SQL analytics

Lab réalisé sur Onyxia (DuckDB CLI + bibliothèque Python), sur les données `bronze/` du bucket `user-d-chuvatin-ece`.

- `run-lab-duckdb.sh` : script exécutant le lab (CLI, S3, Parquet, partitionnement, CSV vs Parquet, API Python)
- `lab-duckdb.sql` : toutes les requêtes du lab **et les 5 exercices** (exécutées dans `analytics.duckdb`)
- `lab-duckdb-large.sql` : conversion CSV → Parquet du gros jeu de données
- `orders_report.py` : script Python (copié dans `src/.../orders_report.py`, commande `uv run orders-report`)
- `lab-duckdb.log` : sortie complète (identifiants masqués)

## Résultats principaux

| Mesure | Valeur |
|---|---|
| users / orders | 50 / 2829 |
| Commandes orphelines, utilisateurs inactifs, doublons | 0 / 0 / aucun |
| Ex. 1 : commandes par utilisateur, quantité moyenne | 56,58 / 3,05 |
| Ex. 3 : heure la plus vendue | 6 h (385 unités) |
| Ex. 5 : utilisateurs ayant commandé les 6 produits | 45 |
| Partitionnement Hive, filtre `product = 'cookie'` | `Scanning Files: 1/6` |
| Gros jeu (5000 users) | 252 416 commandes, CSV 29,6 Mo → Parquet 11,4 Mo |
| `sum(quantity) GROUP BY product` | CSV : 28,2 MiB lus (15 GET) — Parquet : 203,5 KiB (4 GET) |
| `count(*) WHERE date >= '2100-01-01'` | 16 KiB lus, 1 GET (footer seulement) |
| `uv run orders-report` | 744/2297, 696/2154, 744/2192, 645/1972 (identique au lab) |

## Réponses aux questions

**Secret persistant**
- Le secret est un fichier de `~/.duckdb` : tout processus de l'utilisateur ou toute personne accédant au home peut le
  lire. Sur Onyxia, le risque est limité : identifiants STS temporaires, pod personnel isolé, home propre au service.
- Pour un Job Kubernetes : un ServiceAccount dédié avec des droits minimaux (RBAC), des identifiants injectés depuis un
  Secret restreint ou obtenus par fédération d'identité, et une policy S3 limitée au préfixe nécessaire.

**SUMMARIZE**
- `approx_unique` utilise HyperLogLog, un estimateur approximatif (erreur de quelques %), d'où 2871 au lieu de 2829
  (le lab donnait 40 / 3167 ; ici `user_uuid` = 50 exactement).
- Avec un gros fichier, l'échantillon peut donner un type trop étroit (ex. `BIGINT` alors qu'une ligne plus loin
  contient du texte) : la lecture échoue ou les valeurs deviennent NULL. Solution : définir le schéma explicitement.

**Parquet**
- `uuid` est presque incompressible : valeurs aléatoires toutes différentes, pas de dictionnaire ni de répétition.
- La taille compressée peut dépasser la taille brute : en-têtes de pages/dictionnaire + codec sur des données déjà
  denses (entiers/dates déjà encodés).

**Partitionnement**
- Partitionner par `uuid` crée un fichier minuscule par commande : des milliers de petits objets, beaucoup de requêtes
  GET/LIST, latence par objet élevée sur S3. Les petits fichiers sont l'anti-pattern classique du stockage objet.
- Pour des commandes qui arrivent chaque jour : partitionner par date (`date=YYYY-MM-DD`, ou mois si le volume est faible).

**CSV vs Parquet**
- Le fichier contient **3 row groups** (123 573, 124 276 et 4 567 lignes) ; les dates vont jusqu'à 2048, donc le filtre
  `date >= '2100-01-01'` élimine **les 3 row groups** grâce aux statistiques min/max du footer (seul le footer est lu).
- Si les commandes étaient mélangées, chaque row group couvrirait toute la période : les min/max ne permettraient plus
  d'éliminer de row group, et toute la colonne serait lue.
- Le CSV télécharge tout le fichier (réseau) puis le parse ligne par ligne (CPU) ; le Parquet ne lit que 2 colonnes
  compressées, sans parsing. L'écart de volume (28 MiB contre 0,2 MiB) est dû au réseau/format colonne, le reste du
  temps au parsing du texte.
