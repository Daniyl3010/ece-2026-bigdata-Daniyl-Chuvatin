# Module 03 - Lab 2 : Object storage avec S3

Lab réalisé sur Onyxia (service `vscode-pyspark`, bucket `user-d-chuvatin-ece`, backend SeaweedFS).

- `run-lab-2.sh` : toutes les commandes du lab, exécutées dans l'ordre
- `lab-2.log` : sortie complète de l'exécution (identifiants et signatures masqués)
- `lifecycle.json`, `policy.template.json`, `job-upload-bronze.yaml` : fichiers du lab

Adaptation : `limits.cpu` ajouté au Job (le quota Onyxia impose requests/limits CPU et mémoire).

## Observations

| Étape | Résultat observé |
|---|---|
| Upload / download | `diff` du fichier téléchargé : `identical` |
| Métadonnées | ETag d'un upload simple = MD5 du fichier (`b99d9e57...` des deux côtés) |
| Métadonnées utilisateur | `{"source": "dataset_users.py", "version": "1", "rows": "50"}` |
| Multipart (200 Mo) | ETag terminé par `-25` : 25 parts de 8 Mo |
| Versioning | 2 versions de `users.csv`, restauration de la v1 (`version 1 restored`), suppression = delete marker |
| Lifecycle | Les 3 règles sont acceptées et relues par `get-bucket-lifecycle-configuration` |
| Bucket policy | Suppression de `bronze/protected.csv` **refusée** (`AccessDenied`) : SeaweedFS applique la policy aux utilisateurs authentifiés |
| Cohérence | Lecture immédiate après écriture : `immediately available` |
| Job Kubernetes | `bronze/users.csv` et `bronze/orders.csv` déposés par le Job `upload-bronze` (conservés pour les modules suivants) |

## Réponses aux questions

1. **Pourquoi un Secret et pas un ConfigMap ?** Les identifiants sont sensibles. Un Secret peut être protégé
   séparément par RBAC, chiffré au repos, et n'est pas affiché par défaut. Un ConfigMap est lisible par tous ceux qui
   ont accès au namespace et finit souvent versionné dans Git.
2. **Et si le Job est relancé demain ?** Les identifiants Onyxia sont temporaires (session token) : le Job échouerait
   avec `ExpiredToken` / `InvalidAccessKeyId`. En production, on ne copie pas d'identifiants : le pod obtient les
   siens via son ServiceAccount (fédération d'identité type IRSA / Workload Identity, ou STS), ou un gestionnaire de
   secrets (Vault, External Secrets Operator) les renouvelle automatiquement.
3. **Ingestion quotidienne ?** Transformer le Job en CronJob (`schedule: "0 2 * * *"`, `concurrencyPolicy: Forbid`),
   lire les données depuis le système source plutôt qu'un ConfigMap, et partitionner par date
   (`bronze/orders/date=YYYY-MM-DD/...`) pour conserver l'historique.
