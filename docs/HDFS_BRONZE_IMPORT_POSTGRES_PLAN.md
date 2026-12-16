# Rapport d’exécution — Bronze Hespress, PostgreSQL et dashboard

Date du contrôle : 29 novembre 2026 (UTC)

Ce rapport consigne les corrections HDFS, l’initialisation du schéma existant, le chargement complet et idempotent, l’inspection du dashboard et le test isolé Bronze vers Silver. Aucun entraînement ni nouvelle inférence E2 n’a été effectué. Le schéma PostgreSQL existant a été initialisé sans créer une architecture différente; le code source du dashboard et sa configuration Docker n’ont pas été modifiés.

## 1. Import du corpus brut Hespress dans Bronze

### Source et inventaire

- Source locale : `data/raw/hespress/v1/`.
- Dataset : `tariqmassaoudi/hespress`, version 1, source déclarée CC0 dans le manifeste local.
- Les cinq CSV de commentaires contiennent **139 166 lignes** au total.
- Les cinq CSV d'articles contiennent **5 000 lignes** au total.
- Les 10 CSV et les deux fichiers de provenance originaux (`manifest.json` et `source_metadata_20261028T213518299311Z.json`) ont été copiés sans modifier les originaux.
- Les empreintes SHA-256 et tailles des 10 CSV correspondent au manifeste local. Les empreintes SHA-256 des 12 fichiers sources et de provenance ont aussi été comparées octet par octet avec leur copie HDFS.

### Destination et permissions

```text
/data/lahjalens/bronze/hespress/v1/20261129T134927Z_df2f9a90
```

Cette exécution contient 13 fichiers : les 10 CSV, les deux fichiers de provenance d'origine et `bronze_import_manifest.json`, qui consigne le run d'import, les empreintes, les volumes et les chemins Silver/Gold associés.

- Taille logique HDFS : **91 429 596 octets**.
- Espace HDFS répliqué : **182 859 192 octets**.
- Réplication de chacun des 13 fichiers : **2**.
- Répertoire d'exécution : propriétaire `spark:supergroup`, mode `700`.
- Fichiers : propriétaire `spark:supergroup`, mode `600`.
- Lecture HDFS vérifiée sous l'identité HDFS `spark`; les 12 empreintes d'origine concordent.
- `fsck` du nouveau dossier : 13 blocs, aucun bloc sous-répliqué, manquant ou corrompu.

La racine `/data/lahjalens/bronze` reste `hadoop:supergroup`, mode `755`, sans ACL ajoutée. Seuls les nouveaux parents Hespress nécessaires et le répertoire versionné de cette exécution ont été créés; aucune permission d'un dataset existant n'a été changée.

### Relation avec Silver et Gold déjà produits

Les sorties existantes sont associées au run d'inférence `20261129T123750Z_e4e7e846` :

```text
Silver: /data/lahjalens/silver/hespress/full_e2/20261129T123750Z_e4e7e846
Gold:   /data/lahjalens/gold/hespress/full_e2/20261129T123750Z_e4e7e846
E2:     /data/lahjalens/models/sentiment/experiments/mac_multidataset/20261115T190123Z_9cb0026f/e2
```

Le notebook 11 lit les CSV depuis le répertoire local monté `data/raw/hespress/v1/`, puis écrit Silver et Gold dans HDFS. **Les sorties Silver et Gold existantes n'ont pas été calculées depuis le chemin Bronze HDFS créé ici.** L'import Bronze a été fait ensuite. Les empreintes concordantes établissent que les octets copiés dans Bronze correspondent aux sources locales; elles ne changent pas la provenance historique du calcul. L'inférence des 139 166 commentaires n'a pas été relancée.

## 2. Correction des 20 fichiers E0 sous-répliqués

Avant l'opération, chaque fichier ci-dessous avait une réplication cible de 3, avec deux réplicas vivants, un sur chacun des deux DataNodes. Chaque fichier a ensuite reçu une commande HDFS individuelle `hdfs dfs -setrep -w 2 <fichier>`; aucune commande récursive n'a été utilisée.

```text
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/0_RegexTokenizer_62070ae4c7b9/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/1_HashingTF_7a7d056cadc0/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/2_IDF_86caf7077bc2/data/part-00000-fee5c04e-8e7a-47cd-88cb-96af47bd3bd2-c000.snappy.parquet
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/2_IDF_86caf7077bc2/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/3_HashingTF_7914774ded37/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/4_IDF_6f2acdcc05de/data/part-00000-d63b2454-23b2-42b6-91f5-94dae5d02aa4-c000.snappy.parquet
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/4_IDF_6f2acdcc05de/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/5_VectorAssembler_060a730e5a91/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/6_LogisticRegression_575adececef6/data/part-00000-4bd6ace6-2fd6-446d-a22b-a295906f790e-c000.snappy.parquet
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/lr_word_char/stages/6_LogisticRegression_575adececef6/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/experiments/20261115T014515Z/metrics/part-00000
/data/lahjalens/models/afrisenti_v1/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/metrics/part-00000
/data/lahjalens/models/afrisenti_v1/stages/0_RegexTokenizer_3fdb5ebe6708/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/stages/1_HashingTF_5649ee41c71a/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/stages/2_IDF_01585e413798/data/part-00000-d6ad5c39-a4f2-4859-a09c-689bf5ae2746-c000.snappy.parquet
/data/lahjalens/models/afrisenti_v1/stages/2_IDF_01585e413798/metadata/part-00000
/data/lahjalens/models/afrisenti_v1/stages/3_LogisticRegression_3eb24ec60d32/data/part-00000-d43e16a9-686d-4846-9336-887004e6a027-c000.snappy.parquet
/data/lahjalens/models/afrisenti_v1/stages/3_LogisticRegression_3eb24ec60d32/metadata/part-00000
```

Résultats après correction :

- Les 20 commandes ont réussi; chaque fichier indique maintenant une réplication cible de 2.
- Les 20 fichiers E0 ont été relus; leur taille HDFS concorde avec le nombre d'octets lus.
- `fsck /` après les corrections : 697 blocs, 0 bloc sous-répliqué, 0 manquant, 0 corrompu.
- Le modèle E2 reste accessible dans HDFS (75 entrées listées).
- Après l'import Bronze, le contrôle global final indique 710 blocs, 0 sous-répliqué, 0 manquant et 0 corrompu.

Aucune configuration HDFS n'a été modifiée et aucun DataNode n'a été ajouté.

## 3. Initialisation et chargement PostgreSQL (exécutés)

### État avant initialisation

- Base ciblée : `lahjalens_db`, conteneur `lahjalens-postgres`, utilisateur `lahja_user`.
- Le schéma `lahjalens` existait mais ne contenait aucune table.
- Le script `src/warehouse/schema.sql` décrit 4 tables, 5 index et 6 vues, avec clés primaires, clés étrangères et contraintes de contrôle. Il a été réutilisé tel quel; aucune architecture ni configuration Docker n'a été ajoutée.
- Aucun `DROP` ou `TRUNCATE` n'a été exécuté.
- Le conteneur `warehouse-loader` n'a pas PySpark dans son interpréteur Python par défaut. Le chargeur existant a donc été lancé avec `/opt/spark/bin/spark-submit` dans le même conteneur, sur `spark://spark-master:7077`. Aucun changement du comportement historique de `load_gold.py` n'a été nécessaire.

Initialisation utilisée :

```powershell
Get-Content -Raw -LiteralPath 'src/warehouse/schema.sql' |
  docker exec -i lahjalens-postgres psql -X -v ON_ERROR_STOP=1 -U lahja_user -d lahjalens_db
```

### Chargement des 5 000 articles

Gold contient les articles liés aux commentaires; il ne couvre que 4 602 identifiants d'article. Les 398 autres articles présents dans le corpus ne peuvent donc pas être ajoutés par `load_gold.py`. Un chargeur additif indépendant a été créé : `src/warehouse/load_hespress_articles.py`. Il lit les CSV d'articles depuis Bronze HDFS, contrôle les identifiants, les doublons et les volumes, puis effectue un upsert transactionnel dans la table existante `lahjalens.articles`.

Commande exécutée deux fois, avec le même Bronze :

```powershell
docker compose run --rm --user spark warehouse-loader `
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
  --conf spark.driver.host=warehouse-loader `
  --conf spark.driver.bindAddress=0.0.0.0 `
  /opt/lahjalens/src/warehouse/load_hespress_articles.py `
  --bronze-path hdfs://namenode:9000/data/lahjalens/bronze/hespress/v1/20261129T134927Z_df2f9a90 `
  --batch-size 500 --expected-rows 5000
```

Applications Spark : `app-20261129142643-0006` et `app-20261129142744-0007`. Les deux exécutions ont chacune lu et upserté 5 000 lignes, avec 1 000 articles par rubrique et 5 000 identifiants distincts. La seconde n'a créé aucun doublon.

### Chargement du Gold complet

Le Gold d'échantillon de 1 000 du notebook 08 n'a pas été chargé. La commande suivante a été exécutée deux fois :

```powershell
docker compose run --rm --user spark warehouse-loader `
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 `
  --conf spark.driver.host=warehouse-loader `
  --conf spark.driver.bindAddress=0.0.0.0 `
  /opt/lahjalens/src/warehouse/load_gold.py `
  --gold-path hdfs://namenode:9000/data/lahjalens/gold/hespress/full_e2/20261129T123750Z_e4e7e846 `
  --batch-size 500
```

Applications Spark : `app-20261129142804-0008` et `app-20261129142850-0009`. Chacune a terminé avec 139 166 lignes Gold et 139 166 prédictions persistées.

## 4. Vérifications SQL, idempotence et cohérence

Après la seconde exécution, les nombres PostgreSQL étaient :

| Table | Lignes | Contrôle |
|---|---:|---|
| `lahjalens.articles` | 5 000 | 5 000 `article_id` distincts, 1 000 par rubrique |
| `lahjalens.comments` | 139 166 | 139 166 `event_id` distincts |
| `lahjalens.sentiment_predictions` | 139 166 | 139 166 événements prédits |
| `lahjalens.inference_runs` | 1 | run complet marqué `completed` |

Les 5 000 articles comptés incluent les 398 articles sans commentaire lié. Tous les commentaires ont un article correspondant. Il n'y a aucune prédiction orpheline et aucun des `sample_id` de l'ancien échantillon de 1 000 n'a été chargé.

Distribution obtenue dans PostgreSQL, identique au Gold HDFS :

| Sentiment prédit | Nombre |
|---|---:|
| negative | 76 669 |
| neutral | 42 295 |
| positive | 20 202 |
| **Total** | **139 166** |

Comptages par rubrique et sentiment (les valeurs sont des sorties du modèle, pas des annotations) :

| Rubrique | negative | neutral | positive |
|---|---:|---:|---:|
| art-et-culture | 4 810 | 2 289 | 3 469 |
| economie | 14 657 | 10 631 | 2 788 |
| politique | 26 216 | 13 046 | 6 595 |
| societe | 27 496 | 13 946 | 5 113 |
| sport | 3 490 | 2 383 | 2 237 |

La provenance stockée dans `inference_runs` est le run `20261129T123750Z_e4e7e846`, modèle `e2-afrisenti-mac-20261115T190123Z_9cb0026f`, preprocessing `e2_pipeline_internal`, source `hespress`, chemin Gold complet ci-dessus, `row_count=139166`, `status=completed`, `labels_available=false`.

Les empreintes calculées indépendamment sur HDFS et PostgreSQL correspondent :

- identifiants d'événement : `2f577bd46a49b7d24895a598e0809751`;
- couples identifiant + texte original : `214954b109cd34e41f81dd76cb056ff7`;
- identifiants d'article : `1f4bd9586aad598db926a8d36a2dc451`.

Ces MD5 servent ici de témoins de parité des ensembles comparés, pas de mécanisme de sécurité. Les contrôles PostgreSQL ont trouvé 0 prédiction orpheline, 0 commentaire sans article, 0 identifiant de l'échantillon initial chargé. `v_data_quality` indique 0 run en échec, 0 probabilité invalide, 0 texte manquant, 0 article manquant et 139 166 prédictions.

### Requêtes SQL de contrôle

Les requêtes ont été exécutées directement dans le conteneur PostgreSQL. Les comptages de tables utilisés pour le contrôle final :

```sql
SELECT 'articles' AS relation, COUNT(*) AS rows FROM lahjalens.articles
UNION ALL SELECT 'comments', COUNT(*) FROM lahjalens.comments
UNION ALL SELECT 'predictions', COUNT(*) FROM lahjalens.sentiment_predictions
UNION ALL SELECT 'runs', COUNT(*) FROM lahjalens.inference_runs;

SELECT predicted_sentiment, COUNT(*)
FROM lahjalens.sentiment_predictions
GROUP BY predicted_sentiment ORDER BY predicted_sentiment;

SELECT article_topic, predicted_sentiment, COUNT(*)
FROM lahjalens.v_latest_predictions
GROUP BY article_topic, predicted_sentiment
ORDER BY article_topic, predicted_sentiment;

SELECT COUNT(*) AS orphan_predictions
FROM lahjalens.sentiment_predictions p
LEFT JOIN lahjalens.comments c USING (event_id)
WHERE c.event_id IS NULL;

SELECT COUNT(*) AS comments_without_article
FROM lahjalens.comments c
LEFT JOIN lahjalens.articles a USING (article_id)
WHERE a.article_id IS NULL;

SELECT COUNT(*) AS initial_sample_ids_loaded
FROM lahjalens.comments
WHERE event_id LIKE 'hespress:v1:%';
```

Lancement depuis PowerShell :

```powershell
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 `
  -U lahja_user -d lahjalens_db -P pager=off
```

### Identité métier des commentaires

Le contrat existant de `load_gold.py` remplit `comments.comment_id` avec la valeur de `event_id`; `event_id` est aussi unique dans la table. Cela permet l'upsert idempotent de ce corpus et de ce run. Le champ `comment_id` est donc ici un alias technique de l'identifiant d'événement, pas un identifiant métier stable fourni par la source. Une collecte future peut produire plusieurs événements pour un même commentaire logique; cette identité doit être clarifiée avant de fusionner plusieurs sources ou replays. Aucun identifiant historique n'a été refactorisé.

## 5. Dashboard : démarré et inspecté, code non modifié

Le démarrage Compose standard sur le port 8501 n'a pas pu prendre ce port, déjà occupé par le conteneur indépendant `novashop-mdm` (`127.0.0.1:8501`). Ce conteneur n'a pas été arrêté et la configuration du projet n'a pas été changée. Le dashboard LahjaLens a été démarré en conteneur temporaire sur le port 8502 :

```powershell
docker compose run -d --rm -p 8502:8501 dashboard
```

Contrôles observés : `http://127.0.0.1:8502/_stcore/health` répond HTTP 200 avec `ok`; l'interface Streamlit s'ouvre et les cinq pages ont été inspectées. Le service reste accessible sur `http://localhost:8502`.

- **Overview** : 139 166 commentaires analysés, 20 202 prédits positifs, 76 669 négatifs, 42 295 neutres, cinq rubriques et un modèle; donut global et volumes par rubrique.
- **Sentiment Analysis** : graphique des sentiments par rubrique et tableau croisé correspondant aux nombres SQL ci-dessus.
- **Data Explorer** : filtres rubrique, source, sentiment et version du modèle; recherche texte, bascule d'affichage du texte, probabilités par commentaire, pages de 25, 50 ou 100 lignes. La limite de 100 concerne chaque page : l'ensemble complet reste accessible par pagination. Aucun plafond à 1 000 lignes n'a été observé.
- **Model Monitoring** : le run complet est visible avec son chemin Gold, 139 166 lignes et `labels_available=false`.
- **Data Quality** : aucun run en échec, aucune probabilité invalide, aucun commentaire ou article manquant, 139 166 prédictions.

Les catégories sont les rubriques des articles Hespress; elles ne représentent pas un topic modeling du commentaire. Les sentiments sont explicitement affichés comme prédictions E2, pas comme vérité humaine. Aucun graphique de tendance temporelle artificielle n'est affiché.

Les requêtes `EXPLAIN ANALYZE` observées sont adaptées à cette volumétrie, mais montrent des tris qui débordent sur disque : environ 391 ms pour la vue d'ensemble, 173 ms pour l'agrégation rubrique × sentiment et 200 ms pour une page Explorateur de 100 lignes, qui parcourt et trie le résultat de la vue latest. Ces mesures locales sont indicatives; le coût de tri de l'Explorateur pourra être optimisé si le volume croît.

Fonctions prioritaires qui manquent encore dans les vues actuelles :

1. KPI du nombre total d'articles;
2. parts/proportions des sentiments par rubrique (le tableau actuel montre uniquement les nombres absolus);
3. graphique des articles les plus commentés;
4. distribution agrégée des scores de prédiction (les probabilités individuelles sont disponibles dans l'Explorateur, sans graphique de distribution).

Aucun fichier source du dashboard n'a été modifié; ces adaptations sont présentées pour validation avant de les implémenter.

## 6. Test isolé Bronze HDFS → Silver

Le notebook `notebooks/13_bronze_to_silver_sample.ipynb` a été créé puis exécuté intégralement avec Run All. Il lit directement les CSV depuis le Bronze versionné et écrit un chemin Silver distinct :

```text
Bronze : /data/lahjalens/bronze/hespress/v1/20261129T134927Z_df2f9a90
Silver : /data/lahjalens/silver/hespress/bronze_replay_sample/20261129T144558Z_0624a1ef
Run    : 20261129T144558Z_0624a1ef
Spark  : app-20261129144601-0012, Spark 3.5.7, spark://spark-master:7077
```

Résultats du notebook :

- Spark a parcouru 139 166 commentaires Bronze et 5 000 articles; aucune donnée brute n'a été modifiée.
- Le Silver isolé contient 100 lignes, soit 20 par rubrique; les 100 `event_id` sont distincts.
- Jointure article/commentaire : 0 article sans correspondance; textes vides ou nuls : 0.
- Les 15 colonnes correspondent exactement au contrat Silver du notebook 11; `event_time` et `language` restent nuls, le texte original est conservé.
- Cinq fichiers Parquet ont été écrits et relus; facteur de réplication constaté : 2.
- Les journaux de l'application confirment l'exécution sur les deux workers Spark.
- Aucun modèle, preprocessing E2, entraînement ou Gold n'a été exécuté dans ce test.
- Le chemin est nouveau et versionné; le job refuse un chemin déjà existant (`errorifexists`). Le Silver et le Gold complets n'ont pas été touchés.

Un premier essai a écrit un autre échantillon isolé sous `/data/lahjalens/silver/hespress/bronze_replay_sample/20261129T144444Z_fb583dfa`, puis a échoué pendant une introspection post-écriture utilisant une méthode absente de cette version de PySpark. Ce résultat n'a pas été promu comme run validé et a été conservé, sans suppression, conformément à la contrainte de conservation des données. Le notebook corrigé utilise les journaux de soumission Spark pour identifier les workers et a ensuite terminé avec succès.

## 7. Vérifications et commandes de reprise

- `python -m pytest -q tests/test_warehouse_dashboard.py` : **4 tests réussis**. Pytest a affiché un avertissement d'accès refusé au cache existant `.pytest_cache`; aucun changement de permissions ni suppression du cache n'a été tenté.
- `jupyter nbconvert --execute --to notebook --inplace --ExecutePreprocessor.timeout=900 notebooks/13_bronze_to_silver_sample.ipynb` : terminé avec code 0; les cellules code ont toutes un compteur d'exécution, aucune erreur n'est enregistrée, la table de synthèse est rendue dans la sortie.
- Vérification HDFS des deux chemins d'échantillon : chacun contient cinq fichiers Parquet; le notebook valide le chemin réussi et son facteur de réplication 2.
- Vérification finale PostgreSQL : 5 000 articles, 139 166 commentaires, 139 166 prédictions, un run; 0 orphelin et 0 identifiant d'échantillon initial.
- Dashboard : healthcheck HTTP 200 sur le port 8502.

Aucun entraînement, push Git, modification Docker, modification de notebook historique ou modification de source du dashboard n'a été effectué. Les changements locaux préexistants restent préservés.
