# Rapport Machine Learning — LahjaLens

Ce document synthétise la comparaison des modèles, le tuning d'hyperparamètres, l'évaluation finale sur le jeu de test et la sauvegarde du pipeline Spark MLlib dans HDFS, conformément aux exigences du cahier des charges.

## 1. Jeu de données et séparation

- **Tâche retenue :** classification de sentiments à 3 classes (`0 = negative`, `1 = neutral`, `2 = positive`).
- **Corpus d'entraînement :** **AfriSenti (`ary`, darija marocaine)**, licence **CC BY 4.0**, splits officiels nettoyés et audités dans `data/processed/afrisenti/v1/` ([audit.json](data/processed/afrisenti/v1/audit.json)) :
  - `train` : **5 563** commentaires (`negative` : 1 657 | `neutral` : 2 161 | `positive` : 1 745)
  - `dev` : **492** commentaires (`negative` : 138 | `neutral` : 189 | `positive` : 165)
  - `test` : **2 961** commentaires (`negative` : 850 | `neutral` : 967 | `positive` : 1 144)
- **Pourquoi ne pas entraîner sur `data/processed/hespress/comments_ml.csv` :** l'inspection a montré que sa colonne `target_sentiment` reflète le signe de `score` (votes des lecteurs Hespress) et non le sentiment réel du commentaire. Hespress reste donc utilisé pour l'ingestion, le replay Kafka et l'inférence aval.
- **Anti-fuite :**
  - Les transformations apprises (`CountVectorizer`, `IDF`) et la pondération inverse des classes (`{0: 1.1191, 1: 0.8581, 2: 1.0627}`) sont ajustées **uniquement sur `train`**.
  - `dev` sert exclusivement à comparer les 3 techniques et à régler les hyperparamètres.
  - `test` sert uniquement à l'évaluation finale.

## 2. Pipeline embarqué pour l'inférence

Implémenté dans `src/ml/train_sentiment_model.py`, le `PipelineModel` sauvegardé inclut 12 étapes :

1. `SQLTransformer` : nettoyage script-aware (minuscules, suppression URLs/mentions, normalisation des variantes de l'alif et retrait des diacritiques/tatweel arabes, réduction des lettres répétées à 2 maximum, conservation de l'Arabizi, des chiffres, de la négation et des emojis).
2. `SQLTransformer` + `CountVectorizerModel` (`vocabSize=30000`, `minDF=2`) + `IDFModel` + `Normalizer(p=2.0)` : n-grammes de caractères (3 à 5).
3. `RegexTokenizer` + `CountVectorizerModel` (`vocabSize=20000`, `minDF=2`) + `IDFModel` + `Normalizer(p=2.0)` : tokens de mots.
4. `VectorAssembler` + `Normalizer(p=2.0)` : vecteur `features` combiné et normalisé L2.
5. Classifieur final (`NaiveBayesModel`).

Le nettoyage étant intégré dans le `PipelineModel`, le job Spark Structured Streaming n'a qu'à charger le modèle au démarrage et appeler `.transform(stream_df)` sur la colonne `comment_text`.

## 3. Comparaison des techniques ML sur `dev` (492 commentaires)

Run cluster : `20261129T204756Z` sur `spark://spark-master:7077` (Spark `3.5.7`).

| Modèle | Accuracy (`dev`) | Macro-F1 (`dev`) | Weighted-F1 (`dev`) | Temps (s) |
|---|---:|---:|---:|---:|
| Référence simple (classe majoritaire `neutral`) | 0,3841 | 0,1850 | 0,2132 | — |
| `LogisticRegression` (multinomiale, `regParam=0.1`) | 0,7175 | 0,7154 | 0,7183 | 53,58 |
| `OneVsRest` + `LinearSVC` (`regParam=0.1`) | 0,7236 | 0,7211 | 0,7238 | 109,79 |
| **`NaiveBayes` (multinomial, `smoothing=1.0`)** | **0,7419** | **0,7325** | **0,7366** | **14,16** |

Technique retenue sur `dev` selon le Macro-F1 : **`NaiveBayes`**.

## 4. Model tuning sur `NaiveBayes` (`dev` uniquement)

| Configuration (`smoothing`) | Accuracy (`dev`) | Macro-F1 (`dev`) | Weighted-F1 (`dev`) |
|---|---:|---:|---:|
| **`0.1`** | **0,7561** | **0,7480** | **0,7521** |
| `0.5` | 0,7480 | 0,7399 | 0,7443 |
| `1.0` | 0,7419 | 0,7325 | 0,7366 |
| `2.0` | 0,7358 | 0,7264 | 0,7297 |
| `5.0` | 0,7134 | 0,7031 | 0,7045 |

Paramètre retenu : `smoothing = 0.1`.

## 5. Évaluation finale sur `test` (2 961 commentaires)

- **Baseline majoritaire (`neutral`) sur `test` :** Accuracy = `0,3266`, Macro-F1 = `0,1641`.
- **Modèle final (`NaiveBayes`, `smoothing=0.1`) sur `test` :**
  - **Accuracy :** `0,5306`
  - **Macro-F1 :** `0,5139`
  - **Weighted-F1 :** `0,5250`
  - **Weighted Precision :** `0,5906` | **Weighted Recall :** `0,5306`

| Classe | Support | Précision | Rappel | F1-score | TP | FP | FN |
|---|---:|---:|---:|---:|---:|---:|---:|
| `negative` | 850 | 0,4143 | 0,3212 | 0,3618 | 273 | 386 | 577 |
| `neutral` | 967 | 0,4599 | 0,7890 | 0,5811 | 763 | 896 | 204 |
| `positive` | 1 144 | 0,8320 | 0,4677 | 0,5988 | 535 | 108 | 609 |

**Matrice de confusion (`lignes = vérité`, `colonnes = prédiction` dans l'ordre `['negative', 'neutral', 'positive']`) :**

```text
[[273, 515,  62],
 [158, 763,  46],
 [228, 381, 535]]
```

### Interprétation des faux positifs / faux négatifs et limites

- **Sur-prédiction de la classe `neutral` sur `test` :** `1 659` commentaires sont prédits `neutral` pour `967` réels (`896` faux positifs `neutral`, dont `515` commentaires `negative` et `381` commentaires `positive`).
- **Impact métier des erreurs :**
  - Les **faux négatifs sur `negative`** (`577 / 850`, soit un rappel de `32,12 %`) signifient que plus de la moitié des commentaires critiques/mécontents passent en `neutral` (ou `positive` dans 62 cas) lorsqu'ils utilisent des tournures peu présentes dans `train` (notamment l'Arabizi / écriture latine).
  - La classe `positive` reste très précise (`83,20 %`, seulement `108` faux positifs), mais rate `609` commentaires positifs classés surtout en `neutral` (`381`) ou `negative` (`228`).
- **Cause connue et documentée :** le split `test` d'AfriSenti contient davantage d'écriture latine/Arabizi et de vocabulaire hors distribution que `train/dev` (voir `docs/datasets/SENTIMENT_DIAGNOSTIC.md`). Une piste d'amélioration consiste à enrichir `train` avec davantage d'exemples Arabizi et à valider sur un échantillon Hespress annoté manuellement.

## 6. Modèle sauvegardé dans HDFS et suivi MLflow

- **Chemin HDFS du `PipelineModel` :** `hdfs://namenode:9000/data/lahjalens/models/sentiment/best_model` (réplication HDFS vérifiée à `2`, rechargement et smoke test validés).
- **Colonnes produites à l'inférence :** `prediction` (`0.0`, `1.0`, `2.0`), `rawPrediction`, `probability` (vecteur `[prob_negative, prob_neutral, prob_positive]`).
- **Suivi MLflow :** expérience `LahjaLens-SparkML-Comparison` sur `http://mlflow:5000` (run final enregistré : `8e82c95f8dc4473d8201a05ebce76ff2`).

## 7. Reproduire l'entraînement sur le cluster Spark

Tests unitaires locaux :

```powershell
.\.venv\Scripts\python.exe -m pytest -p no:cacheprovider -q
```

Exécution sur le cluster Docker (`spark-master` avec `numpy` dans `/tmp/lahjalens-python`) :

```powershell
docker compose exec -T --env PYTHONPATH=/tmp/lahjalens-python spark-master `
  /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 1g --executor-memory 1g `
  --executor-cores 1 --conf spark.cores.max=2 `
  --conf spark.executorEnv.PYTHONPATH=/tmp/lahjalens-python `
  --conf spark.hadoop.dfs.replication=2 `
  /opt/lahjalens/src/ml/train_sentiment_model.py
```

*(Note : si le conteneur `spark-master` n'a pas été recréé après l'ajout du montage `./src` dans `docker-compose.yml`, lancer `docker compose up -d --force-recreate spark-master spark-worker-1 spark-worker-2` ou copier le script dans `/tmp/` avant `spark-submit`.)*
