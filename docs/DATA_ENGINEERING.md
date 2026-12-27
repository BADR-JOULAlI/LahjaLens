# Data Engineering dans LahjaLens

## Objectif

La partie Data Engineering transporte les commentaires depuis leurs fichiers ou
leur flux d’événements jusqu’à des données structurées, prédictibles et
consultables. Elle s’occupe de l’ingestion, du stockage, des transformations,
de la traçabilité et de la restitution. L’entraînement du modèle de sentiment
est une étape Machine Learning distincte.

Les principaux composants présents dans le dépôt sont Docker Compose, Kafka,
Spark 3.5.7, HDFS, PostgreSQL et Streamlit. Le cluster Compose prévoit un Spark
Master et deux Workers, un NameNode et deux DataNodes, Kafka, PostgreSQL,
MLflow pour le suivi des expériences, un chargeur PostgreSQL exécutant Spark
et le dashboard.

## Architecture en un regard

```mermaid
flowchart LR
    subgraph Formation[Modèle entraîné séparément]
        A[AfriSenti annoté] --> E[Spark MLlib]
        M[MAC annoté] --> E
        E -->|PipelineModel E2| HDFSModel[(HDFS modèles)]
    end

    subgraph Batch[Inférence batch Hespress]
        CSV[CSV Hespress locaux<br/>139 166 commentaires<br/>5 000 articles] --> N11[Notebook 11<br/>Spark sur le cluster]
        N11 --> S[(HDFS Silver versionné)]
        S --> E2[Chargement E2<br/>sans entraînement]
        HDFSModel --> E2
        E2 --> G[(HDFS Gold versionné<br/>prédictions + provenance)]
        G --> L[Chargeur Spark par lots]
        L --> PG[(PostgreSQL)]
        PG --> D[Streamlit + Plotly]
    end

    subgraph Flux[Parcours de démonstration Kafka]
        R[Producteur / replay] --> K[Kafka<br/>comments.raw ou topic de TP]
        K --> SS[Spark Structured Streaming]
        SS --> B[(HDFS Bronze<br/>événements archivés)]
        B --> T[Nettoyage et déduplication<br/>vers Silver]
    end

    CSV -. copie brute importée séparément .-> BH[(HDFS Bronze Hespress v1)]
```

**Attention à la flèche en pointillés :** elle représente une copie brute
distincte. Le notebook 11 n’a pas relu cette copie HDFS Bronze pour produire le
Silver et le Gold complets.

## Les couches du Data Lake

Le data lake HDFS sépare les données selon leur niveau de préparation.

| Couche | Contenu | Exemple dans LahjaLens |
|---|---|---|
| **Bronze** | Données proches de leur source, avec leur provenance. Les événements Kafka peuvent conserver leur JSON et leurs métadonnées Kafka. | Copie Hespress v1 et archive du flux Kafka. |
| **Silver** | Données validées et harmonisées selon un schéma commun. Les textes originaux et les métadonnées utiles sont conservés. | Commentaires Hespress préparés pour l’inférence E2. |
| **Gold** | Résultats prêts pour l’analyse ou la restitution : prédictions, indicateurs et traçabilité. | Sentiment prédit, scores et version du modèle. |

HDFS répartit les blocs entre ses DataNodes. Dans Compose, deux DataNodes sont
prévus et la réplication est configurée à **2**. Les volumes des DataNodes sont
distincts et persistants. Le NameNode conserve les métadonnées qui indiquent où
se trouvent les blocs.

## Deux parcours à ne pas confondre

### 1. Traitement batch Hespress avec E2

Le batch traite un ensemble de fichiers en une exécution Spark. Le notebook 11
lit les CSV Hespress depuis `data/raw/hespress/v1/`, contrôle et assemble les
commentaires avec leur contexte d’article, puis écrit des sorties Silver et
Gold versionnées dans HDFS. Il charge le `PipelineModel` E2 existant depuis
HDFS et transmet au modèle le texte original. Le preprocessing sauvegardé dans
E2 est réutilisé; aucun nouvel entraînement n’est nécessaire.

Le notebook 08 applique le même principe à un échantillon technique de 1 000
commentaires. Le notebook 11 est la variante prévue pour le corpus complet.
Chaque run utilise un identifiant unique et le mode `errorifexists` : une
exécution s’arrête si son chemin de sortie existe déjà.

### 2. Replay Kafka et streaming

Un producteur publie des événements JSON dans Kafka. Le topic par défaut du
contrat est `comments.raw`. Spark Structured Streaming lit le topic, analyse
les événements et les archive en Parquet dans HDFS Bronze. Un checkpoint HDFS
permet à Spark de suivre sa progression entre les micro-batches.

Kafka ne rend pas à lui seul les commentaires instantanément visibles dans le
dashboard. Il faut qu’un producteur envoie les événements, que le consommateur
Spark soit actif, puis que les étapes de préparation et de restitution les
traitent. La configuration du consommateur simple utilise un déclenchement
périodique; le TP 09 emploie des topics, chemins et checkpoints isolés pour sa
démonstration.

Le notebook 09 illustre Kafka → Bronze → Silver avec un petit jeu de messages,
dont un doublon d’identifiant. Il montre l’archivage des messages, la validation
et la déduplication. Le notebook 10 illustre le replay d’un échantillon
Hespress sur un topic dédié au run. Ce sont des supports de démonstration, pas un
collecteur permanent.

## Étapes détaillées

### Étape 1 — Sources et contrat d’événement

Les corpus annotés AfriSenti et MAC fournissent les labels de sentiment à
l’entraînement. Hespress fournit des commentaires réels et leur contexte
d’article; ses commentaires ne sont pas des labels humains de sentiment.

Le contrat défini dans [`src/schemas/events.py`](../src/schemas/events.py)
décrit un commentaire par événement :

| Champ | Rôle |
|---|---|
| `event_id` | Identifiant stable utilisé pour la traçabilité et la déduplication. |
| `comment_text` | Texte original du commentaire. |
| `source`, `language` | Provenance et langue déclarée ou détectée. |
| `event_time` | Date de publication du commentaire si elle est réellement connue; sinon `null`. |
| `ingestion_time` | Date à laquelle LahjaLens reçoit l’événement. |
| `article_id`, `article_title`, `article_topic` | Contexte de l’article associé. `article_topic` est une rubrique éditoriale, pas un thème NLP extrait du commentaire. |
| `article_date_raw`, `article_published_at` | Date de l’article, conservée séparément de celle du commentaire. |
| `replay_time` | Heure du rejeu d’un événement historique, si applicable. |

Ces dates ont des sens différents. La date d’un article, `ingestion_time` ou
`replay_time` ne doit pas remplacer une date de commentaire inconnue. En
particulier, on ne déduit pas une tendance d’opinion à partir de l’heure
artificielle d’un replay.

### Étape 2 — Ingestion et Kafka

[`src/streaming/producer.py`](../src/streaming/producer.py) lit les commentaires
préparés, construit des événements qui respectent le contrat et les envoie au
broker Kafka. Le mode `--dry-run` valide et affiche un exemple sans publier de
message.

Dans le réseau Docker, les conteneurs se connectent au broker via
`kafka:29092`. Depuis Windows, le port publié est `localhost:9092`. Cette
différence est nécessaire parce que le nom `kafka` n’est résolu que dans le
réseau Docker.

Le consommateur
[`src/streaming/kafka_to_hdfs.py`](../src/streaming/kafka_to_hdfs.py) utilise
Spark Structured Streaming et écrit des fichiers Parquet dans HDFS. Ses chemins
par défaut sont :

```text
Bronze :      /data/lahjalens/bronze/comments/kafka_stream
Checkpoint :  /data/lahjalens/bronze/checkpoints/kafka_to_hdfs
```

Le consommateur simple filtre les événements dont les champs obligatoires sont
absents. Le TP 09 présente une autre approche pédagogique où les messages
restent archivés en Bronze avec des indicateurs de validité et des erreurs de
validation.

### Étape 3 — Bronze vers Silver

Silver impose une forme commune aux sources : identifiant, texte original,
source, langue, dates disponibles, contexte d’article, version de source et
statut de labels. Cette harmonisation rend la lecture et les analyses Spark
plus simples.

La déduplication du TP utilise `event_id` comme clé. Elle conserve une seule
version du commentaire lorsqu’un même événement a été rejoué plusieurs fois.
Le texte original reste disponible; si une colonne de texte nettoyé est
produite, elle ne remplace pas la source originale.

Le job générique
[`src/processing/bronze_to_silver.py`](../src/processing/bronze_to_silver.py)
et le notebook 09 n’ont pas le même contrat opérationnel : le premier écrit
dans un chemin fixe avec `overwrite`, tandis que le notebook de TP crée des
chemins versionnés. Le job générique ne doit donc pas être lancé sur un chemin
historique sans avoir d’abord choisi une destination isolée.

### Étape 4 — Inférence et Gold

Le notebook 11 charge E2 avec `PipelineModel.load()` et effectue
`model.transform(silver)`. La chaîne E2 contient déjà ses transformations de
texte et son classifieur. Les commentaires Hespress n’ayant pas de sentiment
humain de référence, cette étape produit des **prédictions descriptives**, pas
des métriques d’Accuracy ou de Macro-F1.

Gold conserve les champs utiles pour relier chaque résultat à son origine :
identifiant, texte, source, informations d’article, sentiment prédit, indice de
classe, scores par classe, version du modèle et du preprocessing, date de
prédiction, identifiant du run et chemins Silver/Gold. Les scores ne sont pas
présentés comme calibrés sans validation spécifique.

### Étape 5 — Gold vers PostgreSQL et dashboard

Le chargeur [`src/warehouse/load_gold.py`](../src/warehouse/load_gold.py) lit
le Parquet Gold avec Spark, vérifie le schéma et les doublons, puis charge les
lignes dans PostgreSQL par lots. Les tables principales sont :

- `lahjalens.inference_runs` : exécution, modèle, provenance et nombre de lignes;
- `lahjalens.articles` : contexte des articles;
- `lahjalens.comments` : texte original et métadonnées;
- `lahjalens.sentiment_predictions` : prédictions, scores et versions.

La clé des prédictions inclut l’événement, le run d’inférence et le modèle. Le
chargeur utilise des écritures idempotentes afin qu’une relance du même Gold ne
crée pas une deuxième prédiction identique. PostgreSQL est ensuite lu par
[`apps/streamlit_app.py`](../apps/streamlit_app.py), qui fournit les pages
Vue d’ensemble, Sentiments, Explorer, Suivi du modèle et Qualité des données.

Le dashboard présente le nombre et la répartition des **sentiments prédits**.
Comme les commentaires Hespress affichés ne possèdent pas de labels humains, il
ne mesure pas la performance réelle du classifieur sur Hespress. Les rubriques
des articles restent des catégories éditoriales, et non des topics détectés
automatiquement.

Compose déclare le port hôte `8501` pour le dashboard. Si ce port est déjà
occupé, l’exécution locale peut publier Streamlit sur un autre port, par exemple
`8502`.

## Chemins HDFS importants

Les chemins de run sont versionnés. Les identifiants ci-dessous sont ceux
consignés dans les rapports d’exécution du dépôt; de nouveaux runs ont leurs
propres identifiants.

| Artefact | Chemin |
|---|---|
| Modèle E2 | `/data/lahjalens/models/sentiment/experiments/mac_multidataset/20261115T190123Z_9cb0026f/e2` |
| Import brut Hespress dans Bronze | `/data/lahjalens/bronze/hespress/v1/20261129T134927Z_df2f9a90` |
| Silver de l’inférence complète | `/data/lahjalens/silver/hespress/full_e2/20261129T123750Z_e4e7e846` |
| Gold de l’inférence complète | `/data/lahjalens/gold/hespress/full_e2/20261129T123750Z_e4e7e846` |
| Bronze du flux Kafka générique | `/data/lahjalens/bronze/comments/kafka_stream` |
| Silver de déduplication générique | `/data/lahjalens/silver/comments/deduplicated` |

Le rapport d’exécution du 29 novembre consigne 139 166 lignes dans le Gold
complet et 139 166 prédictions chargées dans PostgreSQL. Le chargement a été
relancé avec le même Gold sans augmenter le nombre de lignes. La copie Bronze
Hespress de ce tableau est un import brut réalisé séparément, comme précisé
ci-dessous.

### Provenance du run Hespress complet

L’import Bronze versionné conserve les CSV bruts et les fichiers de provenance
du corpus. Toutefois, les sorties Silver et Gold du run complet ci-dessus ont
été calculées par le notebook 11 à partir des CSV locaux montés dans le
conteneur Spark. L’import de la copie HDFS Bronze a été réalisé ensuite. Les
fichiers Bronze et les CSV locaux ont des empreintes correspondantes, mais
cette correspondance ne change pas la filiation réelle du run. Le notebook 13
illustre séparément une lecture d’un échantillon depuis le Bronze HDFS.

Le rapport détaillé se trouve dans
[`docs/HDFS_BRONZE_IMPORT_POSTGRES_PLAN.md`](HDFS_BRONZE_IMPORT_POSTGRES_PLAN.md)
et le rapport de l’inférence d’échantillon dans
[`docs/datasets/STEP08_E2_INFERENCE.md`](datasets/STEP08_E2_INFERENCE.md).

## Commandes de prise en main

Depuis la racine du dépôt, dans PowerShell :

```powershell
# Voir les services configurés et leur état
docker compose config --services
docker compose ps

# Démarrer l’infrastructure existante
docker compose up -d

# Valider des événements sans rien envoyer à Kafka
python -m src.streaming.producer --dry-run --limit 5
```

Pour étudier les parcours des notebooks, sans démarrer automatiquement un
replay Kafka ou un nouveau run d’inférence :

1. [`notebooks/Data Engineering/09_streaming_bronze_silver_tp.ipynb`](../notebooks/Data%20Engineering/09_streaming_bronze_silver_tp.ipynb) — Kafka, Bronze et Silver sur un jeu isolé;
2. [`notebooks/Data Engineering/10_hespress_kafka_replay_tp.ipynb`](../notebooks/Data%20Engineering/10_hespress_kafka_replay_tp.ipynb) — publication d’un échantillon Hespress dans un topic de démonstration;
3. [`notebooks/Data Engineering/08_silver_e2_gold_inference.ipynb`](../notebooks/Data%20Engineering/08_silver_e2_gold_inference.ipynb) — inférence sur 1 000 commentaires;
4. [`notebooks/Data Engineering/11_hespress_full_e2_inference.ipynb`](../notebooks/Data%20Engineering/11_hespress_full_e2_inference.ipynb) — inférence batch du corpus complet;
5. [`notebooks/Data Engineering/13_bronze_to_silver_sample.ipynb`](../notebooks/Data%20Engineering/13_bronze_to_silver_sample.ipynb) — lecture d’un échantillon depuis le Bronze HDFS.

Les notebooks 08 et 11 écrivent des sorties HDFS. Avant de les exécuter, lire
leur configuration de run et vérifier que les chemins cibles sont nouveaux.
Le notebook 10 publie des messages Kafka; le notebook 09 crée des ressources
de démonstration. Le notebook 12 nécessite une clé YouTube et n’est pas un
collecteur permanent.

## Points de vigilance

1. **Préserver la provenance.** Garder les fichiers bruts et noter source,
   version, run et chemin d’origine.
2. **Ne pas confondre les horodatages.** Une date d’article ou de replay n’est
   pas la date de publication du commentaire.
3. **Éviter les écrasements.** Les notebooks versionnés refusent une sortie déjà
   existante. Certains jobs génériques écrivent toutefois avec `overwrite`; ne
   pas les diriger vers des données historiques. Le job générique Silver→Gold
   peut aussi remplacer ses tables PostgreSQL si son export optionnel est activé.
4. **Ne pas confondre catégorie et thème.** `article_topic` est la rubrique de
   l’article Hespress, pas une extraction automatique de topic depuis le texte.
5. **Ne pas appeler une prédiction une vérité terrain.** Les sentiments
   Hespress ne permettent pas de mesurer une performance supervisée sans
   annotations humaines indépendantes.
6. **Kafka et batch ont des rôles différents.** Le replay/streaming démontre
   l’ingestion d’événements; le batch Hespress est le chemin validé pour
   l’inférence complète décrite ici.
7. **Choisir la bonne date pour une analyse temporelle.** Le script générique
   `src/processing/silver_to_gold.py` regroupe par date en prenant
   successivement `event_time`, `replay_time` puis `ingestion_time`. Pour
   étudier l’évolution réelle des opinions, il faut filtrer sur `event_time`
   connu; un replay et une ingestion ne donnent pas la date de publication du
   commentaire.

## Code et documents de référence

- [Contrat des événements](../src/schemas/events.py)
- [Producteur Kafka](../src/streaming/producer.py)
- [Kafka vers HDFS](../src/streaming/kafka_to_hdfs.py)
- [Bronze vers Silver](../src/processing/bronze_to_silver.py)
- [Silver vers indicateurs Gold](../src/processing/silver_to_gold.py)
- [Chargeur Gold vers PostgreSQL](../src/warehouse/load_gold.py)
- [Schéma PostgreSQL et vues](../src/warehouse/schema.sql)
- [Rapport Bronze Hespress et chargement PostgreSQL](HDFS_BRONZE_IMPORT_POSTGRES_PLAN.md)
- [Rapport d’inférence E2](datasets/STEP08_E2_INFERENCE.md)
- [Rapport du dashboard](WAREHOUSE_DASHBOARD.md)
