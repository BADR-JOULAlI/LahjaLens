# Récupérer les datasets LahjaLens

## Hespress

Le corpus complet de la version utilisée par le projet est suivi directement par Git dans `data/raw/hespress/v1/` : 139 166 commentaires, 5 000 articles, manifestes, métadonnées et empreintes SHA-256. Le déposant Kaggle déclare CC0. L'échantillon de 1 000 commentaires est disponible dans `data/processed/hespress/comments_sample.csv`.

## AfriSenti — Maroc (`ary`)

Les splits officiels bruts `train.tsv`, `dev.tsv` et `test.tsv`, leur manifeste, ainsi que les fichiers nettoyés et `audit.json` sont suivis dans le dépôt. Le manifeste indique la licence CC BY 4.0 et contient les URLs, tailles et empreintes des sources. Conserver cette attribution et citer les publications AfriSenti lors de la réutilisation. Le notebook `preparer_le_corpus_afrisenti.ipynb` permet de régénérer les fichiers nettoyés depuis les TSV.

## MAC

La source MAC est déclarée comme sous-module Git pointant vers le dépôt officiel `https://github.com/LeMGarouani/MAC`, au commit `9fa9d89dcb0d485f12c81cd09a6681b8dae2b828`. LahjaLens ne copie pas ses fichiers dans son propre historique : la page officielle décrit le corpus comme libre et ouvert mais ne présente pas de fichier de licence explicite. Respecter les conditions indiquées par les auteurs et citer leurs travaux; vérifier la licence auprès des auteurs avant de redistribuer les fichiers ailleurs.

Après avoir cloné LahjaLens, initialiser MAC :

```powershell
git submodule update --init --recursive
```

Les fichiers apparaissent ensuite sous `data/raw/mac/source/`, chemin attendu par `07_mac_multidataset_experiment.ipynb`.

## Reproduire les données d'entraînement

1. Exécuter `notebooks/Data Preparation/preparer_le_corpus_afrisenti.ipynb` pour vérifier ou reconstruire les splits nettoyés AfriSenti.
2. Initialiser le sous-module MAC avec la commande ci-dessus.
3. Exécuter `notebooks/Machine Learning/07_mac_multidataset_experiment.ipynb` pour reconstruire les jeux combinés utilisés dans l'expérience E2.

Les Parquet Spark, CRC, prédictions et résultats temporaires par run ne sont pas commités : les notebooks les régénèrent. Cela évite d'ajouter plusieurs copies du même dataset transformé au dépôt.
