"""Entraînement, comparaison, tuning et évaluation Spark MLlib — LahjaLens.

Ce script implémente les exigences ML du cahier des charges :
1. Chargement des splits officiels AfriSenti (train / dev / test) sans fuite de données.
2. Pipeline de nettoyage script-aware et extraction TF-IDF (mots + n-grammes de caractères)
   embarqués dans le PipelineModel pour garantir une inférence streaming identique.
3. Référence simple (baseline majoritaire).
4. Comparaison de 3 techniques ML distinctes sur dev :
   - LogisticRegression (multinomiale pondérée)
   - NaiveBayes (multinomial)
   - OneVsRest + LinearSVC (SVM linéaire multiclasse)
5. Tuning d'hyperparamètres sur la technique sélectionnée (sur dev uniquement).
6. Évaluation finale sur test (matrice de confusion, précision, rappel, F1 par classe et macro-F1,
   analyse des faux positifs/négatifs), suivi MLflow REST et sauvegarde HDFS.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    LinearSVC,
    LogisticRegression,
    NaiveBayes,
    OneVsRest,
)
from pyspark.ml.feature import (
    CountVectorizer,
    IDF,
    Normalizer,
    RegexTokenizer,
    SQLTransformer,
    VectorAssembler,
)
from pyspark.sql import DataFrame, SparkSession, functions as F


LABEL_NAMES: tuple[str, ...] = ("negative", "neutral", "positive")
DEFAULT_HDFS_MODEL_PATH = "hdfs://namenode:9000/data/lahjalens/models/sentiment/best_model"
DEFAULT_MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
DEFAULT_MLFLOW_EXPERIMENT = "LahjaLens-SparkML-Comparison"


@dataclass(frozen=True)
class ModelCandidate:
    """Configuration d'un candidat ML à entraîner sur les vecteurs TF-IDF."""

    name: str
    algorithm: str
    params: dict[str, Any]


def default_input_dir() -> str:
    """Résout le chemin par défaut d'AfriSenti v1 selon l'environnement."""
    container_dir = Path("/opt/lahjalens/data/processed/afrisenti/v1")
    if container_dir.exists():
        return str(container_dir)
    return str(Path("data/processed/afrisenti/v1"))


def default_report_path() -> str:
    """Résout le chemin par défaut du rapport JSON d'entraînement."""
    container_root = Path("/opt/lahjalens/data/processed")
    if container_root.exists():
        return str(container_root / "ml_training" / "latest_report.json")
    return str(Path("data/processed/ml_training/latest_report.json"))


def build_cleaning_sql(input_col: str = "comment_text", output_col: str = "model_text") -> str:
    """Construit l'expression SQL Spark de nettoyage script-aware (identique au notebook 05)."""
    expr = f"lower({input_col})"
    replacements = (
        (r"https?://\S+|www\.\S+", " "),
        (r"@[\w]+", " "),
        (r"[\u0640\u064b-\u065f\u0670]", ""),
        (r"[\u0622\u0623\u0625\u0671]", "\u0627"),
        (r"([a-z\u0621-\u064a])\1{2,}", "$1$1"),
        (r"\s+", " "),
    )
    for pattern, repl in replacements:
        expr = f"regexp_replace({expr}, r'{pattern}', '{repl}')"
    return f"SELECT *, trim({expr}) AS {output_col} FROM __THIS__"


def build_feature_pipeline(
    char_vocab_size: int = 30_000,
    word_vocab_size: int = 20_000,
    min_df: float = 2.0,
) -> Pipeline:
    """Construit le pipeline Spark MLlib de nettoyage + TF-IDF mots/caractères."""
    cleaner = SQLTransformer(statement=build_cleaning_sql())
    char_ngram_sql = SQLTransformer(
        statement="""
        SELECT *,
               flatten(transform(array(3, 4, 5), n ->
                   CASE WHEN length(model_text) >= n THEN
                       transform(
                           sequence(1, length(model_text) - n + 1),
                           i -> substring(model_text, i, n)
                       )
                   ELSE cast(array() AS array<string>)
                   END
               )) AS char_tokens
        FROM __THIS__
        """
    )
    char_tf = CountVectorizer(
        inputCol="char_tokens",
        outputCol="char_tf",
        vocabSize=char_vocab_size,
        minDF=min_df,
    )
    char_idf = IDF(inputCol="char_tf", outputCol="char_idf", minDocFreq=int(min_df))
    char_norm = Normalizer(inputCol="char_idf", outputCol="char_norm", p=2.0)

    word_tokenizer = RegexTokenizer(
        inputCol="model_text",
        outputCol="word_tokens",
        pattern=r"\s+",
        gaps=True,
        minTokenLength=1,
    )
    word_tf = CountVectorizer(
        inputCol="word_tokens",
        outputCol="word_tf",
        vocabSize=word_vocab_size,
        minDF=min_df,
    )
    word_idf = IDF(inputCol="word_tf", outputCol="word_idf", minDocFreq=int(min_df))
    word_norm = Normalizer(inputCol="word_idf", outputCol="word_norm", p=2.0)

    assembler = VectorAssembler(
        inputCols=["word_norm", "char_norm"],
        outputCol="combined_features",
    )
    final_norm = Normalizer(inputCol="combined_features", outputCol="features", p=2.0)

    return Pipeline(
        stages=[
            cleaner,
            char_ngram_sql,
            char_tf,
            char_idf,
            char_norm,
            word_tokenizer,
            word_tf,
            word_idf,
            word_norm,
            assembler,
            final_norm,
        ]
    )


def load_afrisenti_splits(spark: SparkSession, input_dir: str) -> dict[str, DataFrame]:
    """Charge les splits train/dev/test d'AfriSenti et valide les colonnes attendues."""
    splits: dict[str, DataFrame] = {}
    base = Path(input_dir)
    for split in ("train", "dev", "test"):
        file_path = f"{input_dir.rstrip('/')}/{split}.csv" if input_dir.startswith("hdfs://") else str(base / f"{split}.csv")
        frame = (
            spark.read.options(
                header=True,
                multiLine=True,
                quote='"',
                escape='"',
                mode="FAILFAST",
                encoding="UTF-8",
            )
            .csv(file_path)
            .select(
                F.col("record_id").cast("string").alias("record_id"),
                F.trim(F.col("comment_text")).alias("comment_text"),
                F.col("label").cast("double").alias("label"),
            )
            .filter(
                F.col("comment_text").isNotNull()
                & (F.length(F.col("comment_text")) > 0)
                & F.col("label").isin(0.0, 1.0, 2.0)
            )
        )
        splits[split] = frame
    return splits


def add_balanced_class_weights(train_df: DataFrame) -> tuple[DataFrame, dict[int, float]]:
    """Calcule les poids inverses par classe sur train uniquement (sans fuite)."""
    counts = {
        int(row["label"]): int(row["count"])
        for row in train_df.groupBy("label").count().collect()
    }
    if len(counts) != 3:
        raise ValueError(f"Les 3 classes (0, 1, 2) sont requises sur train, trouvé: {counts}")
    total = sum(counts.values())
    weights = {label: total / (3.0 * count) for label, count in counts.items()}
    mapping = F.create_map(
        *[
            item
            for label, weight in weights.items()
            for item in (F.lit(float(label)), F.lit(float(weight)))
        ]
    )
    return train_df.withColumn("class_weight", mapping[F.col("label")]), weights


def compute_confusion_and_metrics(
    predictions_df: DataFrame,
    label_col: str = "label",
    prediction_col: str = "prediction",
) -> dict[str, Any]:
    """Calcule matrice de confusion 3x3, accuracy, macro-F1, weighted-F1 et métriques par classe."""
    matrix = [[0, 0, 0], [0, 0, 0], [0, 0, 0]]
    rows = (
        predictions_df.groupBy(label_col, prediction_col)
        .count()
        .collect()
    )
    for row in rows:
        true_idx = int(row[label_col])
        pred_idx = int(row[prediction_col])
        if true_idx in (0, 1, 2) and pred_idx in (0, 1, 2):
            matrix[true_idx][pred_idx] += int(row["count"])

    total_rows = sum(sum(r) for r in matrix)
    per_class: dict[str, dict[str, Any]] = {}
    for idx, label_name in enumerate(LABEL_NAMES):
        tp = matrix[idx][idx]
        fn = sum(matrix[idx]) - tp
        fp = sum(matrix[row_i][idx] for row_i in range(3)) - tp
        support = sum(matrix[idx])
        predicted = sum(matrix[row_i][idx] for row_i in range(3))
        precision = tp / predicted if predicted > 0 else 0.0
        recall = tp / support if support > 0 else 0.0
        f1 = (2.0 * tp) / (support + predicted) if (support + predicted) > 0 else 0.0
        per_class[label_name] = {
            "support": support,
            "predicted": predicted,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "precision": round(precision, 6),
            "recall": round(recall, 6),
            "f1": round(f1, 6),
        }

    correct = sum(matrix[i][i] for i in range(3))
    accuracy = correct / total_rows if total_rows > 0 else 0.0
    macro_f1 = sum(item["f1"] for item in per_class.values()) / 3.0
    weighted_f1 = (
        sum(item["f1"] * item["support"] for item in per_class.values()) / total_rows
        if total_rows > 0
        else 0.0
    )
    weighted_precision = (
        sum(item["precision"] * item["support"] for item in per_class.values()) / total_rows
        if total_rows > 0
        else 0.0
    )
    weighted_recall = (
        sum(item["recall"] * item["support"] for item in per_class.values()) / total_rows
        if total_rows > 0
        else 0.0
    )

    return {
        "rows": total_rows,
        "accuracy": round(accuracy, 6),
        "macro_f1": round(macro_f1, 6),
        "weighted_f1": round(weighted_f1, 6),
        "weighted_precision": round(weighted_precision, 6),
        "weighted_recall": round(weighted_recall, 6),
        "per_class": per_class,
        "confusion_matrix": matrix,
        "label_order": list(LABEL_NAMES),
    }


def evaluate_majority_baseline(train_df: DataFrame, eval_df: DataFrame) -> dict[str, Any]:
    """Évalue une référence simple (prédiction constante de la classe majoritaire du train)."""
    majority_row = (
        train_df.groupBy("label")
        .count()
        .orderBy(F.desc("count"), F.asc("label"))
        .first()
    )
    majority_label = float(majority_row["label"])
    baseline_preds = eval_df.withColumn("prediction", F.lit(majority_label))
    metrics = compute_confusion_and_metrics(baseline_preds)
    metrics["majority_class"] = LABEL_NAMES[int(majority_label)]
    return metrics


def build_estimator(candidate: ModelCandidate) -> Any:
    """Instancie l'estimateur Spark MLlib correspondant au candidat."""
    params = candidate.params
    if candidate.algorithm == "LogisticRegression":
        return LogisticRegression(
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            family="multinomial",
            regParam=float(params["regParam"]),
            elasticNetParam=float(params.get("elasticNetParam", 0.0)),
            maxIter=int(params.get("maxIter", 60)),
            tol=float(params.get("tol", 1e-4)),
            standardization=bool(params.get("standardization", True)),
        )
    if candidate.algorithm == "NaiveBayes":
        return NaiveBayes(
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            modelType="multinomial",
            smoothing=float(params["smoothing"]),
        )
    if candidate.algorithm == "OneVsRest_LinearSVC":
        base_svc = LinearSVC(
            featuresCol="features",
            labelCol="label",
            regParam=float(params["regParam"]),
            maxIter=int(params.get("maxIter", 30)),
            tol=float(params.get("tol", 1e-4)),
            standardization=bool(params.get("standardization", True)),
        )
        return OneVsRest(
            classifier=base_svc,
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            parallelism=1,
        )
    raise ValueError(f"Algorithme ML inconnu : {candidate.algorithm}")


def default_comparison_candidates() -> list[ModelCandidate]:
    """Retourne les 3 techniques ML distinctes exigées pour la comparaison."""
    return [
        ModelCandidate(
            name="cmp_logistic_regression",
            algorithm="LogisticRegression",
            params={"regParam": 0.1, "elasticNetParam": 0.0, "maxIter": 60, "standardization": True},
        ),
        ModelCandidate(
            name="cmp_naive_bayes",
            algorithm="NaiveBayes",
            params={"smoothing": 1.0},
        ),
        ModelCandidate(
            name="cmp_ovr_linear_svc",
            algorithm="OneVsRest_LinearSVC",
            params={"regParam": 0.1, "maxIter": 30, "standardization": True},
        ),
    ]


def tuning_grid_for_algorithm(algorithm: str) -> list[ModelCandidate]:
    """Retourne la grille d'hyperparamètres pour le tuning de la technique retenue."""
    if algorithm == "LogisticRegression":
        grid = [
            {"regParam": 0.02, "elasticNetParam": 0.0, "maxIter": 80, "standardization": True},
            {"regParam": 0.05, "elasticNetParam": 0.0, "maxIter": 80, "standardization": True},
            {"regParam": 0.10, "elasticNetParam": 0.0, "maxIter": 80, "standardization": True},
            {"regParam": 0.25, "elasticNetParam": 0.0, "maxIter": 80, "standardization": True},
            {"regParam": 0.05, "elasticNetParam": 0.2, "maxIter": 80, "standardization": True},
        ]
    elif algorithm == "NaiveBayes":
        grid = [
            {"smoothing": 0.1},
            {"smoothing": 0.5},
            {"smoothing": 1.0},
            {"smoothing": 2.0},
            {"smoothing": 5.0},
        ]
    elif algorithm == "OneVsRest_LinearSVC":
        grid = [
            {"regParam": 0.01, "maxIter": 40, "standardization": True},
            {"regParam": 0.05, "maxIter": 40, "standardization": True},
            {"regParam": 0.10, "maxIter": 40, "standardization": True},
            {"regParam": 0.50, "maxIter": 40, "standardization": True},
        ]
    else:
        raise ValueError(f"Grille de tuning non définie pour : {algorithm}")

    return [
        ModelCandidate(
            name=f"tune_{algorithm.lower()}_{idx}",
            algorithm=algorithm,
            params=params,
        )
        for idx, params in enumerate(grid, start=1)
    ]


def _mlflow_request(base_url: str, endpoint: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Appelle l'API REST MLflow (sans dépendre du package Python mlflow dans Spark)."""
    if payload is None:
        with urllib.request.urlopen(f"{base_url.rstrip('/')}{endpoint}", timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}{endpoint}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def log_run_to_mlflow(
    mlflow_url: str,
    experiment_name: str,
    run_name: str,
    params: dict[str, Any],
    metrics: dict[str, float],
    tags: dict[str, str],
) -> str | None:
    """Enregistre un run dans MLflow via HTTP REST, sans interrompre le job si hors ligne."""
    try:
        try:
            query = urllib.parse.urlencode({"experiment_name": experiment_name})
            exp = _mlflow_request(
                mlflow_url, f"/api/2.0/mlflow/experiments/get-by-name?{query}"
            )["experiment"]
            exp_id = exp["experiment_id"]
        except urllib.error.HTTPError as err:
            if err.code != 404:
                raise
            exp_id = _mlflow_request(
                mlflow_url,
                "/api/2.0/mlflow/experiments/create",
                {"name": experiment_name},
            )["experiment_id"]

        now_ms = int(time.time() * 1000)
        run = _mlflow_request(
            mlflow_url,
            "/api/2.0/mlflow/runs/create",
            {
                "experiment_id": exp_id,
                "run_name": run_name,
                "start_time": now_ms,
                "tags": [{"key": k, "value": str(v)} for k, v in tags.items()],
            },
        )["run"]["info"]["run_id"]

        for key, value in params.items():
            _mlflow_request(
                mlflow_url,
                "/api/2.0/mlflow/runs/log-parameter",
                {"run_id": run, "key": str(key), "value": str(value)},
            )
        for key, value in metrics.items():
            _mlflow_request(
                mlflow_url,
                "/api/2.0/mlflow/runs/log-metric",
                {
                    "run_id": run,
                    "key": str(key),
                    "value": float(value),
                    "timestamp": now_ms,
                    "step": 0,
                },
            )
        _mlflow_request(
            mlflow_url,
            "/api/2.0/mlflow/runs/update",
            {"run_id": run, "status": "FINISHED", "end_time": int(time.time() * 1000)},
        )
        return str(run)
    except Exception as exc:
        print(f"[MLflow] Suivi ignoré pour '{run_name}' ({exc})", flush=True)
        return None


def fit_and_score_candidate(
    candidate: ModelCandidate,
    train_vectors: DataFrame,
    dev_vectors: DataFrame,
    mlflow_url: str | None,
    experiment_name: str,
    stage: str,
    run_tag: str,
) -> tuple[Any, dict[str, Any]]:
    """Entraîne un candidat sur train_vectors et l'évalue sur dev_vectors."""
    started = time.monotonic()
    estimator = build_estimator(candidate)
    fitted_classifier = estimator.fit(train_vectors)
    dev_preds = fitted_classifier.transform(dev_vectors)
    metrics = compute_confusion_and_metrics(dev_preds)
    elapsed = round(time.monotonic() - started, 2)

    mlflow_run_id = None
    if mlflow_url:
        mlflow_run_id = log_run_to_mlflow(
            mlflow_url=mlflow_url,
            experiment_name=experiment_name,
            run_name=candidate.name,
            params={"algorithm": candidate.algorithm, "stage": stage, **candidate.params},
            metrics={
                "dev_accuracy": metrics["accuracy"],
                "dev_macro_f1": metrics["macro_f1"],
                "dev_weighted_f1": metrics["weighted_f1"],
                "dev_neg_recall": metrics["per_class"]["negative"]["recall"],
                "dev_pos_recall": metrics["per_class"]["positive"]["recall"],
                "train_seconds": elapsed,
            },
            tags={"pipeline_run_id": run_tag, "stage": stage, "algorithm": candidate.algorithm},
        )

    summary = {
        "name": candidate.name,
        "algorithm": candidate.algorithm,
        "stage": stage,
        "params": candidate.params,
        "train_seconds": elapsed,
        "dev_metrics": metrics,
        "mlflow_run_id": mlflow_run_id,
    }
    return fitted_classifier, summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Analyse les arguments CLI du job Spark ML."""
    parser = argparse.ArgumentParser(description="Entraînement Spark MLlib LahjaLens")
    parser.add_argument("--input-dir", default=default_input_dir(), help="Dossier AfriSenti v1 (train/dev/test.csv)")
    parser.add_argument("--output-model", default=DEFAULT_HDFS_MODEL_PATH, help="Chemin HDFS/local du PipelineModel")
    parser.add_argument("--output-report", default=default_report_path(), help="Fichier JSON de rapport complet")
    parser.add_argument("--mlflow-url", default=DEFAULT_MLFLOW_URI, help="URL du serveur MLflow")
    parser.add_argument("--skip-mlflow", action="store_true", help="Désactive l'envoi vers MLflow")
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER_URL"), help="URL Spark master optionnelle")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Point d'entrée principal : comparaison, tuning, évaluation test et sauvegarde."""
    args = parse_args(argv)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    builder = (
        SparkSession.builder.appName(f"LahjaLens-ML-Train-{run_id}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.dfs.replication", "2")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
    )
    if args.master:
        builder = builder.master(args.master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext._jsc.hadoopConfiguration().set("dfs.replication", "2")

    try:
        print(f"=== [1/6] Chargement AfriSenti depuis : {args.input_dir} ===", flush=True)
        splits = load_afrisenti_splits(spark, args.input_dir)
        train_raw = splits["train"].repartition(4).cache()
        dev_raw = splits["dev"].repartition(4).cache()
        test_raw = splits["test"].repartition(4).cache()
        split_counts = {k: v.count() for k, v in (("train", train_raw), ("dev", dev_raw), ("test", test_raw))}
        print(f"Volumes chargés : {split_counts}", flush=True)

        train_weighted, class_weights = add_balanced_class_weights(train_raw)
        print(f"Poids des classes (train) : {class_weights}", flush=True)

        print("=== [2/6] Construction et fit des features TF-IDF sur train uniquement ===", flush=True)
        feature_pipeline = build_feature_pipeline()
        feature_model = feature_pipeline.fit(train_weighted)

        train_vectors = (
            feature_model.transform(train_weighted)
            .select("record_id", "label", "class_weight", "features")
            .repartition(4)
            .cache()
        )
        dev_vectors = (
            feature_model.transform(dev_raw)
            .select("record_id", "label", "features")
            .repartition(4)
            .cache()
        )
        test_vectors = (
            feature_model.transform(test_raw)
            .select("record_id", "label", "features")
            .repartition(4)
            .cache()
        )
        train_vectors.count()
        dev_vectors.count()

        print("=== [3/6] Évaluation de la référence simple (baseline majoritaire) ===", flush=True)
        baseline_dev = evaluate_majority_baseline(train_raw, dev_raw)
        baseline_test = evaluate_majority_baseline(train_raw, test_raw)
        print(
            f"Baseline majoritaire ({baseline_dev['majority_class']}) -> "
            f"dev accuracy={baseline_dev['accuracy']:.4f}, macro_f1={baseline_dev['macro_f1']:.4f}",
            flush=True,
        )

        mlflow_url = None if args.skip_mlflow else args.mlflow_url

        print("=== [4/6] Comparaison de 3 techniques ML sur dev ===", flush=True)
        comparison_results: list[dict[str, Any]] = []
        for candidate in default_comparison_candidates():
            _, summary = fit_and_score_candidate(
                candidate=candidate,
                train_vectors=train_vectors,
                dev_vectors=dev_vectors,
                mlflow_url=mlflow_url,
                experiment_name=DEFAULT_MLFLOW_EXPERIMENT,
                stage="comparison",
                run_tag=run_id,
            )
            comparison_results.append(summary)
            m = summary["dev_metrics"]
            print(
                f"  - {candidate.algorithm}: dev macro_f1={m['macro_f1']:.4f}, "
                f"accuracy={m['accuracy']:.4f} ({summary['train_seconds']}s)",
                flush=True,
            )

        selected_algo = max(
            comparison_results,
            key=lambda item: item["dev_metrics"]["macro_f1"],
        )["algorithm"]
        print(f"Technique retenue pour tuning : {selected_algo}", flush=True)

        print(f"=== [5/6] Model tuning sur {selected_algo} (dev uniquement) ===", flush=True)
        tuning_results: list[dict[str, Any]] = []
        best_classifier = None
        best_tuning_summary: dict[str, Any] | None = None

        for candidate in tuning_grid_for_algorithm(selected_algo):
            fitted_clf, summary = fit_and_score_candidate(
                candidate=candidate,
                train_vectors=train_vectors,
                dev_vectors=dev_vectors,
                mlflow_url=mlflow_url,
                experiment_name=DEFAULT_MLFLOW_EXPERIMENT,
                stage="tuning",
                run_tag=run_id,
            )
            tuning_results.append(summary)
            m = summary["dev_metrics"]
            print(
                f"  - {candidate.name} {candidate.params}: dev macro_f1={m['macro_f1']:.4f}, "
                f"accuracy={m['accuracy']:.4f}",
                flush=True,
            )
            if best_tuning_summary is None or (
                m["macro_f1"] > best_tuning_summary["dev_metrics"]["macro_f1"]
            ):
                best_tuning_summary = summary
                best_classifier = fitted_clf

        assert best_classifier is not None and best_tuning_summary is not None

        print("=== [6/6] Évaluation finale sur test et sauvegarde du PipelineModel ===", flush=True)
        full_pipeline_model = PipelineModel(stages=[*feature_model.stages, best_classifier])
        test_preds = full_pipeline_model.transform(test_raw).cache()
        test_metrics = compute_confusion_and_metrics(test_preds)
        print(
            f"TEST FINAL ({best_tuning_summary['algorithm']} {best_tuning_summary['params']}) -> "
            f"accuracy={test_metrics['accuracy']:.4f}, macro_f1={test_metrics['macro_f1']:.4f}, "
            f"weighted_f1={test_metrics['weighted_f1']:.4f}",
            flush=True,
        )
        print(f"Matrice de confusion test {LABEL_NAMES} : {test_metrics['confusion_matrix']}", flush=True)

        if mlflow_url:
            log_run_to_mlflow(
                mlflow_url=mlflow_url,
                experiment_name=DEFAULT_MLFLOW_EXPERIMENT,
                run_name=f"final_{best_tuning_summary['algorithm']}",
                params={"algorithm": best_tuning_summary["algorithm"], **best_tuning_summary["params"]},
                metrics={
                    "test_accuracy": test_metrics["accuracy"],
                    "test_macro_f1": test_metrics["macro_f1"],
                    "test_weighted_f1": test_metrics["weighted_f1"],
                    "test_neg_precision": test_metrics["per_class"]["negative"]["precision"],
                    "test_neg_recall": test_metrics["per_class"]["negative"]["recall"],
                    "test_neg_f1": test_metrics["per_class"]["negative"]["f1"],
                    "test_pos_precision": test_metrics["per_class"]["positive"]["precision"],
                    "test_pos_recall": test_metrics["per_class"]["positive"]["recall"],
                    "test_pos_f1": test_metrics["per_class"]["positive"]["f1"],
                },
                tags={"pipeline_run_id": run_id, "stage": "final_test", "model_path": args.output_model},
            )

        full_pipeline_model.write().overwrite().save(args.output_model)
        reloaded_model = PipelineModel.load(args.output_model)
        smoke_df = spark.createDataFrame(
            [
                ("هاد الخدمة زوينة بزاف شكرا",),
                ("خدمة خايبة بزاف والو",),
                ("مقال عادي على الاقتصاد",),
            ],
            ["comment_text"],
        )
        smoke_rows = [
            {"comment_text": r["comment_text"], "prediction": int(r["prediction"])}
            for r in reloaded_model.transform(smoke_df).select("comment_text", "prediction").collect()
        ]
        print(f"Modèle sauvegardé et rechargé : {args.output_model}", flush=True)
        print(f"Smoke test inférence : {smoke_rows}", flush=True)

        report = {
            "run_id": run_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "spark_master": spark.sparkContext.master,
            "spark_version": spark.version,
            "input_dir": args.input_dir,
            "split_counts": split_counts,
            "class_weights": class_weights,
            "baseline_majority": {"dev": baseline_dev, "test": baseline_test},
            "model_comparison_dev": comparison_results,
            "selected_algorithm": selected_algo,
            "tuning_dev": tuning_results,
            "best_model": {
                "name": best_tuning_summary["name"],
                "algorithm": best_tuning_summary["algorithm"],
                "params": best_tuning_summary["params"],
                "dev_metrics": best_tuning_summary["dev_metrics"],
                "test_metrics": test_metrics,
                "output_model_path": args.output_model,
                "pipeline_stages": [type(s).__name__ for s in reloaded_model.stages],
                "smoke_test": smoke_rows,
            },
        }
        report_file = Path(args.output_report)
        report_file.parent.mkdir(parents=True, exist_ok=True)
        report_file.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        print(f"Rapport écrit : {report_file}", flush=True)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
