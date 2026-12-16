"""Tests unitaires du pipeline d'entraînement ML Spark."""

from __future__ import annotations

import unittest

from src.ml.train_sentiment_model import (
    ModelCandidate,
    build_cleaning_sql,
    build_estimator,
    default_comparison_candidates,
    tuning_grid_for_algorithm,
)


class TrainSentimentModelUnitTests(unittest.TestCase):
    def test_three_distinct_ml_techniques_defined(self):
        candidates = default_comparison_candidates()
        self.assertEqual(len(candidates), 3)
        algorithms = {c.algorithm for c in candidates}
        self.assertEqual(
            algorithms,
            {"LogisticRegression", "NaiveBayes", "OneVsRest_LinearSVC"},
        )

    def test_tuning_grid_available_for_each_technique(self):
        for candidate in default_comparison_candidates():
            grid = tuning_grid_for_algorithm(candidate.algorithm)
            self.assertGreaterEqual(len(grid), 4)
            self.assertTrue(all(item.algorithm == candidate.algorithm for item in grid))

    def test_unknown_algorithm_raises_value_error(self):
        with self.assertRaises(ValueError):
            build_estimator(ModelCandidate("bad", "UnknownAlgo", {}))
        with self.assertRaises(ValueError):
            tuning_grid_for_algorithm("UnknownAlgo")

    def test_cleaning_sql_selects_model_text(self):
        sql = build_cleaning_sql()
        self.assertIn("AS model_text FROM __THIS__", sql)
        self.assertIn("lower(comment_text)", sql)


if __name__ == "__main__":
    unittest.main()
