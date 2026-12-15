"""Point d'entrée de test historique ; implementation dans partie3_spark_mllib/tests."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
from partie3_spark_mllib.tests.test_ml_purchase_prediction import TestMLPurchasePrediction

if __name__ == "__main__":
    unittest.main()
