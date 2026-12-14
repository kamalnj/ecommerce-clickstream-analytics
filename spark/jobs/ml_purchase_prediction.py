"""Compatibilité des anciens imports et commandes Spark ; voir partie3_spark_mllib/ml_purchase_prediction.py."""
import sys
from partie3_spark_mllib import ml_purchase_prediction as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
