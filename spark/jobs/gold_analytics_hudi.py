"""Compatibilité des anciens imports et commandes Spark ; voir partie3_spark_mllib/gold_sessions_cohorts.py."""
import sys
from partie3_spark_mllib import gold_sessions_cohorts as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
