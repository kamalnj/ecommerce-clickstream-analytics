"""Compatibilité des anciens imports et commandes Spark ; voir partie3_spark_mllib/snapshot_analytics.py."""
import sys
from partie3_spark_mllib import snapshot_analytics as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
