import os
import sys

# Keep Spark's subprocess workers on the same interpreter as the test runner.
os.environ["PYSPARK_PYTHON"] = sys.executable
