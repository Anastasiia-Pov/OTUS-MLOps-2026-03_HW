"""A single local Spark JVM per API process; models are bundled at build time."""

import math
import os
import sys
from threading import Lock

from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, LongType, StructField, StructType

from serving.model_bundle import resolve_model


class SparkPredictor:
    def __init__(self, model_dir):
        artifact, model_format, metadata = resolve_model(model_dir)
        self.model_name = str(metadata["model_name"])
        self.model_version = str(metadata["model_version"])
        self.lock = Lock()
        os.environ["PYSPARK_PYTHON"] = sys.executable
        self.spark = (
            SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[2]"))
            .appName("fraud-rest-api")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
            .config("spark.driver.memory", "1g")
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("WARN")
        try:
            if model_format == "spark":
                self.model = PipelineModel.load(str(artifact))
            else:
                import mlflow.spark

                self.model = mlflow.spark.load_model(str(artifact))
            assemblers = [s for s in self.model.stages if isinstance(s, VectorAssembler)]
            if len(assemblers) != 1:
                raise ValueError("Expected one VectorAssembler in the saved Spark pipeline")
            self.features = list(assemblers[0].getInputCols())
            if not self.features or "_request_row_id" in self.features:
                raise ValueError("Invalid model input feature names")
            self.schema = StructType([
                StructField("_request_row_id", LongType(), nullable=False),
                *(StructField(name, DoubleType(), nullable=False) for name in self.features),
            ])
            # Warm the JVM and verify probability output before reporting readiness.
            self.predict([{name: 0.0 for name in self.features}])
        except Exception:
            self.spark.stop()
            raise

    def healthy(self):
        try:
            return not self.spark.sparkContext._jsc.sc().isStopped()
        except Exception:
            return False

    def predict(self, instances):
        rows = [
            (index, *(float(row[name]) for name in self.features))
            for index, row in enumerate(instances)
        ]
        with self.lock:
            dataframe = self.spark.createDataFrame(rows, self.schema)
            scored = (
                self.model.transform(dataframe)
                .select("_request_row_id", "prediction", "probability")
                .orderBy("_request_row_id")
                .collect()
            )
        if len(scored) != len(rows):
            raise RuntimeError("The pipeline dropped input rows")
        result = []
        for row in scored:
            probability = float(row.probability[1])
            if row.prediction not in (0.0, 1.0) or not math.isfinite(probability) or not 0 <= probability <= 1:
                raise RuntimeError("The model returned invalid binary predictions")
            result.append({"prediction": int(row.prediction), "fraud_probability": probability})
        return result

    def close(self):
        self.spark.stop()
