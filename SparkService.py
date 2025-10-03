from pyspark.sql import SparkSession
from typing import Optional

# Spark service file to be used by entire project for common operations.
class SparkService:

    def __init__(
        self,
        app_name: str = "PullFilesFromS3",
        packages: Optional[str] = "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-avro_2.12:3.2.1",
    ) -> None:
        self.app_name = app_name
        self.packages = packages
        self.spark: Optional[SparkSession] = None

    def create(self) -> SparkSession:
        builder = (SparkSession.builder
         .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-avro_2.12:3.2.1,com.amazonaws:aws-java-sdk-bundle:1.12.262")
         .appName(self.app_name)
         )
        self.spark = builder.getOrCreate()
        return self.spark

    def stop(self) -> None:
        if self.spark is not None:
            try:
                self.spark.stop()
            except Exception:
                raise
            finally:
                self.spark = None


# s3a is more helpful for spark 
def ensureS3a(uri: str) -> str:
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri

def createSpark(
    app_name: str = "ReadTwoS3Files",
    packages: Optional[str] = None,
) -> SparkSession:

    svc = SparkService(app_name=app_name,packages=packages,)
    return svc.create()