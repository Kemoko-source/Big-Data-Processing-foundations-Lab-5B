"""One SparkSession recipe for every job, so all numbers come from the same settings."""
from pyspark.sql import SparkSession

# The container's CPU quota is 2 (cpu.max=200000 100000), but the JVM sees the VM's 8
# CPUs (nproc=8, evidence/env/images_and_host.txt). local[2] matches the quota, so Spark
# does not schedule 8 tasks onto 2 CPUs. Settings made on the builder take precedence
# over spark-submit defaults (Spark 4.1.3 docs, "Configuration > Dynamically Loading
# Spark Properties"). Driver memory comes from SPARK_DRIVER_MEMORY in the compose file.
MASTER = "local[2]"


def spark_session(app_name: str, shuffle_partitions: int = 4) -> SparkSession:
    """shuffle_partitions: small on purpose. The default 200 is sized for clusters and
    would mean 200 tiny tasks per shuffle on 2 cores; the value is a tuning knob,
    measured in latency_report.md before it is changed."""
    spark = (SparkSession.builder
             .appName(app_name)
             .master(MASTER)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark
