from pyspark.sql import SparkSession


def create_spark(app_name: str = "Bank Delta Lake Pipeline") -> SparkSession:
    """Create a SparkSession with Delta Lake support for local development."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
    )

    try:
        from delta import configure_spark_with_delta_pip
        return configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception:
        # Databricks already provides Delta. This fallback keeps the code usable in notebooks.
        return builder.getOrCreate()
