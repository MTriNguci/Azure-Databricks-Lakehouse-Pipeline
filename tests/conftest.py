import pytest


@pytest.fixture(scope="session")
def spark():
    """Delta-enabled local session, or a skip when Spark/Delta is unavailable.

    On Windows without JDK 17 the Spark tests skip; the Docker image is the
    reference runner and runs the whole suite.
    """
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    try:
        builder = (
            SparkSession.builder.master("local[2]")
            .appName("ecommerce-tests")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
        )
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception as exc:  # noqa: BLE001 - any startup failure means "not available"
        pytest.skip(f"Spark/Delta unavailable: {exc}")

    yield session
    session.stop()
