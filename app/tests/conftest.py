import pytest


@pytest.fixture(scope="session")
def spark():
    """SparkSession local para os testes dos jobs. Os testes são pulados se o PySpark não estiver instalado
    (na imagem `ferramentas` ele não está; na imagem do pipeline, sim)."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    sessao = (SparkSession.builder.master("local[1]").appName("testes")
              .config("spark.sql.shuffle.partitions", "1")
              .config("spark.sql.session.timeZone", "UTC")
              .config("spark.ui.enabled", "false")
              .getOrCreate())
    yield sessao
    sessao.stop()
