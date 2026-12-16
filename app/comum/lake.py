"""Leitura das tabelas Parquet do data lake (Silver e Gold) sem Spark, com pyarrow.

Usado pelas verificações de qualidade e pelo painel, que precisam só ler tabelas
pequenas: subir uma JVM do Spark para isso seria lento e gastaria memória.
"""
from __future__ import annotations

from comum import config


def sistema_arquivos():
    from pyarrow import fs

    return fs.S3FileSystem(
        endpoint_override=config.S3_ENDPOINT,
        scheme="https" if config.S3_ENDPOINT.startswith("https") else "http",
        access_key=config.S3_ACCESS_KEY,
        secret_key=config.S3_SECRET_KEY,
        region="us-east-1",
    )


def dias_disponiveis(bucket: str, tabela: str) -> list[str]:
    """Partições dt=AAAA-MM-DD existentes na tabela, da mais recente para a mais antiga."""
    from pyarrow import fs

    try:
        itens = sistema_arquivos().get_file_info(fs.FileSelector(f"{bucket}/{tabela}", allow_not_found=True))
    except OSError:
        return []
    dias = [i.base_name.removeprefix("dt=") for i in itens
            if i.type == fs.FileType.Directory and i.base_name.startswith("dt=")]
    return sorted(dias, reverse=True)


def ler_tabela(bucket: str, tabela: str, dt: str | None = None):
    """Lê a tabela (ou só a partição dt) como DataFrame do pandas."""
    import pyarrow.dataset as ds

    caminho = f"{bucket}/{tabela}" + (f"/dt={dt}" if dt else "")
    tabela_arrow = ds.dataset(caminho, filesystem=sistema_arquivos(), format="parquet",
                              partitioning="hive").to_table()
    df = tabela_arrow.to_pandas()
    if dt and "dt" not in df.columns:
        df["dt"] = dt
    return df


def gravar_tabela(bucket: str, tabela: str, dt: str, df) -> str:
    """Grava um DataFrame pequeno do pandas como a partição dt da tabela (substitui a anterior)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    caminho = f"{bucket}/{tabela}/dt={dt}/dados.parquet"
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), caminho, filesystem=sistema_arquivos())
    return caminho
