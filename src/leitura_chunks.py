from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
import time

import pandas as pd

try:
    from auditoria import registrar_evento
    from config import DOMINIOS
    from metadata_arquivos import classificar_arquivos_dominio
    from src.validar_arquivos import listar_arquivos
except ModuleNotFoundError:
    from auditoria import registrar_evento
    from config import DOMINIOS
    from metadata_arquivos import classificar_arquivos_dominio
    from validar_arquivos import listar_arquivos

CHUNK_SIZE = 100_000
ENCODINGS_PADRAO = ("latin1", "cp1252")


@dataclass(frozen=True)
class MetricasLeitura:
    """Resumo da leitura em blocos de um arquivo."""

    arquivo: str
    chunks_processados: int
    linhas_lidas: int
    pico_memoria_chunk_mb: float
    duracao_s: float


def _estimar_memoria_mb(df: pd.DataFrame) -> float:
    """Estima o uso de memória de um chunk em MB sem depender de libs externas."""
    return float(df.memory_usage(deep=True).sum()) / (1024 * 1024)


def iterar_chunks_csv(
    arquivo: Path,
    *,
    chunk_size: int = CHUNK_SIZE,
    sep: str = ";",
    encoding: str = "latin1",
    nomes_colunas: list[str] | None = None,
    tem_cabecalho: bool = False,
) -> Iterator[pd.DataFrame]:
    """Lê arquivos CSV/Receita em blocos usando dtype=str para preservar zeros."""
    if chunk_size <= 0:
        raise ValueError("chunk_size deve ser maior que zero.")

    header = 0 if tem_cabecalho else None

    try:
        reader = pd.read_csv(
            arquivo,
            sep=sep,
            encoding=encoding,
            dtype=str,
            header=header,
            names=nomes_colunas,
            chunksize=chunk_size,
            keep_default_na=False,
            low_memory=False,
        )
        for chunk in reader:
            yield chunk
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"Arquivo não encontrado para leitura em chunks: {arquivo}"
        ) from exc
    except PermissionError as exc:
        raise PermissionError(
            f"Sem permissão para ler o arquivo em chunks: {arquivo}"
        ) from exc
    except UnicodeDecodeError as exc:
        raise UnicodeDecodeError(
            exc.encoding,
            exc.object,
            exc.start,
            exc.end,
            f"Falha de encoding ({encoding}) ao ler '{arquivo}': {exc.reason}",
        ) from exc
    except pd.errors.EmptyDataError as exc:
        raise ValueError(f"Arquivo vazio ou sem colunas legíveis: {arquivo}") from exc
    except pd.errors.ParserError as exc:
        raise ValueError(f"Falha de parsing CSV em '{arquivo}': {exc}") from exc


def processar_arquivo_em_chunks(
    dominio: str,
    arquivo: Path,
    *,
    run_id: str,
    sha256: str | None = None,
    chunk_size: int = CHUNK_SIZE,
    encoding: str = "latin1",
    nomes_colunas: list[str] | None = None,
) -> MetricasLeitura:
    """Consome o arquivo bloco a bloco, valida integridade e registra métricas."""
    inicio = time.perf_counter()
    chunks_processados = 0
    linhas_lidas = 0
    pico_mb = 0.0

    try:
        for idx, chunk in enumerate(
            iterar_chunks_csv(
                arquivo,
                chunk_size=chunk_size,
                encoding=encoding,
                nomes_colunas=nomes_colunas,
            ),
            start=1,
        ):
            chunks_processados = idx
            linhas_lidas += len(chunk)
            mem_mb = _estimar_memoria_mb(chunk)
            if mem_mb > pico_mb:
                pico_mb = mem_mb

        duracao = round(time.perf_counter() - inicio, 4)
        registrar_evento(
            run_id=run_id,
            dominio=dominio,
            arquivo=arquivo.name,
            hash_sha256=sha256,
            status="NOVO",
            detalhes=(
                f"Leitura em chunks concluída: {chunks_processados} bloco(s), "
                f"{linhas_lidas} linha(s)."
            ),
            metricas={
                "chunk_size": chunk_size,
                "chunks_processados": chunks_processados,
                "linhas_lidas": linhas_lidas,
                "pico_memoria_chunk_mb": round(pico_mb, 2),
                "duracao_s": duracao,
                "encoding": encoding,
            },
        )
        return MetricasLeitura(
            arquivo=arquivo.name,
            chunks_processados=chunks_processados,
            linhas_lidas=linhas_lidas,
            pico_memoria_chunk_mb=round(pico_mb, 2),
            duracao_s=duracao,
        )
    except Exception as exc:
        registrar_evento(
            run_id=run_id,
            dominio=dominio,
            arquivo=arquivo.name,
            hash_sha256=sha256,
            status="ERRO",
            detalhes="Falha durante leitura iterativa em chunks.",
            erro=f"{type(exc).__name__}: {exc}",
            metricas={"chunk_size": chunk_size, "encoding": encoding},
        )
        raise


if __name__ == "__main__":
    run_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())

    for nome_dominio, caminho_dominio in DOMINIOS.items():
        arquivos_validos = listar_arquivos(caminho_dominio)
        classificados = classificar_arquivos_dominio(nome_dominio, arquivos_validos)
        elegiveis = [r for r in classificados if r.status in ("NOVO", "MODIFICADO")]

        for item in elegiveis:
            arquivo_path = Path(item.metadata.caminho)
            metricas = processar_arquivo_em_chunks(
                nome_dominio,
                arquivo_path,
                run_id=run_id,
                sha256=item.metadata.sha256,
                chunk_size=50_000,
            )
            print(
                f"[{nome_dominio}] {metricas.arquivo} | "
                f"chunks={metricas.chunks_processados} | "
                f"linhas={metricas.linhas_lidas} | "
                f"pico_chunk={metricas.pico_memoria_chunk_mb} MB"
            )