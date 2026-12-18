from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys
import tempfile
from typing import Iterable

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.privacy.lgpd_protecao import protect_socios_dataframe


DEFAULT_CHUNK_SIZE = 250_000
MISSING_KEY_SENTINEL = "__MISSING__"

SCHEMAS: dict[str, list[str]] = {
    "socios": [
        "cnpj_basico",
        "identificador_socio",
        "nome_socio",
        "cpf_cnpj_socio",
        "qualificacao_socio",
        "data_entrada_sociedade",
        "pais",
        "representante_legal",
        "nome_representante",
        "qualificacao_representante",
        "faixa_etaria",
    ],
    "emprecsv": [
        "cnpj_basico",
        "razao_social",
        "natureza_juridica",
        "qualificacao_responsavel",
        "capital_social",
        "porte_empresa",
        "ente_federativo_responsavel",
    ],
}

COMPOSITE_KEYS: dict[str, tuple[str, ...]] = {
    "socios": (
        "cnpj_basico",
        "cpf_cnpj_socio",
        "nome_socio",
        "data_entrada_sociedade",
        "identificador_socio",
        "qualificacao_socio",
        "faixa_etaria",
    ),
    "emprecsv": ("cnpj_basico",),
}

DEFAULT_SUBDIRS: dict[str, Path] = {
    "socios": Path("data/raw/socios"),
    "emprecsv": Path("data/raw/empresas"),
}

DEFAULT_PATTERNS: dict[str, str] = {
    "socios": "*SOCIOCSV*",
    "emprecsv": "*EMPRECSV*",
}


def _build_dedup_key(df: pd.DataFrame, key_cols: list[str]) -> pd.Series:
    """Monta chave auxiliar determinística substituindo nulos/vazios por sentinela."""
    normalized_parts = [
        df[col].fillna(MISSING_KEY_SENTINEL).astype(str).str.strip().replace("", MISSING_KEY_SENTINEL)
        for col in key_cols
    ]
    key_series = normalized_parts[0]
    for part in normalized_parts[1:]:
        key_series = key_series + "||" + part
    return key_series


def _deduplicate_by_key(df: pd.DataFrame, key_cols: Iterable[str]) -> pd.DataFrame:
    """Aplica deduplicação mantendo o último registro sem alterar o schema final."""
    valid_keys = [c for c in key_cols if c in df.columns]
    if not valid_keys or df.empty:
        return df.reset_index(drop=True)

    deduped = df.copy()
    deduped["_dedup_key"] = _build_dedup_key(deduped, valid_keys)
    deduped = (
        deduped.drop_duplicates(subset=["_dedup_key"], keep="last")
        .drop(columns=["_dedup_key"])
        .reset_index(drop=True)
    )
    return deduped


def _deduplicate_output_final(df: pd.DataFrame, dataset: str, key_cols: Iterable[str]) -> pd.DataFrame:
    """Trava final pós-LGPD para garantir ausência de duplicatas na chave antes do Parquet."""
    valid_keys = [c for c in key_cols if c in df.columns]
    if not valid_keys or df.empty:
        return df.reset_index(drop=True)

    if dataset == "socios" and "cpf_cnpj_socio" in df.columns:
        non_null_mask = df["cpf_cnpj_socio"].notna()
        non_null_dedup = df.loc[non_null_mask].drop_duplicates(subset=valid_keys, keep="last")
        null_rows = df.loc[~non_null_mask]
        return pd.concat([non_null_dedup, null_rows], ignore_index=True)

    return df.drop_duplicates(subset=valid_keys, keep="last").reset_index(drop=True)


def load_and_deduplicate(
    input_files: Iterable[Path],
    dataset: str = "socios",
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    sep: str = ";",
    encoding: str = "latin1",
) -> pd.DataFrame:
    """Lê arquivos brutos em chunks, normaliza chaves e deduplica mantendo o último registro."""
    columns = SCHEMAS[dataset]
    key_cols = COMPOSITE_KEYS[dataset]
    consolidated = pd.DataFrame()

    for file_path in input_files:
        if not file_path.exists() or not file_path.is_file():
            continue

        reader = pd.read_csv(
            file_path,
            sep=sep,
            quotechar='"',
            encoding=encoding,
            dtype=str,
            header=None,
            names=columns,
            chunksize=chunk_size,
            low_memory=False,
        )

        for chunk in reader:
            chunk = chunk.apply(lambda col: col.str.strip() if col.dtype == "object" else col)

            if consolidated.empty:
                consolidated = chunk
            else:
                consolidated = pd.concat([consolidated, chunk], ignore_index=True)

            consolidated = _deduplicate_by_key(consolidated, key_cols)

    return consolidated.reset_index(drop=True)


def write_parquet_atomic(
    df: pd.DataFrame,
    output_path: Path,
    compression: str = "snappy",
) -> Path:
    """Escreve Parquet via PyArrow em arquivo .tmp e renomeia atomicamente ao concluir."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix=f".{output_path.stem}_",
            suffix=".tmp",
            dir=output_path.parent,
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)

        df.to_parquet(
            tmp_path,
            engine="pyarrow",
            index=False,
            compression=compression,
        )
        os.replace(tmp_path, output_path)
        return output_path
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def run_pipeline(
    dataset: str = "socios",
    raw_dir: Path | None = None,
    output_path: Path | None = None,
    pattern: str | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> Path:
    resolved_raw_dir = raw_dir or DEFAULT_SUBDIRS[dataset]
    resolved_pattern = pattern or DEFAULT_PATTERNS[dataset]
    resolved_output = output_path or Path(f"data/processed/{dataset}.parquet")

    raw_files = sorted(p for p in resolved_raw_dir.rglob(resolved_pattern) if p.is_file())
    if not raw_files:
        raise FileNotFoundError(
            f"Nenhum arquivo encontrado em '{resolved_raw_dir}' com o padrão '{resolved_pattern}'."
        )

    df_dedup = load_and_deduplicate(
        raw_files,
        dataset=dataset,
        chunk_size=chunk_size,
    )

    # Trava final de deduplicação antes da proteção LGPD
    df_dedup = _deduplicate_by_key(df_dedup, COMPOSITE_KEYS[dataset])

    if dataset == "socios":
        hmac_cols = [c for c in ("cpf_cnpj_socio", "representante_legal") if c in df_dedup.columns]
        anon_cols = [c for c in ("nome_socio", "nome_representante") if c in df_dedup.columns]
        df_output = protect_socios_dataframe(
            df_dedup,
            hmac_columns=hmac_cols,
            anonymize_columns=anon_cols,
        )
    else:
        df_output = protect_socios_dataframe(
            df_dedup,
            hmac_columns=(),
            anonymize_columns=(),
        )

    # Trava final pós-LGPD antes da escrita atômica
    df_output = _deduplicate_output_final(df_output, dataset=dataset, key_cols=COMPOSITE_KEYS[dataset])

    return write_parquet_atomic(df_output, resolved_output)


def main() -> None:
    parser = argparse.ArgumentParser(description="Consolida e protege dados da Receita Federal (LGPD).")
    parser.add_argument("--dataset", choices=("socios", "emprecsv"), default="socios")
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--pattern", type=str, default=None)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    args = parser.parse_args()

    saved_path = run_pipeline(
        dataset=args.dataset,
        raw_dir=args.raw_dir,
        output_path=args.output,
        pattern=args.pattern,
        chunk_size=args.chunk_size,
    )
    print(f"Arquivo processado e protegido salvo em: {saved_path}")


if __name__ == "__main__":
    main()