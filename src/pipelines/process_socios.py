from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Iterable

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.privacy.lgpd_protecao import protect_socios_dataframe


DEFAULT_CHUNK_SIZE = 250_000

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
    "socios": ("cnpj_basico", "cpf_cnpj_socio", "nome_socio", "data_entrada_sociedade"),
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


def load_and_deduplicate(
    input_files: Iterable[Path],
    dataset: str = "socios",
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    sep: str = ";",
    encoding: str = "latin1",
) -> pd.DataFrame:
    """Lê arquivos brutos da Receita Federal em chunks e consolida mantendo o último registro."""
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

            valid_keys = [c for c in key_cols if c in consolidated.columns]
            if valid_keys:
                consolidated = consolidated.drop_duplicates(subset=valid_keys, keep="last")

    return consolidated.reset_index(drop=True)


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

    raw_files = sorted(
        p for p in resolved_raw_dir.rglob(resolved_pattern) if p.is_file()
    )
    if not raw_files:
        raise FileNotFoundError(
            f"Nenhum arquivo encontrado em '{resolved_raw_dir}' com o padrão '{resolved_pattern}'."
        )

    df_dedup = load_and_deduplicate(
        raw_files,
        dataset=dataset,
        chunk_size=chunk_size,
    )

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

    resolved_output.parent.mkdir(parents=True, exist_ok=True)
    df_output.to_parquet(resolved_output, index=False)
    return resolved_output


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