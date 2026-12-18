from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pyarrow.parquet as pq
import pytest

from src.pipelines import process_socios


def _sample_socios_rows() -> list[list[str]]:
    return [
        # Par duplicado exato na chave composta (deve colapsar para 1 linha)
        [
            "04474731",
            "2",
            "SOCIO A",
            "12345678901",
            "49",
            "20080415",
            "",
            "99988877766",
            "REP A",
            "00",
            "8",
        ],
        [
            "04474731",
            "2",
            "SOCIO A",
            "12345678901",
            "49",
            "20080415",
            "",
            "99988877766",
            "REP A",
            "00",
            "8",
        ],
        # Mesma chave base, mas faixa_etaria distinta (deve permanecer como 2 linhas)
        [
            "03052000",
            "2",
            "SOCIO B",
            "11122233344",
            "22",
            "19990317",
            "",
            "55544433322",
            "REP B",
            "00",
            "6",
        ],
        [
            "03052000",
            "2",
            "SOCIO B",
            "11122233344",
            "22",
            "19990317",
            "",
            "55544433322",
            "REP B",
            "00",
            "8",
        ],
        # Registros com cpf_cnpj_socio vazio/nulo (devem ser preservados para auditoria)
        [
            "00011547",
            "2",
            "SOCIO SEM DOC",
            "",
            "49",
            "20010509",
            "",
            "",
            "",
            "00",
            "7",
        ],
        [
            "00011547",
            "2",
            "SOCIO SEM DOC",
            "",
            "49",
            "20010509",
            "",
            "",
            "",
            "00",
            "7",
        ],
    ]


def test_write_parquet_atomic_cleans_temp_file_on_failure(tmp_path: Path) -> None:
    target = tmp_path / "socios.parquet"
    df = pd.DataFrame({"cnpj_basico": ["00000000"]})

    with patch.object(pd.DataFrame, "to_parquet", side_effect=OSError("falha simulada")):
        with pytest.raises(OSError, match="falha simulada"):
            process_socios.write_parquet_atomic(df, target)

    assert not target.exists()
    assert list(tmp_path.glob("*.tmp*")) == []


def test_deduplicate_by_key_respects_faixa_etaria_and_sentinels() -> None:
    cols = process_socios.SCHEMAS["socios"]
    df = pd.DataFrame(_sample_socios_rows(), columns=cols)

    deduped = process_socios._deduplicate_by_key(df, process_socios.COMPOSITE_KEYS["socios"])

    assert list(deduped.columns) == cols
    assert len(deduped) == 5
    assert len(deduped[deduped["cnpj_basico"] == "04474731"]) == 1
    assert len(deduped[deduped["cnpj_basico"] == "03052000"]) == 2
    assert len(deduped[deduped["cnpj_basico"] == "00011547"]) == 2


def test_run_pipeline_socios_end_to_end_lgpd_and_zero_non_null_dups(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_dir = tmp_path / "raw" / "socios"
    raw_dir.mkdir(parents=True)
    raw_file = raw_dir / "F00000.SOCIOCSV"

    cols = process_socios.SCHEMAS["socios"]
    raw_df = pd.DataFrame(_sample_socios_rows(), columns=cols)
    raw_df.to_csv(raw_file, sep=";", header=False, index=False, encoding="latin1")

    def fake_protect(
        df: pd.DataFrame,
        hmac_columns: tuple[str, ...] | list[str] = (),
        anonymize_columns: tuple[str, ...] | list[str] = (),
    ) -> pd.DataFrame:
        protected = df.copy()
        for col in hmac_columns:
            if col in protected.columns:
                mask = protected[col].notna() & (protected[col].astype(str).str.strip() != "")
                protected.loc[mask, col] = "hmac_" + protected.loc[mask, col].astype(str)
                protected.loc[~mask, col] = None
        for col in anonymize_columns:
            if col in protected.columns:
                mask = protected[col].notna() & (protected[col].astype(str).str.strip() != "")
                protected.loc[mask, col] = "ANONIMIZADO"
        return protected

    monkeypatch.setattr(process_socios, "protect_socios_dataframe", fake_protect)

    output_path = tmp_path / "processed" / "socios.parquet"
    saved = process_socios.run_pipeline(
        dataset="socios",
        raw_dir=raw_dir,
        output_path=output_path,
        pattern="*SOCIOCSV*",
        chunk_size=2,
    )

    assert saved == output_path
    assert output_path.exists()
    assert list(output_path.parent.glob("*.tmp*")) == []

    table = pq.read_table(output_path)
    df_out = table.to_pandas()
    keys = list(process_socios.COMPOSITE_KEYS["socios"])

    assert table.num_columns == len(cols)
    non_null = df_out.dropna(subset=["cpf_cnpj_socio"])
    assert int(non_null.duplicated(subset=keys).sum()) == 0
    assert (non_null["nome_socio"] == "ANONIMIZADO").all()
    assert non_null["cpf_cnpj_socio"].str.startswith("hmac_").all()