from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Any

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.pipelines.process_socios import (
    COMPOSITE_KEYS,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_PATTERNS,
    DEFAULT_SUBDIRS,
    _deduplicate_by_key,
    _deduplicate_output_final,
    load_and_deduplicate,
    write_parquet_atomic,
)
from src.privacy.lgpd_protecao import protect_socios_dataframe


@dataclass(frozen=True)
class FileRunResult:
    file_name: str
    sha256: str
    status: str
    rows_processed: int
    error: str | None = None


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _compute_sha256(file_path: Path, buffer_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        while True:
            chunk = handle.read(buffer_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _write_json_atomic(payload: dict[str, Any], target_path: Path) -> Path:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            prefix=f".{target_path.stem}_",
            suffix=".tmp",
            dir=target_path.parent,
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            json.dump(payload, tmp_file, indent=2, ensure_ascii=False)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, target_path)
        return target_path
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def _load_state(state_path: Path) -> dict[str, Any]:
    if not state_path.exists():
        return {"version": 1, "files": {}}
    return json.loads(state_path.read_text(encoding="utf-8"))


def _validate_environment(require_hmac_key: bool = True) -> None:
    if require_hmac_key and not os.environ.get("LGPD_HMAC_SECRET_KEY", "").strip():
        raise RuntimeError(
            "Variável LGPD_HMAC_SECRET_KEY ausente ou vazia (fail-closed abortado)."
        )


def _protect_dataset(df: pd.DataFrame, dataset: str) -> pd.DataFrame:
    if dataset == "socios":
        hmac_cols = [c for c in ("cpf_cnpj_socio", "representante_legal") if c in df.columns]
        anon_cols = [c for c in ("nome_socio", "nome_representante") if c in df.columns]
        return protect_socios_dataframe(
            df,
            hmac_columns=hmac_cols,
            anonymize_columns=anon_cols,
        )
    return protect_socios_dataframe(df, hmac_columns=(), anonymize_columns=())


def run_orchestrator(
    dataset: str = "socios",
    raw_dir: Path | None = None,
    output_path: Path | None = None,
    state_dir: Path = Path("data/state"),
    audit_dir: Path = Path("data/audit"),
    pattern: str | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    force: bool = False,
    require_hmac_key: bool = True,
) -> dict[str, Any]:
    _validate_environment(require_hmac_key=require_hmac_key)

    resolved_raw_dir = raw_dir or DEFAULT_SUBDIRS[dataset]
    resolved_pattern = pattern or DEFAULT_PATTERNS[dataset]
    resolved_output = output_path or Path(f"data/processed/{dataset}.parquet")
    state_path = state_dir / f"{dataset}_state.json"

    raw_files = sorted(p for p in resolved_raw_dir.rglob(resolved_pattern) if p.is_file())
    if not raw_files:
        raise FileNotFoundError(
            f"Nenhum arquivo encontrado em '{resolved_raw_dir}' com o padrão '{resolved_pattern}'."
        )

    state = _load_state(state_path)
    files_state: dict[str, Any] = state.setdefault("files", {})

    staged_frames: list[pd.DataFrame] = []
    results: list[FileRunResult] = []
    any_file_changed = False

    # 1. Carrega estado prévio válido se o Parquet já existir (para consolidar com novos arquivos)
    existing_df: pd.DataFrame | None = None
    if resolved_output.exists():
        existing_df = pd.read_parquet(resolved_output)

    for file_path in raw_files:
        file_key = str(file_path.resolve())
        file_hash = _compute_sha256(file_path)
        prev = files_state.get(file_key)

        is_already_committed = (
            not force
            and isinstance(prev, dict)
            and prev.get("status") == "committed"
            and prev.get("sha256") == file_hash
            and resolved_output.exists()
        )

        if is_already_committed:
            results.append(
                FileRunResult(
                    file_name=file_path.name,
                    sha256=file_hash,
                    status="skipped_idempotent",
                    rows_processed=int(prev.get("rows_processed", 0)),
                )
            )
            continue

        try:
            df_file = load_and_deduplicate(
                [file_path],
                dataset=dataset,
                chunk_size=chunk_size,
            )
            df_file = _deduplicate_by_key(df_file, COMPOSITE_KEYS[dataset])
            df_protected = _protect_dataset(df_file, dataset=dataset)
            df_protected = _deduplicate_output_final(
                df_protected,
                dataset=dataset,
                key_cols=COMPOSITE_KEYS[dataset],
            )
            staged_frames.append(df_protected)
            any_file_changed = True
            results.append(
                FileRunResult(
                    file_name=file_path.name,
                    sha256=file_hash,
                    status="staged",
                    rows_processed=len(df_protected),
                )
            )
        except Exception as exc:
            results.append(
                FileRunResult(
                    file_name=file_path.name,
                    sha256=file_hash,
                    status="failed",
                    rows_processed=0,
                    error=str(exc),
                )
            )

    failed_hashes = {r.sha256 for r in results if r.status == "failed"}
    staged_hashes = {r.sha256 for r in results if r.status == "staged"}

    # 2. Consolidação e gravação atômica do Parquet apenas se houve mudança ou arquivo ausente
    if any_file_changed or not resolved_output.exists():
        frames_to_merge: list[pd.DataFrame] = []
        if existing_df is not None and not existing_df.empty:
            frames_to_merge.append(existing_df)
        frames_to_merge.extend(staged_frames)

        if frames_to_merge:
            consolidated = pd.concat(frames_to_merge, ignore_index=True)
            consolidated = _deduplicate_output_final(
                consolidated,
                dataset=dataset,
                key_cols=COMPOSITE_KEYS[dataset],
            )
            write_parquet_atomic(consolidated, resolved_output)
            final_rows = len(consolidated)
        else:
            final_rows = 0
    else:
        final_rows = len(existing_df) if existing_df is not None else 0

    # 3. Auditoria antes de promover o estado de cada arquivo staged
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    audit_path = audit_dir / f"{dataset}_audit_{run_id}.json"
    audit_payload = {
        "run_id": run_id,
        "timestamp_utc": _utc_now_iso(),
        "dataset": dataset,
        "output_parquet": str(resolved_output),
        "final_rows": final_rows,
        "results": [r.__dict__ for r in results],
    }
    _write_json_atomic(audit_payload, audit_path)

    # 4. Atualização de estado SOMENTE após Parquet + auditoria concluídos
    for r in results:
        file_key = next(
            (str(p.resolve()) for p in raw_files if p.name == r.file_name),
            r.file_name,
        )
        if r.status == "staged":
            files_state[file_key] = {
                "file_name": r.file_name,
                "sha256": r.sha256,
                "status": "committed",
                "rows_processed": r.rows_processed,
                "audit_file": str(audit_path),
                "updated_at_utc": _utc_now_iso(),
            }
        elif r.status == "failed" and r.sha256 in failed_hashes:
            files_state[file_key] = {
                "file_name": r.file_name,
                "sha256": r.sha256,
                "status": "failed",
                "rows_processed": 0,
                "last_error": r.error,
                "updated_at_utc": _utc_now_iso(),
            }

    state["updated_at_utc"] = _utc_now_iso()
    _write_json_atomic(state, state_path)

    return {
        "dataset": dataset,
        "output_parquet": str(resolved_output),
        "state_file": str(state_path),
        "audit_file": str(audit_path),
        "final_rows": final_rows,
        "staged_count": len(staged_hashes),
        "failed_count": len(failed_hashes),
        "skipped_count": sum(1 for r in results if r.status == "skipped_idempotent"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Orquestrador incremental, idempotente e auditável (Receita Federal / LGPD)."
    )
    parser.add_argument("--dataset", choices=("socios", "emprecsv"), default="socios")
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--state-dir", type=Path, default=Path("data/state"))
    parser.add_argument("--audit-dir", type=Path, default=Path("data/audit"))
    parser.add_argument("--pattern", type=str, default=None)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    parser.add_argument("--force", action="store_true", help="Reprocessa mesmo com hash já commitado.")
    args = parser.parse_args()

    summary = run_orchestrator(
        dataset=args.dataset,
        raw_dir=args.raw_dir,
        output_path=args.output,
        state_dir=args.state_dir,
        audit_dir=args.audit_dir,
        pattern=args.pattern,
        chunk_size=args.chunk_size,
        force=args.force,
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()