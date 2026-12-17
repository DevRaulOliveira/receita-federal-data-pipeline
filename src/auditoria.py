from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Literal

try:
    from config import DOMINIOS
    from metadata_arquivos import classificar_arquivos_dominio
    from validar_arquivos import listar_arquivos
except ModuleNotFoundError:
    from config import DOMINIOS
    from metadata_arquivos import classificar_arquivos_dominio
    from validar_arquivos import listar_arquivos

AUDIT_DIR = Path("data/audit")
AUDIT_FILE = AUDIT_DIR / "pipeline_audit.jsonl"

StatusAuditoria = Literal["NOVO", "MODIFICADO", "IGNORADO", "ERRO"]
ResultadoEvento = Literal["SUCESSO", "FALHA"]


@dataclass(frozen=True)
class EventoAuditoria:
    """Registro estruturado de um evento da execução do pipeline."""

    timestamp: str
    run_id: str
    nivel: Literal["INFO", "ERROR"]
    resultado: ResultadoEvento
    dominio: str
    arquivo: str
    hash_sha256: str | None
    status: StatusAuditoria
    detalhes: str
    erro: str | None = None
    metricas: dict[str, Any] | None = None


def timestamp_iso_utc() -> str:
    """Retorna timestamp padronizado em ISO 8601 (UTC)."""
    return datetime.now(timezone.utc).isoformat()


def registrar_evento(
    *,
    run_id: str,
    dominio: str,
    arquivo: str,
    status: StatusAuditoria,
    detalhes: str,
    hash_sha256: str | None = None,
    erro: str | None = None,
    metricas: dict[str, Any] | None = None,
    audit_file: Path = AUDIT_FILE,
) -> Path:
    """Acrescenta um evento estruturado em JSONL sem sobrescrever históricos."""
    audit_file.parent.mkdir(parents=True, exist_ok=True)

    eh_erro = status == "ERRO" or erro is not None
    evento = EventoAuditoria(
        timestamp=timestamp_iso_utc(),
        run_id=run_id,
        nivel="ERROR" if eh_erro else "INFO",
        resultado="FALHA" if eh_erro else "SUCESSO",
        dominio=dominio,
        arquivo=arquivo,
        hash_sha256=hash_sha256,
        status=status,
        detalhes=detalhes,
        erro=erro,
        metricas=metricas,
    )

    linha = json.dumps(asdict(evento), ensure_ascii=False)
    try:
        with audit_file.open("a", encoding="utf-8") as handle:
            handle.write(f"{linha}\n")
    except PermissionError as exc:
        raise PermissionError(
            f"Sem permissão para gravar auditoria em '{audit_file}'"
        ) from exc
    except OSError as exc:
        raise OSError(
            f"Falha de I/O ao gravar auditoria em '{audit_file}': {exc}"
        ) from exc

    return audit_file


def auditar_classificacao_dominio(
    *,
    run_id: str,
    dominio: str,
    resultados: list[Any],
    audit_file: Path = AUDIT_FILE,
) -> dict[str, int]:
    """Registra eventos de NOVO, MODIFICADO e IGNORADO a partir da classificação."""
    contadores = {"NOVO": 0, "MODIFICADO": 0, "IGNORADO": 0, "ERRO": 0}

    for item in resultados:
        meta = item.metadata
        status_origem = item.status

        if status_origem == "INALTERADO":
            status_audit: StatusAuditoria = "IGNORADO"
            detalhes = "Arquivo inalterado em relação ao estado anterior; ignorado."
        else:
            status_audit = status_origem
            detalhes = f"Arquivo classificado como {status_origem} para ingestão."

        registrar_evento(
            run_id=run_id,
            dominio=dominio,
            arquivo=meta.nome,
            hash_sha256=meta.sha256,
            status=status_audit,
            detalhes=detalhes,
            metricas={"size_bytes": meta.size, "mtime_ns": meta.mtime_ns},
            audit_file=audit_file,
        )
        contadores[status_audit] += 1

    return contadores


if __name__ == "__main__":
    execucao_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    resumo_geral = {"NOVO": 0, "MODIFICADO": 0, "IGNORADO": 0, "ERRO": 0}

    for nome_dominio, caminho_dominio in DOMINIOS.items():
        try:
            arquivos_validos = listar_arquivos(caminho_dominio)
            classificados = classificar_arquivos_dominio(nome_dominio, arquivos_validos)
            contadores = auditar_classificacao_dominio(
                run_id=execucao_id,
                dominio=nome_dominio,
                resultados=classificados,
            )
            for chave, valor in contadores.items():
                resumo_geral[chave] += valor
        except Exception as exc:
            resumo_geral["ERRO"] += 1
            registrar_evento(
                run_id=execucao_id,
                dominio=nome_dominio,
                arquivo="*",
                hash_sha256=None,
                status="ERRO",
                detalhes="Falha durante descoberta, validação ou classificação do domínio.",
                erro=f"{type(exc).__name__}: {exc}",
            )

    print(f"[{execucao_id}] resumo auditoria: {resumo_geral}")