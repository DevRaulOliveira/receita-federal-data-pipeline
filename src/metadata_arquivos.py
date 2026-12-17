from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import tempfile
from typing import Literal

try:
    from src.config import DOMINIOS
    from src.validar_arquivos import listar_arquivos
except ModuleNotFoundError:
    from config import DOMINIOS
    from validar_arquivos import listar_arquivos

HASH_BLOCK_SIZE = 4 * 1024 * 1024  # 4 MB por bloco
STATE_DIR = Path("data/state")

StatusArquivo = Literal["NOVO", "MODIFICADO", "INALTERADO"]


@dataclass(frozen=True)
class FileMetadata:
    """Metadados e assinatura criptográfica de um arquivo validado."""

    nome: str
    caminho: str
    size: int
    mtime: float
    mtime_ns: int
    mtime_utc: str
    sha256: str


@dataclass(frozen=True)
class RegistroClassificacao:
    """Resultado da comparação de um arquivo contra o estado persistido."""

    metadata: FileMetadata
    status: StatusArquivo


def calcular_sha256(arquivo: Path, block_size: int = HASH_BLOCK_SIZE) -> str:
    """Calcula o hash SHA-256 lendo o arquivo em blocos de tamanho fixo."""
    if block_size <= 0:
        raise ValueError("block_size deve ser maior que zero.")

    digest = hashlib.sha256()
    try:
        with arquivo.open("rb") as handle:
            while True:
                bloco = handle.read(block_size)
                if not bloco:
                    break
                digest.update(bloco)
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"Arquivo não encontrado ao calcular SHA-256: {arquivo}"
        ) from exc
    except PermissionError as exc:
        raise PermissionError(
            f"Sem permissão para ler o arquivo ao calcular SHA-256: {arquivo}"
        ) from exc
    except OSError as exc:
        raise OSError(
            f"Falha de I/O ao calcular SHA-256 de '{arquivo}': {exc}"
        ) from exc

    return digest.hexdigest()


def extrair_metadados(
    arquivo: Path,
    block_size: int = HASH_BLOCK_SIZE,
) -> FileMetadata:
    """Extrai size, mtime e sha256 de um arquivo regular usando pathlib."""
    try:
        stat_info = arquivo.stat()
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"Arquivo não encontrado ao extrair metadados: {arquivo}"
        ) from exc
    except PermissionError as exc:
        raise PermissionError(
            f"Sem permissão para ler metadados do arquivo: {arquivo}"
        ) from exc
    except OSError as exc:
        raise OSError(
            f"Falha de I/O ao ler metadados de '{arquivo}': {exc}"
        ) from exc

    sha256 = calcular_sha256(arquivo, block_size=block_size)
    mtime_utc = datetime.fromtimestamp(stat_info.st_mtime, tz=timezone.utc).isoformat()

    return FileMetadata(
        nome=arquivo.name,
        caminho=str(arquivo.resolve()),
        size=stat_info.st_size,
        mtime=stat_info.st_mtime,
        mtime_ns=stat_info.st_mtime_ns,
        mtime_utc=mtime_utc,
        sha256=sha256,
    )


def caminho_estado_dominio(dominio: str, state_dir: Path = STATE_DIR) -> Path:
    """Retorna o caminho do arquivo JSON de estado para o domínio informado."""
    return state_dir / f"{dominio}.json"


def carregar_estado(dominio: str, state_dir: Path = STATE_DIR) -> dict[str, dict]:
    """Carrega o manifesto JSON do domínio; retorna vazio se ainda não existir."""
    arquivo_estado = caminho_estado_dominio(dominio, state_dir=state_dir)
    if not arquivo_estado.exists():
        return {}

    try:
        with arquivo_estado.open("r", encoding="utf-8") as handle:
            dados = json.load(handle)
    except PermissionError as exc:
        raise PermissionError(
            f"Sem permissão para ler o estado em '{arquivo_estado}'"
        ) from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Falha ao ler/decodificar estado JSON em '{arquivo_estado}': {exc}"
        ) from exc

    arquivos = dados.get("arquivos", {})
    return arquivos if isinstance(arquivos, dict) else {}


def salvar_estado(
    dominio: str,
    registros: dict[str, FileMetadata],
    state_dir: Path = STATE_DIR,
) -> Path:
    """Persiste o estado do domínio em JSON com escrita atômica via arquivo temporário."""
    state_dir.mkdir(parents=True, exist_ok=True)
    arquivo_estado = caminho_estado_dominio(dominio, state_dir=state_dir)

    payload = {
        "dominio": dominio,
        "atualizado_em_utc": datetime.now(timezone.utc).isoformat(),
        "arquivos": {chave: asdict(meta) for chave, meta in sorted(registros.items())},
    }

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=state_dir,
            prefix=f".{dominio}_",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            json.dump(payload, handle, indent=2, ensure_ascii=False)
            handle.flush()

        tmp_path.replace(arquivo_estado)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise

    return arquivo_estado


def classificar_arquivos_dominio(
    dominio: str,
    arquivos: list[Path],
    state_dir: Path = STATE_DIR,
    block_size: int = HASH_BLOCK_SIZE,
    persistir: bool = True,
) -> list[RegistroClassificacao]:
    """Classifica arquivos em NOVO, MODIFICADO ou INALTERADO e atualiza o estado JSON."""
    estado_anterior = carregar_estado(dominio, state_dir=state_dir)
    estado_atual: dict[str, FileMetadata] = {}
    resultados: list[RegistroClassificacao] = []

    for arquivo in sorted(arquivos):
        meta = extrair_metadados(arquivo, block_size=block_size)
        chave = arquivo.name
        estado_atual[chave] = meta

        anterior = estado_anterior.get(chave)
        if anterior is None:
            status: StatusArquivo = "NOVO"
        elif anterior.get("sha256") != meta.sha256:
            status = "MODIFICADO"
        else:
            status = "INALTERADO"

        resultados.append(RegistroClassificacao(metadata=meta, status=status))

    if persistir:
        salvar_estado(dominio, estado_atual, state_dir=state_dir)

    return resultados


if __name__ == "__main__":
    for nome_dominio, caminho_dominio in DOMINIOS.items():
        arquivos_validos = listar_arquivos(caminho_dominio)
        classificados = classificar_arquivos_dominio(nome_dominio, arquivos_validos)

        elegiveis = [r for r in classificados if r.status in ("NOVO", "MODIFICADO")]
        print(
            f"[{nome_dominio}] total={len(classificados)} | "
            f"elegiveis={len(elegiveis)}"
        )
        for item in classificados:
            print(
                f"  - {item.metadata.nome} -> {item.status} "
                f"(size={item.metadata.size}, sha256={item.metadata.sha256[:12]}...)"
            )