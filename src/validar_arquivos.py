from collections.abc import Iterable
from pathlib import Path

try:
    from src.config import DOMINIOS
    from src.validar_diretorio import valid_dir
except ModuleNotFoundError:
    from config import DOMINIOS
    from validar_diretorio import valid_dir


def arquivo_legivel(arquivo: Path) -> bool:
    """Confere se o arquivo tem tamanho maior que 0 bytes e permite leitura."""
    if arquivo.stat().st_size == 0:
        return False

    with arquivo.open("rb") as handle:
        handle.read(1)
    return True


def listar_arquivos(
    caminho: str | Path,
    padrao: str = "*",
    arquivos: bool = True,
    ocultar: bool = True,
    extensoes_permitidas: Iterable[str] | None = None,
) -> list[Path]:
    extensoes_norm = (
        {
            ext.lower() if ext.startswith(".") else f".{ext.lower()}"
            for ext in extensoes_permitidas
        }
        if extensoes_permitidas is not None
        else None
    )

    try:
        diretorio = valid_dir(caminho)
        selecionados: list[Path] = []

        for item in diretorio.glob(padrao):
            if arquivos and not item.is_file():
                continue
            if ocultar and item.name.startswith("."):
                continue
            if extensoes_norm is not None and item.suffix.lower() not in extensoes_norm:
                continue
            if item.is_file() and not arquivo_legivel(item):
                continue

            selecionados.append(item)

        return sorted(selecionados)

    except PermissionError as exc:
        raise PermissionError(
            f"Sem permissão para acessar o recurso: {caminho}: {exc}"
        ) from exc


if __name__ == "__main__":
    for nome_dominio, caminho_dominio in DOMINIOS.items():
        arquivos_validos = listar_arquivos(caminho_dominio)
        print(f"[{nome_dominio}] : {len(arquivos_validos)} arquivo(s)")
        for arquivo in arquivos_validos:
            print(arquivo.name)