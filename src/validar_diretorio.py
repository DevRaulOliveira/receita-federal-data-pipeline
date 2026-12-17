from pathlib import Path
from config import DOMINIOS

def valid_dir(caminho: str | Path) -> Path:
    destino = Path(caminho)

    if not destino.exists():
        raise FileNotFoundError(f"O caminho mencionado não foi encontrado: {destino}")

    if not destino.is_dir():
        raise NotADirectoryError(f"O caminho mencionado não é um diretório: {destino}")
    
    return destino

def test_dir(
        dominios: dict[str, Path] = DOMINIOS,
        dominio: str | None = None,
) -> dict[str, Path]:
    if dominio is not None:
        if dominio not in dominios:
            raise KeyError(f"Diretorio '{dominio}' não encontrado em DOMINIOS")
        return {dominio: test_dir(dominios[dominio])}
    
    validados: dict[str, Path] = {}
    for nome_dominio, caminho in dominios.items():
        try:
            validados[nome_dominio] = valid_dir(caminho)
        except (FileNotFoundError, NotADirectoryError) as exc:
            raise type(exc)(f"Falha no domínio '{nome_dominio}' : {exc}")

    return validados


if __name__ == "__main__":
    dir_encontrados = test_dir()
    nome_dominios = ",".join(dir_encontrados.keys())
    print(f"Dominios encontrados {nome_dominios}")