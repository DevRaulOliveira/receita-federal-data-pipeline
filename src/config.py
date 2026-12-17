from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent # Caminho da raiz do projeto, sendo o parent que indica a quantos níveis de distancia está a base do projeto

DATA_DIR: Path = BASE_DIR/"data"
RAW_DIR: Path = DATA_DIR/"raw"
PROCESSED_DIR: Path = DATA_DIR/"processed"
STATE_DIR: Path = DATA_DIR/"state"
AUDIT_DIR: Path = DATA_DIR/"audit"


DOMINIOS: dict[str, Path] = {
    "empresas": RAW_DIR/"empresas",
    "socios": RAW_DIR/"socios",
}

CHUNK_SIZE: int = 100_000
HASH_BLOCK_SIZE: int = (4*1024 *1024)