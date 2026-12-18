from __future__ import annotations

import hashlib
import hmac
import os
import re
from typing import Iterable

import pandas as pd


class MissingSecretKeyError(RuntimeError):
    """Bloqueia a persistência quando a chave HMAC não está disponível no ambiente."""


def load_hmac_key(env_var: str = "LGPD_HMAC_SECRET_KEY") -> bytes:
    """Carrega a chave secreta exclusivamente de variável de ambiente (fail-closed)."""
    secret = os.getenv(env_var, "").strip()
    if not secret:
        raise MissingSecretKeyError(
            f"Variável de ambiente '{env_var}' ausente ou vazia. Operação bloqueada (fail-closed)."
        )
    return secret.encode("utf-8")


def pseudonymize_hmac_sha256(value: object, secret_key: bytes, context: str = "") -> str | None:
    """Pseudonimização determinística e verificável com chave (não reversível por descriptografia).

    Permite cruzamentos controlados recalculando o HMAC com a mesma chave secreta e contexto,
    sem expor o identificador original nem permitir recuperação direta do valor bruto.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    normalized = re.sub(r"\s+", " ", str(value).strip()).upper()
    if not normalized:
        return None
    payload = f"{context}:{normalized}".encode("utf-8") if context else normalized.encode("utf-8")
    digest = hmac.new(secret_key, payload, hashlib.sha256).hexdigest()
    return f"hmac_{digest}"


def anonymize_irreversible(value: object, replacement: str = "ANONIMIZADO") -> str | None:
    """Anonimização irreversível para campos sem necessidade de reidentificação ou cruzamento."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if not str(value).strip():
        return None
    return replacement


def protect_socios_dataframe(
    df: pd.DataFrame,
    hmac_columns: Iterable[str] = ("cpf", "cpf_cnpj_socio"),
    anonymize_columns: Iterable[str] = ("nome_socio",),
    env_var: str = "LGPD_HMAC_SECRET_KEY",
) -> pd.DataFrame:
    """Aplica proteção LGPD em cópia do DataFrame antes da gravação em data/processed/.

    Valida a chave antes de qualquer transformação e aceita iteráveis vazios para datasets
    sem colunas PII mapeadas (como `emprecsv` no estado atual).
    """
    key = load_hmac_key(env_var=env_var)
    protected = df.copy()

    for col in hmac_columns:
        if col in protected.columns:
            protected[col] = protected[col].map(
                lambda v: pseudonymize_hmac_sha256(v, key, context=col)
            )

    for col in anonymize_columns:
        if col in protected.columns:
            protected[col] = protected[col].map(anonymize_irreversible)

    return protected