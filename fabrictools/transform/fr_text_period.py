"""Extract year and month integers from free-form French text labels (Spark Column expressions)."""

from __future__ import annotations

import re
from typing import Union

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from fabrictools.transform._fr_month_tokens import MONTH_TOKENS_BY_LENGTH
from fabrictools.transform.columns import resolve_dataframe_column

# Spark-side accent folding (input is already lowercased).
_ACCENT_REPLACEMENTS: tuple[tuple[str, str], ...] = (
    ("é", "e"),
    ("è", "e"),
    ("ê", "e"),
    ("ë", "e"),
    ("à", "a"),
    ("â", "a"),
    ("ä", "a"),
    ("ù", "u"),
    ("û", "u"),
    ("ü", "u"),
    ("î", "i"),
    ("ï", "i"),
    ("ô", "o"),
    ("ö", "o"),
    ("ç", "c"),
    ("ÿ", "y"),
)
_ACCENT_FROM: str = "".join(a for a, _ in _ACCENT_REPLACEMENTS)
_ACCENT_TO: str = "".join(b for _, b in _ACCENT_REPLACEMENTS)

# Deduplicated ASCII month tokens sorted longest-first for a single regex match.
_ASCII_MONTH_TOKENS: tuple[tuple[str, int], ...] = tuple(
    (tok, num) for tok, num in MONTH_TOKENS_BY_LENGTH if tok.isascii()
)
_MONTH_EXTRACT_PATTERN: str = (
    r"(?:^|[^a-z])("
    + "|".join(re.escape(tok) for tok, _ in _ASCII_MONTH_TOKENS)
    + r")(?:[^a-z]|$)"
)


def _as_column(expr: Union[Column, str]) -> Column:
    return F.lit(expr) if isinstance(expr, str) else expr


def _normalize_fr_text_column(expr: Union[Column, str]) -> Column:
    """Lowercase string with accents removed; spaces preserved (single translate op)."""
    c = _as_column(expr)
    as_str = F.lower(F.coalesce(c.cast("string"), F.lit("")))
    return F.translate(as_str, _ACCENT_FROM, _ACCENT_TO)


def _month_token_pattern(token: str) -> str:
    escaped = re.escape(token)
    return rf"(^|[^a-z]){escaped}([^a-z]|$)"


def _year_from_norm(norm: Column) -> Column:
    extracted = F.regexp_extract(norm, r"((?:19|20)\d{2})", 1)
    return F.when(extracted != F.lit(""), extracted.cast("int")).otherwise(F.lit(None))


def _month_from_norm(norm: Column) -> Column:
    extracted = F.regexp_extract(norm, _MONTH_EXTRACT_PATTERN, 1)
    kv_pairs: list[Column] = []
    for tok, month_num in _ASCII_MONTH_TOKENS:
        kv_pairs.append(F.lit(tok))
        kv_pairs.append(F.lit(month_num))
    month_map = F.create_map(*kv_pairs)
    return F.when(extracted != F.lit(""), month_map[extracted]).otherwise(F.lit(None)).cast("int")


def year_from_fr_text(expr: Union[Column, str]) -> Column:
    """Extract the first calendar year (1900–2099) from a French text label.

    If ``expr`` is a ``str``, it is wrapped with ``F.lit``.

    :param expr: Spark column or string literal (e.g. ``"OIT fev 2026"``).
    :type expr: ~pyspark.sql.Column | str

    :returns: Integer year column, or null when no year is found.
    :rtype: ~pyspark.sql.Column

    .. rubric:: Example

    >>> df.withColumn("annee", year_from_fr_text("periode_label"))  # doctest: +SKIP
    """
    return _year_from_norm(_normalize_fr_text_column(expr))


def month_from_fr_text(expr: Union[Column, str]) -> Column:
    """Extract month number (1–12) from a French text label (full or abbreviated month).

    Tokens are matched as whole words on accent-stripped lowercase text
    (longest token first, e.g. ``fevrier`` before ``fev``).

    :param expr: Spark column or string literal (e.g. ``"OIT fev 2026"``, ``"févr"``).
    :type expr: ~pyspark.sql.Column | str

    :returns: Integer month column (1–12), or null when no month token matches.
    :rtype: ~pyspark.sql.Column

    .. rubric:: Example

    >>> df.withColumn("mois", month_from_fr_text("periode_label"))  # doctest: +SKIP
    """
    return _month_from_norm(_normalize_fr_text_column(expr))


def with_year_month_from_fr_text(
    df: DataFrame,
    source_col: str,
    year_col: str | None = "annee",
    month_col: str | None = "mois",
    yyyymm_col: str | None = "annee_mois",
) -> DataFrame:
    """Add year and/or month columns parsed from ``source_col`` (resolved like other transform helpers).

    When both ``year_col`` and ``month_col`` are set, also adds a year-month key column
    (``année × 100 + mois``, e.g. February 2026 → ``202602``) unless ``yyyymm_col`` is ``None``.

    :param df: Input dataframe.
    :param source_col: Source text column (physical, normalized, or snake_case label).
    :param year_col: Output year column name (default ``"annee"``). Pass ``None`` to skip.
    :param month_col: Output month column name (default ``"mois"``). Pass ``None`` to skip.
    :param yyyymm_col: Output year-month key column (default ``"yyyymm"``). Pass ``None`` to skip.
    :type df: ~pyspark.sql.DataFrame
    :type source_col: str
    :type year_col: str | None
    :type month_col: str | None
    :type yyyymm_col: str | None

    :returns: Dataframe with one to three added columns.
    :rtype: ~pyspark.sql.DataFrame

    :raises ValueError: If ``source_col`` does not resolve on ``df``, or if both output names are ``None``.

    .. rubric:: Example

    >>> out = with_year_month_from_fr_text(df, "libelle_periode")  # doctest: +SKIP
    >>> out = with_year_month_from_fr_text(df, "libelle_periode", "Annee", "Mois")  # doctest: +SKIP
    >>> out = with_year_month_from_fr_text(  # doctest: +SKIP
    ...     df, "libelle_periode", year_col="Year", month_col="Month"
    ... )
    """
    if year_col is None and month_col is None:
        raise ValueError(
            "with_year_month_from_fr_text: at least one of year_col or month_col must be set."
        )
    physical = resolve_dataframe_column(df, source_col)
    if physical is None:
        raise ValueError(
            f"with_year_month_from_fr_text: source column {source_col!r} does not resolve on the dataframe"
        )
    src = F.col(physical)
    tmp_norm = "__ft_fr_text_norm__"
    while tmp_norm in df.columns:
        tmp_norm = f"_{tmp_norm}"
    out = df.withColumn(tmp_norm, _normalize_fr_text_column(src))
    norm_col = F.col(tmp_norm)
    cols_to_add: dict[str, Column] = {}
    if year_col is not None:
        cols_to_add[year_col] = _year_from_norm(norm_col)
    if month_col is not None:
        cols_to_add[month_col] = _month_from_norm(norm_col)
    if cols_to_add:
        out = out.withColumns(cols_to_add)
    out = out.drop(tmp_norm)
    if year_col is not None and month_col is not None and yyyymm_col is not None:
        out = out.withColumn(
            yyyymm_col,
            F.col(year_col) * F.lit(100) + F.col(month_col),
        )
    return out
