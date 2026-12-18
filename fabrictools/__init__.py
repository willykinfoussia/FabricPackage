"""fabrictools — PySpark helpers for Microsoft Fabric Lakehouses and Warehouses.

This package re-exports a single flat API (see ``__all__``) using PEP 562 lazy
loading so ``import fabrictools`` stays fast without eagerly importing optional
heavy stacks (LangChain, Semantic Link, country datasets, etc.). Full parameter
lists and behaviour are documented on the **defining modules** (and mirrored in
Sphinx):

* :mod:`fabrictools.io` — read/write/merge Lakehouse, Warehouse JDBC, discovery
* :mod:`fabrictools.quality` — ``clean_data``, Silver metadata, scans, bronze→silver pipelines
* :mod:`fabrictools.prepare` — prepared-layer schema, resolution, transforms, semantic publish
* :mod:`fabrictools.dimensions` — date / country / city / attribute dimensions and orchestration
* :mod:`fabrictools.transform` — column renames, filters, joins, wide-month reshapes
* :mod:`fabrictools.powerquery` — Power Query-style ``Table.*``, ``Text.*``, ``Date.*``, ``Number.*`` API
* :mod:`fabrictools.excel` — Excel formula-style ``Excel.XLookup``, ``Excel.SumIf``, … API
* :mod:`fabrictools.pipelines` — shared bulk job config (``tables_config`` parsing)
* :mod:`fabrictools.integrations.ifs` — IFS Cloud OData read helpers (OAuth2, Spark, Lakehouse)
* :mod:`fabrictools.ai` — agent LangChain OpenRouter + recherche DuckDuckGo (``ai_response``, colonnes IA)
"""

from __future__ import annotations

import importlib
from typing import Any

from fabrictools._version import __version__

# Maps public symbol name -> (defining_module, attribute_name, rebind_module_name)
_LAZY_EXPORTS: dict[str, tuple[str, str, bool]] = {
    # io.lakehouse
    "lakehouse_table_exists": ("fabrictools.io.lakehouse", "lakehouse_table_exists", True),
    "read_lakehouse": ("fabrictools.io.lakehouse", "read_lakehouse", True),
    "read_lakehouses": ("fabrictools.io.lakehouse", "read_lakehouses", True),
    "write_lakehouse": ("fabrictools.io.lakehouse", "write_lakehouse", True),
    "write_lakehouses": ("fabrictools.io.lakehouse", "write_lakehouses", True),
    "merge_lakehouse": ("fabrictools.io.lakehouse", "merge_lakehouse", True),
    "delete_lakehouse": ("fabrictools.io.lakehouse", "delete_lakehouse", True),
    "delete_all_lakehouse_tables": ("fabrictools.io.lakehouse", "delete_all_lakehouse_tables", True),
    # io.warehouse
    "read_warehouse": ("fabrictools.io.warehouse", "read_warehouse", True),
    "write_warehouse": ("fabrictools.io.warehouse", "write_warehouse", True),
    # quality
    "clean_data": ("fabrictools.quality.clean", "clean_data", True),
    "add_silver_metadata": ("fabrictools.quality.clean", "add_silver_metadata", True),
    "to_snake_case": ("fabrictools.quality.clean", "to_snake_case", True),
    "scan_data_errors": ("fabrictools.quality.scan", "scan_data_errors", True),
    "clean_and_write_data": ("fabrictools.quality.pipeline", "clean_and_write_data", True),
    "clean_and_write_all_tables": ("fabrictools.quality.pipeline", "clean_and_write_all_tables", True),
    # integrations.ifs
    "IFSConfig": ("fabrictools.integrations.ifs", "IFSConfig", True),
    "IFSClient": ("fabrictools.integrations.ifs", "IFSClient", True),
    "IFSError": ("fabrictools.integrations.ifs", "IFSError", True),
    "diagnose_ifs_connectivity": ("fabrictools.integrations.ifs", "diagnose_ifs_connectivity", True),
    "ifs_config_with_keyvault_secret": ("fabrictools.integrations.ifs", "ifs_config_with_keyvault_secret", True),
    "ifs_data_to_dataframe": ("fabrictools.integrations.ifs", "ifs_data_to_dataframe", True),
    "ifs_request_json": ("fabrictools.integrations.ifs", "ifs_request_json", True),
    "parse_ifs_data": ("fabrictools.integrations.ifs", "parse_ifs_data", True),
    "read_ifs_entity": ("fabrictools.integrations.ifs", "read_ifs_entity", True),
    "read_ifs_entity_with_token": ("fabrictools.integrations.ifs", "read_ifs_entity_with_token", True),
    "read_ifs_to_lakehouse": ("fabrictools.integrations.ifs", "read_ifs_to_lakehouse", True),
    "write_ifs_data_to_lakehouse": ("fabrictools.integrations.ifs", "write_ifs_data_to_lakehouse", True),
    "write_ifs_data_to_lakehouses": ("fabrictools.integrations.ifs", "write_ifs_data_to_lakehouses", True),
    # dimensions (direct leaf modules to avoid pulling geo dataset on date-only use)
    "build_dimension_date": ("fabrictools.dimensions.date", "build_dimension_date", True),
    "build_dimension_country": ("fabrictools.dimensions.geo", "build_dimension_country", True),
    "build_dimension_city": ("fabrictools.dimensions.geo", "build_dimension_city", True),
    "build_dimension_from_columns": ("fabrictools.dimensions.attribute", "build_dimension_from_columns", True),
    "generate_dimensions": ("fabrictools.dimensions.pipeline", "generate_dimensions", True),
    # prepare (direct leaf modules to avoid pulling sempy on business-ready writes)
    "snapshot_source_schema": ("fabrictools.prepare.schema", "snapshot_source_schema", True),
    "resolve_columns": ("fabrictools.prepare.resolve", "resolve_columns", True),
    "transform_to_prepared": ("fabrictools.prepare.transform", "transform_to_prepared", True),
    "write_prepared_table": ("fabrictools.prepare.transform", "write_prepared_table", True),
    "generate_prepared_aggregations": ("fabrictools.prepare.aggregations", "generate_prepared_aggregations", True),
    "publish_semantic_model": ("fabrictools.prepare.semantic", "publish_semantic_model", True),
    "prepare_and_write_data": ("fabrictools.prepare.pipeline", "prepare_and_write_data", True),
    "prepare_and_write_all_tables": ("fabrictools.prepare.pipeline", "prepare_and_write_all_tables", True),
    "make_business_ready": ("fabrictools.prepare.business", "make_business_ready", True),
    # transform
    "ParamResolver": ("fabrictools.transform", "ParamResolver", True),
    "filter_column_by_values": ("fabrictools.transform", "filter_column_by_values", True),
    "drop_rows_over_empty_percent": ("fabrictools.transform", "drop_rows_over_empty_percent", True),
    "cast_columns": ("fabrictools.transform", "cast_columns", True),
    "merge_dataframes": ("fabrictools.transform", "merge_dataframes", True),
    "metric_value_for_class": ("fabrictools.transform", "metric_value_for_class", True),
    "remove_columns": ("fabrictools.transform", "remove_columns", True),
    "rename_columns_normalized": ("fabrictools.transform", "rename_columns_normalized", True),
    "rename_columns_pq_serial_to_dates": ("fabrictools.transform", "rename_columns_pq_serial_to_dates", True),
    "rename_columns_pq_serial_to_mois_annee": ("fabrictools.transform", "rename_columns_pq_serial_to_mois_annee", True),
    "rename_columns_month_year_block_labels": ("fabrictools.transform", "rename_columns_month_year_block_labels", True),
    "month_from_fr_text": ("fabrictools.transform", "month_from_fr_text", True),
    "month_start_from_ca_monthly_col": ("fabrictools.transform", "month_start_from_ca_monthly_col", True),
    "resolve_dataframe_column": ("fabrictools.transform", "resolve_dataframe_column", True),
    "wide_value_columns": ("fabrictools.transform", "wide_value_columns", True),
    "dataframe_unpivot_wide_month_suffix": ("fabrictools.transform", "dataframe_unpivot_wide_month_suffix", True),
    "dataframe_last_nonnull_wide_month_from_long": ("fabrictools.transform", "dataframe_last_nonnull_wide_month_from_long", True),
    "dataframe_pivot_category_wide_month_from_long": ("fabrictools.transform", "dataframe_pivot_category_wide_month_from_long", True),
    "transform_wide_month_suffix": ("fabrictools.transform", "transform_wide_month_suffix", True),
    "norm_text": ("fabrictools.transform", "norm_text", True),
    "empty_or_null": ("fabrictools.transform", "empty_or_null", True),
    "coalesce_dim": ("fabrictools.transform", "coalesce_dim", True),
    "build_tcd": ("fabrictools.transform", "build_tcd", True),
    "year_from_fr_text": ("fabrictools.transform", "year_from_fr_text", True),
    "with_year_month_from_fr_text": ("fabrictools.transform", "with_year_month_from_fr_text", True),
    # ai
    "AIError": ("fabrictools.ai", "AIError", True),
    "ai_response": ("fabrictools.ai", "ai_response", True),
    "with_ai_column": ("fabrictools.ai", "with_ai_column", True),
    "transform_ai_column": ("fabrictools.ai", "transform_ai_column", True),
    # powerquery & excel
    "Currency": ("fabrictools.powerquery", "Currency", False),
    "Date": ("fabrictools.powerquery", "Date", False),
    "DateTime": ("fabrictools.powerquery", "DateTime", False),
    "Excel": ("fabrictools.excel", "Excel", False),
    "Int64": ("fabrictools.powerquery", "Int64", False),
    "List": ("fabrictools.powerquery", "List", False),
    "Number": ("fabrictools.powerquery", "Number", False),
    "Order": ("fabrictools.powerquery", "Order", False),
    "Percentage": ("fabrictools.powerquery", "Percentage", False),
    "Table": ("fabrictools.powerquery", "Table", False),
    "Text": ("fabrictools.powerquery", "Text", False),
    "type": ("fabrictools.powerquery", "type", False),
}

__all__ = list(_LAZY_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    spec = _LAZY_EXPORTS.get(name)
    if spec is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name, rebind_module = spec
    module = importlib.import_module(module_name)
    value = getattr(module, attr_name)
    if rebind_module:
        try:
            value.__module__ = __name__
        except (AttributeError, TypeError):
            pass
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals().keys()) | set(__all__))
