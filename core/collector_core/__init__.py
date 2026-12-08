"""平台共享核心：schema 推断、数据源连接串、写入 Sink。"""

from .datasource import build_connection_url, normalize_table_name, test_connection
from .schema import ColumnDef, TableSchema, infer_schema
from .sinks import Sink, create_sink

__all__ = [
    "ColumnDef",
    "TableSchema",
    "infer_schema",
    "Sink",
    "create_sink",
    "build_connection_url",
    "normalize_table_name",
    "test_connection",
]

__version__ = "0.1.0"
