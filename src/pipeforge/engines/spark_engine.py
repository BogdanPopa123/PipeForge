"""Apache Spark engine: the same pipeline definitions, executed on a cluster.

    pf run pipeline.yml --engine spark
    engine_options: {master: "spark://spark-master:7077", conf: {spark.executor.memory: 2g}}

Only the DataFrame / SQL API is used (no Python UDFs), so executors need no Python packages.
"""
from __future__ import annotations

import os
import re
import uuid
from typing import Any, Optional

from ..errors import ConfigError, StepError
from ..utils import is_remote, rmtree
from .base import Engine

_OPT_MAP = {"delim": "sep", "delimiter": "sep"}


class SparkEngine(Engine):
    name = "spark"

    def __init__(self, options: Optional[dict] = None):
        try:
            from pyspark.sql import SparkSession
        except ImportError as e:  # pragma: no cover
            raise ConfigError("The spark engine needs: pip install 'pipeforge[spark]' and Java 17/21 "
                              "(or use the Docker stack: docker compose run --rm pipeforge pf run ... --engine spark)") from e
        options = options or {}
        master = options.get("master") or os.environ.get("SPARK_MASTER", "local[*]")
        conf = {"spark.sql.session.timeZone": "UTC", "spark.ui.showConsoleProgress": "false",
                "spark.sql.shuffle.partitions": "8" if master.startswith("local") else "64",
                "spark.sql.ansi.enabled": "false", "spark.sql.adaptive.enabled": "true",
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.sources.partitionOverwriteMode": "dynamic"}
        conf.update({k: str(v) for k, v in (options.get("conf") or {}).items()})
        builder = SparkSession.builder.appName(options.get("app_name", "pipeforge")).master(master)
        for k, v in conf.items():
            builder = builder.config(k, v)
        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel(options.get("log_level", "ERROR"))

    # ---- dialect ---------------------------------------------------------
    def q(self, ident: str) -> str:
        return "`" + ident.replace("`", "``") + "`"

    def regex_match(self, col: str, pattern: str) -> str:
        return f"CAST({col} AS STRING) RLIKE r'{pattern}'"

    def hash_expr(self, col: str) -> str:
        return f"sha2(CAST({col} AS STRING), 256)"

    def epoch_expr(self, col: str) -> str:
        return f"unix_timestamp(CAST({col} AS TIMESTAMP))"

    # ---- relations -------------------------------------------------------
    def _publish(self, name: str, df, view: bool = False) -> None:
        if not view:
            df = df.cache()          # steps are consumed several times (checks, count, write, children)
        df.createOrReplaceTempView(name)

    def register(self, name: str, data: Any) -> None:
        import pandas as pd
        if isinstance(data, pd.DataFrame):      # Arrow-backed pandas strings are not understood by Spark 3.5
            data = data.copy()
            for c in data.columns:
                if pd.api.types.is_string_dtype(data[c]) and data[c].dtype != object:
                    data[c] = data[c].astype(object).where(data[c].notna(), None)
        self._publish(name, self.spark.createDataFrame(data))

    @staticmethod
    def _pandas(df):
        """toPandas with DECIMAL columns as float (numpy / sklearn / sqlite cannot use Decimal objects)."""
        from pyspark.sql import functions as F
        from pyspark.sql.types import DecimalType
        for f in df.schema.fields:
            if isinstance(f.dataType, DecimalType):
                df = df.withColumn(f.name, F.col(f.name).cast("double"))
        return df.toPandas()

    def sql(self, name: str, query: str, view: bool = False) -> None:
        self._publish(name, self.spark.sql(query.strip().rstrip(";")), view)

    def read_files(self, name, fmt, path, options=None, view=False):
        opts = {_OPT_MAP.get(k, k): v for k, v in (options or {}).items()}
        reader = self.spark.read
        if fmt == "csv":
            opts.setdefault("header", True)
            opts.setdefault("inferSchema", True)
        elif fmt == "parquet":
            opts.setdefault("mergeSchema", True)
        elif fmt != "json":
            raise StepError(f"Unsupported file format '{fmt}'")
        try:
            df = reader.options(**opts).format(fmt).load(path)
        except Exception as e:  # noqa: BLE001
            raise StepError(f"Cannot read {fmt} from {path}: {str(e)[:300]}") from e
        self._publish(name, df, view)

    def write_files(self, name, fmt, path, mode="overwrite", partition_by=None):
        df = self.spark.table(name)
        local_swap = mode == "overwrite" and not is_remote(path)
        target = f"{path}.__tmp_{uuid.uuid4().hex[:6]}" if local_swap else path
        writer = df.write.mode("overwrite" if local_swap else mode).format(fmt)
        if fmt == "csv":
            writer = writer.option("header", True)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(target)
        if local_swap:      # the source of `name` may be the very files we replace -> write aside, then swap
            rmtree(path)
            os.replace(target, path)

    # ---- databases -------------------------------------------------------
    @staticmethod
    def _jdbc(connection: str) -> tuple[str, dict]:
        m = re.match(r"^(postgres(?:ql)?|mysql)://(?:([^:@/]+)(?::([^@/]*))?@)?([^/]+)/(.+)$", connection)
        if not m:
            raise StepError(f"Spark engine supports postgres:// and mysql:// URLs, got '{connection}'")
        kind, user, pwd, host, db = m.groups()
        kind = "postgresql" if kind.startswith("postgres") else "mysql"
        driver = "org.postgresql.Driver" if kind == "postgresql" else "com.mysql.cj.jdbc.Driver"
        props = {"driver": driver, **({"user": user} if user else {}), **({"password": pwd} if pwd else {})}
        return f"jdbc:{kind}://{host}/{db}", props

    def read_database(self, name, connection, table=None, query=None):
        url, props = self._jdbc(connection)
        src = f"({query.replace('src.', '')}) q" if query else table
        self._publish(name, self.spark.read.jdbc(url, src, properties=props))

    def write_database(self, name, connection, table, mode="overwrite"):
        if connection.startswith(("postgres", "mysql")):
            url, props = self._jdbc(connection)
            self.spark.table(name).write.jdbc(url, table, mode=mode, properties=props)
            return
        import sqlite3   # file targets (SQLite): gold tables are small, go through the driver
        path = connection[len("sqlite:///"):] if connection.startswith("sqlite:///") else connection
        with sqlite3.connect(path) as con:
            self._pandas(self.spark.table(name)).to_sql(table, con, index=False, if_exists="replace" if mode == "overwrite" else "append")

    # ---- inspection ------------------------------------------------------
    def query(self, sql: str) -> list[dict]:
        return [r.asDict(recursive=True) for r in self.spark.sql(sql).collect()]

    def to_pandas(self, name_or_sql: str, limit: Optional[int] = None):
        df = self.spark.sql(name_or_sql) if " " in name_or_sql.strip() else self.spark.table(name_or_sql)
        return self._pandas(df.limit(int(limit)) if limit else df)

    def columns(self, name: str) -> list[tuple[str, str]]:
        return [(f.name, f.dataType.simpleString().upper()) for f in self.spark.table(name).schema.fields]

    def exists(self, name: str) -> bool:
        return self.spark.catalog.tableExists(name)

    def drop(self, name: str) -> None:
        if self.exists(name):
            try:
                self.spark.table(name).unpersist()
            except Exception:  # noqa: BLE001
                pass
            self.spark.catalog.dropTempView(name)

    def close(self) -> None:
        self.spark.stop()
