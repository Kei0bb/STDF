"""AnalysisSession: a read-only DuckDB session with the canonical views registered.

One object owns the :memory: connection, resolves the data dir via Config
(STDF_CONFIG-aware), registers the canonical views (setup_views), and exposes
small helpers (q/lots). Analysis modules take a session as their first arg and
read session.conn. Parquet is the source of truth; this layer never writes.
marimo notebooks use `for_notebook()` and either `mo.sql()` or `q()`.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pandas as pd

from ..config import Config
from ..mounts import setup_views


class AnalysisSession:
    def __init__(self, data_dir: Path | None = None, config: Config | None = None,
                 conn: duckdb.DuckDBPyConnection | None = None) -> None:
        # `config`, when given, is the caller's already-resolved Config (e.g.
        # the CLI's ctx.obj["config"], built from -c/--env) and is used as-is
        # — none of the Config.load()/fallback resolution below runs. This is
        # what lets a store's gross_die_map reach this session's `gross_die`
        # table as the caller intended, instead of this session silently
        # re-resolving its own Config.load() and picking up a different
        # (often empty) gross_die_map.
        if config is None:
            config = Config.load()
            # workspace/ (marimo notebooks, etc.) is not the repo root, so a
            # bare Config.load() above
            # resolves against the wrong cwd and silently defaults to
            # ./var/data. Fall back to the repo-root config.yaml only when the
            # caller passed no data_dir, AND no STDF_CONFIG env var is set
            # (Config.load()'s own resolution order is explicit arg ->
            # STDF_CONFIG -> cwd config.yaml; this fallback must not override
            # an STDF_CONFIG resolution — see config.py:142), AND cwd has no
            # config.yaml of its own. Any of data_dir passed explicitly,
            # STDF_CONFIG set, or a cwd config.yaml existing keeps the
            # behavior above unchanged.
            if (data_dir is None and not os.environ.get("STDF_CONFIG")
                    and not Path("config.yaml").exists()):
                repo_cfg = Path(__file__).resolve().parents[3] / "config.yaml"
                if repo_cfg.exists():
                    config = Config.load(repo_cfg)
        if data_dir is None:
            data_dir = config.storage.data_dir
        self.config = config
        self.data_dir = Path(data_dir)
        # conn は for_notebook 用(既定接続を載せる)。通常は私的な :memory: 接続。
        self.conn = conn if conn is not None else duckdb.connect(":memory:")
        self.registered = setup_views(self.conn, self.data_dir, config.gross_die_map)
    @classmethod
    def for_notebook(cls, data_dir: Path | None = None, config: Config | None = None,
                     conn: duckdb.DuckDBPyConnection | None = None) -> "AnalysisSession":
        """共有 marimo サーバのカーネル用セッション。

        `mo.sql(...)` は engine を指定しないと DuckDB の既定接続(`duckdb.sql`)を
        使う。そこにはビューも memory_limit も無く、生の read_parquet は retest
        未解決の行を読んでしまう。そこでセッションを既定接続の上に作り、ビュー登録と
        資源制限(config の `notebook:` 節)を同じ接続に掛ける — SQL セルも
        `s.q()` も、同じ制限付きビューを見る。1カーネル = 1セッション前提。
        """
        s = cls(data_dir=data_dir, config=config,
                conn=conn if conn is not None else duckdb.default_connection())
        nb = s.config.notebook
        s.conn.execute("SET memory_limit = ?", [nb.memory_limit])
        s.conn.execute("SET threads = ?", [nb.threads])
        nb.temp_directory.mkdir(parents=True, exist_ok=True)
        s.conn.execute("SET temp_directory = ?", [str(nb.temp_directory)])
        return s

    def q(self, sql: str, params: list | None = None) -> pd.DataFrame:
        """Run raw SQL (bound params) and return a DataFrame. Escape hatch."""
        return self.conn.execute(sql, params or []).fetchdf()

    def lots(self, product: str | None = None,
             test_category: str | None = None) -> pd.DataFrame:
        """MIR-derived lot list (latest row per lot), optionally filtered."""
        where, params = [], []
        if product is not None:
            where.append("product = ?")
            params.append(product)
        if test_category is not None:
            where.append("test_category = ?")
            params.append(test_category)
        clause = (" WHERE " + " AND ".join(where)) if where else ""
        return self.conn.execute(
            f"""
            SELECT lot_id, product, test_category, sub_process,
                   part_type, job_name, job_rev, tester_type, operator,
                   start_time, finish_time
            FROM (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY product, test_category, lot_id, sub_process
                    ORDER BY start_time DESC) AS rn
                FROM lots{clause}
            ) WHERE rn = 1
            ORDER BY start_time DESC, lot_id
            """,
            params,
        ).fetchdf()

    def runs(self, lot_id: str | None = None, product: str | None = None,
              test_category: str | None = None) -> pd.DataFrame:
        """Per-run MIR rows from `runs` (one row per file x wafer identity).

        Unlike `lots()` (one row per lot, latest run's values collapsed via
        ROW_NUMBER), this returns every run verbatim — no dedup — since the
        whole point is inspecting a lot's wafer/retest-level test program
        history (job_mixed detection).
        """
        where, params = [], []
        if lot_id is not None:
            where.append("lot_id = ?")
            params.append(lot_id)
        if product is not None:
            where.append("product = ?")
            params.append(product)
        if test_category is not None:
            where.append("test_category = ?")
            params.append(test_category)
        clause = (" WHERE " + " AND ".join(where)) if where else ""
        return self.conn.execute(
            f"""
            SELECT lot_id, wafer_id, product, test_category, sub_process,
                   retest_num, part_type, job_name, job_rev,
                   start_time, finish_time, tester_type, operator,
                   node_name, handler_type, handler_id,
                   probe_card_type, probe_card_id,
                   loadboard_type, loadboard_id,
                   socket_type, socket_id,
                   test_rev, source_file
            FROM runs{clause}
            ORDER BY start_time, lot_id, wafer_id, retest_num
            """,
            params,
        ).fetchdf()

    def lot_summary(self, lot_id: str | None = None) -> pd.DataFrame:
        """Yield summary per (product, test_category, sub_process, lot), gross-die
        aware. Sub-processes of one lot (CP1/CP2, FT1/FT2) are separate rows."""
        where = "WHERE l.lot_id = ?" if lot_id else ""
        params = [lot_id] if lot_id else []
        return self.conn.execute(f"""
            SELECT l.lot_id, l.product, l.test_category, l.sub_process, l.part_type,
                   l.job_name, l.job_rev, l.job_variant_count, l.job_mixed,
                   MAX(p.wafer_count) AS wafer_count,
                   MAX(p.total_parts) AS total_parts,
                   MAX(p.good_parts)  AS good_parts,
                   MAX(p.yield_pct)   AS yield_pct
            FROM lots l
            LEFT JOIN (
                SELECT product, test_category, sub_process, lot_id,
                       COUNT(*) FILTER (WHERE wafer_id <> '') AS wafer_count,
                       SUM(total) AS total_parts, SUM(good) AS good_parts,
                       ROUND(100.0 * SUM(good) / NULLIF(SUM(total), 0), 2) AS yield_pct
                FROM wafer_yield_final GROUP BY ALL
            ) p ON  l.product       = p.product
               AND l.test_category = p.test_category
               AND l.sub_process   IS NOT DISTINCT FROM p.sub_process
               AND l.lot_id        = p.lot_id
            {where}
            GROUP BY ALL
            ORDER BY l.product, l.test_category, l.sub_process, l.lot_id
        """, params).fetchdf()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "AnalysisSession":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
