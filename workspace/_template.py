import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo
    from stdf_platform.analysis import AnalysisSession

    # 引数なし = config.yaml (または環境変数 STDF_CONFIG) の storage.data_dir を読む。
    # for_notebook() は DuckDB の既定接続(mo.sql が engine 無しで使う接続)にビューと
    # 資源制限(config.yaml の notebook: 節)を掛けるので、SQL セルでも *_final を読める。
    s = AnalysisSession.for_notebook()
    return mo, s


@app.cell
def _(mo):
    mo.md("""
    # stdf 解析ノートブック

    **このファイルは直接編集しない。** 「名前を付けて保存」で
    `workspace/<自分の名前>/<題材>.py` にコピーしてから使う。
    **自分のフォルダ以外のノートブックを編集しない。**
    クエリはこのノートブック内で管理する。
    """)
    return


@app.cell
def _(mo, s):
    lots = s.lots()
    # CP/FT 両方に同じロット ID があり得るので重複を除く。
    lot_ids = lots["lot_id"].drop_duplicates().tolist()
    lot_picker = mo.ui.dropdown(
        options=lot_ids,
        value=lot_ids[0] if lot_ids else None,
        label="ロット",
    )
    lot_picker
    return (lot_picker,)


@app.cell
def _(lot_picker, mo, s):
    mo.stop(lot_picker.value is None, mo.md("ロットを選んでください"))
    # 値は f-string で埋め込まず、プレースホルダーとリストで渡す。
    s.q(
        """
        SELECT sub_process, test_num, test_name,
               COUNT(*) AS total,
               SUM(CASE WHEN passed = 'F' THEN 1 ELSE 0 END) AS fail_cnt,
               ROUND(100.0 * SUM(CASE WHEN passed = 'F' THEN 1 ELSE 0 END) / COUNT(*), 2) AS fail_pct
        FROM test_data_final
        WHERE lot_id = ? AND passed IS NOT NULL
        GROUP BY sub_process, test_num, test_name
        HAVING SUM(CASE WHEN passed = 'F' THEN 1 ELSE 0 END) > 0
        ORDER BY fail_pct DESC
        """,
        [lot_picker.value],
    )
    return


@app.cell
def _(lot_picker, mo, s):
    mo.stop(lot_picker.value is None)
    s.q(
        """
        SELECT product, test_category, sub_process, wafer_id,
               probed, unprobed, total, good, yield_pct
        FROM wafer_yield_final
        WHERE lot_id = ?
        ORDER BY test_category, sub_process, wafer_id
        """,
        [lot_picker.value],
    )
    return


@app.cell
def _(mo):
    # SQL セル: engine を指定しなくても、for_notebook() が載せたビュー(lots / *_final
    # など、retest 解決済み)を読める。
    mo.sql(
        """
        SELECT lot_id, product, test_category, sub_process, start_time
        FROM lots
        ORDER BY start_time DESC
        LIMIT 10
        """
    )
    return


if __name__ == "__main__":
    app.run()
