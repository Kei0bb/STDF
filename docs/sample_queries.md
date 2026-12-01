# サンプル SQL クエリ集

`schema.md` で定義された Parquet テーブル（`runs` / `parts` / `test_data`）と、そこから
派生するビュー（`lots` / `parts_final` / `test_data_final` / `wafer_yield_final`）を
DuckDB 経由で検索する際のリファレンスです。

> [!TIP]
> **まず名前付きクエリを見てください（`s.queries()`）。** 定番の集計（ロット別歩留まり、
> Fail ランキング、Cp/Cpk、bin パレート、bin×Fail テストの紐付け）は名前付きクエリとして
> `sql/` にあり、`s.run("fail_ranking", lot="...")` で引けます。
> 以下の生ビュー向けクエリの多くは、それらの単純な呼び出しに置き換えられます:
>
> | 名前付きクエリ | 相当する本ドキュメントの節 |
> |---|---|
> | `01_lots/lot_yield` | 2-3（ロット歩留りサマリ） |
> | `03_test/fail_ranking` | 5-3（テスト項目ごとの Fail 率ワーストランキング） |
> | `03_test/cpk` | 8-1（ロット単位の Cp / Cpk） |
> | `04_bin/bin_pareto` | 4-3（ソフトビン・パレート） |
> | `04_bin/bin_fail_tests` | 7-3（Fail ビンとテスト項目の紐付け、簡易版） |
>
> 名前付きクエリに無い切り口（ゾーン分析、外れ値検出、TP混在検出、Cpk スペック検討 等）は
> 引き続き以下の生ビュークエリを使ってください。2回使った SQL はリポジトリ直下の
> `sql/` へ昇格させるのが推奨ワークフローです
> （`sql/README.md` と `workspace/README.md`）。

> [!IMPORTANT]
> **名前付きクエリに無い解析は原則 `*_final` ビューを使ってください。**
> 生テーブル（`parts` / `test_data`）はリテストの**全試行**を含むため、そのまま
> 集計すると二重計上になります。`parts_final` / `test_data_final` は
> 「ダイ/パッケージごとに最新の測定のみ」へ重複排除済みです。
> `runs.part_count` / `good_count`（WRR 値）は報告値（リテストは部分母集団・
> FT には NULL）なので、**歩留りは `wafer_yield_final`（`parts_final` 由来）で見ます**。
>
> **sub_process を混ぜない**: 同じロットの CP1 / CP2（FT1 / FT2）は別の測定です。
> `lots` は `(product, test_category, sub_process, lot_id)` ごとに 1 行なので、
> `lot_id` だけで `parts_final` 等と結合すると他の sub_process の行が重複して混ざります。
> ロット単位の結合・集計では `product` / `test_category` / `sub_process` もキーに含めてください。
>
> **`parts_final` / `test_data_final` の行セマンティクスに注意**: 重複排除は ingest 時点で
> 付与される `retest_flag`（`storage.py`）によるもので、どちらも
> `WHERE retest_flag = 0` の単純フィルタです（ウィンドウ関数は使いません）。
> `test_data_final` では **(die, test,
> pin) につき複数行が残ることがあります**（例: OTP ダンプの 1 test_num に対する
> 512 個のループ計測）。反復回を区別するには `exec_seq`（run 内 0 始まり出現順）
> を使い、1 テストにつき 1 値が欲しい場合は `exec_seq` で絞るか集約してください。
>
> **`passed` / `result` / limit の NULL**: STDF のフラグで「未実行」「合否無効」の行は
> `passed` が NULL、「値無効」は `result` が NULL、「limit なし/無効」は `lo_limit` / `hi_limit`
> が NULL です（生のフラグは `test_data.test_flg` / `parts.part_flg`）。Fail 率は
> `passed IS NOT NULL` を母数に、Cpk は `result IS NOT NULL` の行で計算してください。

## 実行方法

### VS Code で対話的に実行（推奨）

**`workspace/query.py`** を VS Code で開き、各セル (`# %%`) を Shift+Enter で実行します。
[Python 拡張](https://marketplace.visualstudio.com/items?itemName=ms-python.python) + Jupyter サポートが必要です。
`workspace/query.py` は gitignore された個人スクラッチです — 初回やリポジトリ更新後は
`cp workspace/query.py.example workspace/query.py` でテンプレートから最新化してください。

```
# セットアップセルを実行後、LOT_ID を書き換えて各セルを実行
LOT_ID = "E6A773.00"
```

`q(sql, params=None)` は DuckDB へ SQL をそのまま流して DataFrame を返す薄いラッパーです
（`AnalysisSession.q()`、プレースホルダ `?` に `params` をバインド可能）。ファイル出力は
`to_csv(sql, output="output.csv")`（DuckDB `COPY`、メモリに載せない）。

> [!TIP]
> **`*_final` は遅くありません**：ingest 時に付与される `retest_flag`
> による単純フィルタなので、`test_name LIKE` などロット絞り込みクエリも通常の
> Parquet スキャンと同じ速さです。
>
> **`parts_final` も同じ `retest_flag = 0` のフィルタ**です。同じロットへ繰り返しクエリするなら
> `use_lot()` / `use_all()`（`workspace/query.py` のセル）で `*_final` を
> メモリ上に materialize できます。同じ生ビュークエリを繰り返し使うなら
> `sql/` への昇格を検討してください（`sql/README.md`）。

### CLI から直接実行

```bash
# DuckDB シェル（対話モード）
stdf db shell

# 1 クエリを実行して表示
stdf db query "SELECT lot_id, product FROM lots ORDER BY start_time DESC LIMIT 10"
```

### Python スクリプトから（`*_final` ビューの定義込み）

`stdf db` / `workspace/query.py` / `AnalysisSession` は `mounts.py` の
`setup_views(conn, data_dir, gross_die_map)` を呼んで `*_final` ビューを
自動登録します。素の DuckDB から使う場合はそれを直接呼ぶのが最も確実です
（`lots` は `data/lots/` という Parquet ではなく `runs` から集約した VIEW なので、
下記のように手で再現するより本体の関数を使うほうが定義のズレが起きません）:

```python
import duckdb
from pathlib import Path
from stdf_platform.mounts import setup_views

con = duckdb.connect(":memory:")
setup_views(con, Path("data"))   # gross_die_map は config.yaml 由来（省略可）
```

手動で再現する場合は、Parquet 実体を持つ 3 テーブル（`lots` は含まない）を glob 登録し、
`lots` は `runs` から集約した VIEW として作ります（`setup_views()` は旧ファイルに無い列を
NULL で補うアームも付けます。必要なら本体の関数を使ってください）:

```python
import duckdb
con = duckdb.connect(":memory:")

for t in ["runs", "parts", "test_data"]:
    # union_by_name fills columns missing from older files with NULL instead of
    # erroring on schema mismatch.
    con.execute(f"""
        CREATE OR REPLACE VIEW {t} AS
        SELECT * FROM read_parquet('data/{t}/**/*.parquet',
                                   hive_partitioning=true, union_by_name=true)
    """)

# lots is NOT its own Parquet table — it's a VIEW aggregated from runs (one
# row per STDF file x wafer identity) to one row per lot. See mounts.py.
con.execute("""
    CREATE OR REPLACE VIEW lots AS
    SELECT lot_id, product, test_category, sub_process,
           arg_max(part_type,   start_time) AS part_type,
           arg_max(job_name,    start_time) AS job_name,
           arg_max(job_rev,     start_time) AS job_rev,
           MIN(start_time)  AS start_time,
           MAX(finish_time) AS finish_time,
           arg_max(tester_type, start_time) AS tester_type,
           arg_max(operator,    start_time) AS operator,
           COUNT(DISTINCT (job_name, job_rev))     AS job_variant_count,
           COUNT(DISTINCT (job_name, job_rev)) > 1 AS job_mixed
    FROM runs
    GROUP BY lot_id, product, test_category, sub_process
""")

# ダイ identity: ingest 時に storage が解決して die_key 列に書く（CP=ダイ座標 /
# FT=eFuse の chip_key。eFuse を読む前に落ちたものはバーコードで同じパッケージの
# eFuse につなぐ）。die_key が NULL の行（再計算前）だけ mounts.die_key_expr() で補う。
from stdf_platform.mounts import die_key_expr

# retest_flag は ingest 時に storage.py が書く（0 = そのダイの最新の測定）。
# ウィンドウ関数ではなく単純な述語なので Parquet スキャンまで押し込まれる。
# retest_flag IS NULL（フラグ導入前のファイル）は除外される: wipe + 再 ingest が必要。
con.execute(f"""
    CREATE OR REPLACE VIEW parts_final AS
    SELECT * REPLACE (COALESCE(die_key, {die_key_expr()}) AS die_key)
    FROM parts WHERE retest_flag = 0
""")
con.execute(f"""
    CREATE OR REPLACE VIEW test_data_final AS
    SELECT * REPLACE (COALESCE(die_key, {die_key_expr()}) AS die_key)
    FROM test_data WHERE retest_flag = 0
""")
# wafer_yield_final（gross die 込みの歩留り）は mounts.setup_views() だけが作る。
# CHIP ID は parts の c0_* / c1_* / chip_status 列で、別ビューは無い。
```

---

> [!TIP]
> パーティション列（`product`, `test_category`, `sub_process`, `lot_id`,
> `wafer_id`, `retest`）で絞ると高速です。

---

## 1. テストプログラム Check Out

### 1-1. テストプログラム名・リビジョン一覧

```sql
SELECT DISTINCT product, sub_process, job_name, job_rev
FROM lots
ORDER BY product, sub_process, job_name, job_rev;
```

### 1-2. 特定プログラムの最新リビジョンを確認

```sql
SELECT product, sub_process, job_name, job_rev,
       MAX(start_time) AS last_used
FROM lots
GROUP BY product, sub_process, job_name, job_rev
ORDER BY last_used DESC;
```

### 1-3. 特定ロットのテストプログラム情報

```sql
SELECT lot_id, product, sub_process, job_name, job_rev,
       tester_type, operator, start_time, finish_time
FROM lots
WHERE lot_id = 'YOUR_LOT_ID';
```

### 1-4. 特定ロットのテストプログラムと全データ一括取得

ロット → ダイ（最新リテスト）→ 測定値を 1 クエリで取得します。`parts_final` /
`test_data_final` を使うのでリテストは最新のみ。

```sql
SELECT
    l.lot_id, l.product, l.sub_process, l.job_name, l.job_rev,
    l.tester_type, l.operator,
    -- ダイ情報（最新リテスト）
    p.part_id, p.wafer_id, p.die_key,
    p.x_coord, p.y_coord, p.hard_bin, p.soft_bin,
    p.passed AS die_passed, p.retest_num,
    -- テスト測定値（最新リテスト）
    td.test_num, td.test_name, td.rec_type,
    td.result, td.lo_limit, td.hi_limit, td.units,
    td.passed AS test_passed
FROM lots l
JOIN parts_final p      ON  l.product = p.product AND l.test_category = p.test_category
                        AND l.sub_process = p.sub_process AND l.lot_id = p.lot_id
-- part_id はファイル内連番で部分リテスト時に別ダイへ振り直される。die_key で結合する
-- （sub_process もキーに含める: CP1 と CP2 のダイを混ぜない）
JOIN test_data_final td ON  p.product = td.product AND p.test_category = td.test_category
                        AND p.sub_process = td.sub_process AND p.lot_id = td.lot_id
                        AND p.wafer_id = td.wafer_id AND p.die_key = td.die_key
WHERE l.lot_id = 'YOUR_LOT_ID'
ORDER BY l.sub_process, p.wafer_id, p.part_id, td.test_num;
```

> [!TIP]
> 行数が多い場合は `COPY (...) TO 'output.csv' (HEADER)` で CSV 出力するか、
> `WHERE p.wafer_id = '...'` を追加して絞ると扱いやすくなります。

### 1-5. TP 混在検出（wafer / FT lot run 単位の job_name / job_rev 一覧）

`lots.job_name` / `job_rev` は lot 内**最新 run** の値しか持たないため、lot 内で
テストプログラムが変わった（TP 混在）ケースは `lots` だけでは分かりません。
per-run（CP は wafer 単位、FT は FT lot run 単位）の MIR を保持する `runs` を
直接引くと、どの wafer / run がどちらの版かまで一覧できます。

```sql
SELECT lot_id, wafer_id, retest_num, job_name, job_rev, start_time
FROM runs
WHERE lot_id = 'YOUR_LOT_ID'
ORDER BY wafer_id, retest_num;
```

`job_mixed` で混在している lot だけをまず絞り込みたい場合は `lots` 側から入ります。

```sql
SELECT lot_id, product, sub_process, job_variant_count, job_name, job_rev
FROM lots
WHERE job_mixed
ORDER BY job_variant_count DESC, lot_id;
```

> `job_mixed` = `true` の lot に対して 1 つ目のクエリを実行すると、`job_name` /
> `job_rev` が wafer / run ごとにどう分布しているかが分かります
> （例:「wafer 1-12 が RevA、13-25 が RevB」）。TP の判定キーは
> `job_name` + `job_rev`（MIR 由来）のみで、ファイル名由来の `test_rev` は
> 判定に使いません。

---

## 2. ロット検索

### 2-1. 製品 × 工程でロット一覧

```sql
SELECT lot_id, product, sub_process, start_time, finish_time, job_name, job_rev
FROM lots
WHERE product = 'YOUR_PRODUCT' AND sub_process = 'CP1'
ORDER BY start_time DESC;
```

### 2-2. 期間指定でロット検索

```sql
SELECT *
FROM lots
WHERE start_time >= TIMESTAMP '2025-01-01'
  AND start_time <  TIMESTAMP '2025-02-01'
ORDER BY start_time;
```

### 2-3. ロット歩留りサマリ（CP / FT 両対応・retest 反映）

`parts_final` から算出するので、CP も FT も同じクエリで正しい最終歩留りが出ます。
CP1 / CP2 は別行です（`lots` との結合に `sub_process` を含める）。gross die を適用した
歩留りが欲しいときは `wafer_yield_final`（または名前付きクエリ `lot_yield`）を使います。

```sql
SELECT
    l.lot_id, l.product, l.test_category, l.sub_process, l.job_name,
    COUNT(*)                                              AS dies,
    SUM(CASE WHEN p.passed THEN 1 ELSE 0 END)             AS good,
    ROUND(100.0 * SUM(CASE WHEN p.passed THEN 1 ELSE 0 END)
          / NULLIF(COUNT(*), 0), 2)                       AS yield_pct
FROM lots l
JOIN parts_final p
  ON  p.product = l.product AND p.test_category = l.test_category
  AND p.sub_process = l.sub_process AND p.lot_id = l.lot_id
GROUP BY l.lot_id, l.product, l.test_category, l.sub_process, l.job_name
ORDER BY l.product, l.test_category, yield_pct;
```

---

## 3. ウェーハ / 歩留り（CP）

### 3-1. ロット内ウェーハ別歩留り（retest 反映 / parts_final 由来）

```sql
SELECT
    sub_process, wafer_id,
    COUNT(*)                                             AS dies,
    SUM(CASE WHEN passed THEN 1 ELSE 0 END)              AS good,
    ROUND(100.0 * SUM(CASE WHEN passed THEN 1 ELSE 0 END)
          / NULLIF(COUNT(*), 0), 2)                      AS yield_pct
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID'
GROUP BY sub_process, wafer_id
ORDER BY yield_pct;
```

### 3-2. 歩留り低下ウェーハの抽出（90% 未満）

```sql
SELECT sub_process, wafer_id, COUNT(*) AS dies,
       SUM(CASE WHEN passed THEN 1 ELSE 0 END) AS good,
       ROUND(100.0 * SUM(CASE WHEN passed THEN 1 ELSE 0 END)
             / NULLIF(COUNT(*), 0), 2) AS yield_pct
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID'
GROUP BY sub_process, wafer_id
HAVING ROUND(100.0 * SUM(CASE WHEN passed THEN 1 ELSE 0 END)
             / NULLIF(COUNT(*), 0), 2) < 90
ORDER BY yield_pct;
```

### 3-3. WRR 報告値 vs 実測（parts）歩留りの突合

`runs` の WRR 列（テスタ報告の `part_count` / `good_count`。CP のみ）と `parts_final` の
歩留りが食い違う＝リテストや欠損の兆候。WRR 値は run（ファイル）ごとの報告で、リテストは
部分母集団なので、最新 run（`retest_num` 最大）を取って比べます。

```sql
SELECT
    w.sub_process, w.wafer_id,
    w.good_count                                  AS wrr_good,
    w.part_count                                  AS wrr_total,
    p.good                                        AS parts_good,
    p.dies                                        AS parts_total,
    ROUND(100.0 * w.good_count / NULLIF(w.part_count, 0), 2) AS wrr_yield,
    ROUND(100.0 * p.good / NULLIF(p.dies, 0), 2)            AS parts_yield
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY product, test_category, sub_process, lot_id, wafer_id
        ORDER BY retest_num DESC) AS rn
    FROM runs WHERE lot_id = 'YOUR_LOT_ID' AND wafer_id <> ''
) w
JOIN (
    SELECT sub_process, wafer_id, COUNT(*) AS dies,
           SUM(CASE WHEN passed THEN 1 ELSE 0 END) AS good
    FROM parts_final WHERE lot_id = 'YOUR_LOT_ID'
    GROUP BY sub_process, wafer_id
) p ON w.sub_process = p.sub_process AND w.wafer_id = p.wafer_id
WHERE w.rn = 1
ORDER BY ABS(wrr_yield - parts_yield) DESC;
```

### 3-4. ウェーハマップ（die 座標 × bin）

ヒートマップ／ウェーハマップ描画用の素データ。

```sql
SELECT x_coord, y_coord, hard_bin, soft_bin, passed
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND wafer_id = 'YOUR_WAFER_ID'
ORDER BY y_coord, x_coord;
```

### 3-5. ウェーハ中心 vs エッジの歩留り（ゾーン分析）

エッジ不良の傾向を見る。半径はウェーハ座標系に合わせて調整。

```sql
WITH d AS (
    SELECT *,
           SQRT(POWER(x_coord, 2) + POWER(y_coord, 2)) AS r
    FROM parts_final
    WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND wafer_id = 'YOUR_WAFER_ID'
)
SELECT
    CASE WHEN r <= 50 THEN '1_center'
         WHEN r <= 90 THEN '2_middle'
         ELSE '3_edge' END                          AS zone,
    COUNT(*)                                         AS dies,
    SUM(CASE WHEN passed THEN 1 ELSE 0 END)          AS good,
    ROUND(100.0 * SUM(CASE WHEN passed THEN 1 ELSE 0 END)
          / NULLIF(COUNT(*), 0), 2)                  AS yield_pct
FROM d
GROUP BY zone
ORDER BY zone;
```

---

## 4. ダイ / ビン分析

### 4-1. ウェーハ内の Fail ダイ一覧

```sql
SELECT part_id, x_coord, y_coord, hard_bin, soft_bin, test_count, test_time
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND wafer_id = 'YOUR_WAFER_ID' AND passed = FALSE
ORDER BY hard_bin, soft_bin;
```

### 4-2. ビン分布（ウェーハ単位）

```sql
SELECT hard_bin, soft_bin,
       COUNT(*)                                          AS die_count,
       ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND wafer_id = 'YOUR_WAFER_ID'
GROUP BY hard_bin, soft_bin
ORDER BY hard_bin, soft_bin;
```

### 4-3. ソフトビン・パレート（累積 % 付き）

不良ビンの寄与度を上位から。歩留り改善の優先順位付けに。

```sql
SELECT
    soft_bin,
    COUNT(*)                                                  AS die_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)        AS pct,
    ROUND(100.0 * SUM(COUNT(*)) OVER (ORDER BY COUNT(*) DESC)
          / SUM(COUNT(*)) OVER (), 2)                         AS cumulative_pct
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND passed = FALSE
GROUP BY soft_bin
ORDER BY die_count DESC;
```

### 4-4. 隣接 Fail のクラスタ検出（同一座標近傍の連続不良）

Fail die の上下左右いずれかに別の Fail がある＝クラスタ不良の候補。

```sql
WITH f AS (
    SELECT x_coord, y_coord
    FROM parts_final
    WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND wafer_id = 'YOUR_WAFER_ID'
      AND passed = FALSE
)
SELECT a.x_coord, a.y_coord,
       COUNT(b.x_coord) AS fail_neighbors
FROM f a
JOIN f b
  ON ABS(a.x_coord - b.x_coord) + ABS(a.y_coord - b.y_coord) = 1
GROUP BY a.x_coord, a.y_coord
ORDER BY fail_neighbors DESC, a.y_coord, a.x_coord;
```

---

## 5. パラメトリック測定（test_data）

> [!NOTE]
> `test_data_final` は最新 run の全行を保持します。ループ計測（例: 1 test_num
> の下に複数回書かれる OTP ワード）がある場合、同じ `(die, test_num, pin_num)`
> に複数行が残ります。反復回を区別したいときは `exec_seq`（run 内 0 始まり
> 出現順。OTP ワードインデックス等に対応）で `WHERE` するか、以下のサマリ系
> クエリのように `GROUP BY` / 集約関数で丸めてください。

### 5-1. 特定テスト項目の統計サマリ

```sql
SELECT
    test_num, test_name, units, lo_limit, hi_limit,
    COUNT(*)                  AS cnt,
    ROUND(AVG(result), 4)     AS avg_val,
    ROUND(STDDEV(result), 4)  AS stddev_val,
    ROUND(MIN(result), 4)     AS min_val,
    ROUND(MAX(result), 4)     AS max_val,
    ROUND(MEDIAN(result), 4)  AS median_val,
    ROUND(QUANTILE_CONT(result, 0.25), 4) AS q1,
    ROUND(QUANTILE_CONT(result, 0.75), 4) AS q3
FROM test_data_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND test_name = 'YOUR_TEST_NAME'
GROUP BY test_num, test_name, units, lo_limit, hi_limit;
```

### 5-2. 規格外（Fail）テストの抽出

```sql
SELECT part_id, x_coord, y_coord, test_num, test_name,
       result, lo_limit, hi_limit, units
FROM test_data_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND wafer_id = 'YOUR_WAFER_ID' AND passed = 'F'
ORDER BY test_num, part_id;
```

### 5-3. テスト項目ごとの Fail 率ワーストランキング

```sql
SELECT
    sub_process, test_num, test_name,
    COUNT(*)                                       AS total,
    SUM(CASE WHEN passed = 'F' THEN 1 ELSE 0 END)  AS fail_cnt,
    ROUND(SUM(CASE WHEN passed = 'F' THEN 1 ELSE 0 END)
          * 100.0 / COUNT(*), 2)                   AS fail_pct
FROM test_data_final
WHERE lot_id = 'YOUR_LOT_ID' AND passed IS NOT NULL
GROUP BY sub_process, test_num, test_name
HAVING SUM(CASE WHEN passed = 'F' THEN 1 ELSE 0 END) > 0
ORDER BY fail_pct DESC;
```

### 5-4. 特定ダイの全テスト結果

```sql
-- part_id はファイル内連番なので使わない。CP は座標、FT は die_key（parts_final で調べる）
SELECT test_num, test_name, rec_type, result, lo_limit, hi_limit, units, passed
FROM test_data_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS'
  AND wafer_id = 'YOUR_WAFER_ID' AND x_coord = 0 AND y_coord = 0   -- FT: AND die_key = '...'
ORDER BY test_num;
```

### 5-5. 規格マージン（限界に近いテスト＝歩留りリスク）

測定値が規格幅のどれだけ内側にあるか。`margin_pct` が小さいほど危険。

```sql
SELECT
    test_num, test_name, units, lo_limit, hi_limit,
    ROUND(AVG(result), 4)  AS mean,
    ROUND(100.0 * LEAST(AVG(result) - lo_limit, hi_limit - AVG(result))
          / NULLIF(hi_limit - lo_limit, 0), 2) AS margin_pct
FROM test_data_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS'
  AND lo_limit IS NOT NULL AND hi_limit IS NOT NULL
  AND rec_type IN ('PTR', 'MPR')
GROUP BY test_num, test_name, units, lo_limit, hi_limit
HAVING COUNT(*) > 1
ORDER BY margin_pct;
```

### 5-6. 外れ値検出（平均 ± 3σ を超えるダイ）

```sql
WITH stat AS (
    SELECT test_num, AVG(result) AS mu, STDDEV(result) AS sigma
    FROM test_data_final
    WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND test_name = 'YOUR_TEST_NAME'
    GROUP BY test_num
)
SELECT t.part_id, t.x_coord, t.y_coord, t.result,
       ROUND((t.result - s.mu) / NULLIF(s.sigma, 0), 2) AS z_score
FROM test_data_final t
JOIN stat s ON t.test_num = s.test_num
WHERE t.lot_id = 'YOUR_LOT_ID' AND t.sub_process = 'YOUR_SUB_PROCESS' AND t.test_name = 'YOUR_TEST_NAME'
  AND ABS(t.result - s.mu) > 3 * s.sigma
ORDER BY ABS(t.result - s.mu) DESC;
```

### 5-7. サイト間ばらつき（site-to-site）

`site_num`（parts 側）別にテスト平均を比較。テスター間差・ハンドラ差の検出。

```sql
SELECT
    p.site_num,
    td.test_name,
    COUNT(*)                 AS n,
    ROUND(AVG(td.result), 4) AS mean,
    ROUND(STDDEV(td.result), 4) AS sigma
FROM test_data_final td
-- part_id ではなく die_key（CP=座標 / FT=eFuse chip_key）で結合する。sub_process もキー
JOIN parts_final p ON td.product = p.product AND td.test_category = p.test_category
                  AND td.sub_process = p.sub_process AND td.lot_id = p.lot_id
                  AND td.wafer_id = p.wafer_id AND td.die_key = p.die_key
WHERE td.lot_id = 'YOUR_LOT_ID' AND td.sub_process = 'YOUR_SUB_PROCESS' AND td.test_name = 'YOUR_TEST_NAME'
GROUP BY p.site_num, td.test_name
ORDER BY p.site_num;
```

### 5-8. 2 テスト項目間の相関

```sql
WITH pivoted AS (
    SELECT wafer_id, die_key,
           MAX(CASE WHEN test_name = 'TEST_A' THEN result END) AS a,
           MAX(CASE WHEN test_name = 'TEST_B' THEN result END) AS b
    FROM test_data_final
    WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND test_name IN ('TEST_A', 'TEST_B')
    GROUP BY wafer_id, die_key
)
SELECT
    COUNT(*)                       AS n,
    ROUND(CORR(a, b), 4)           AS pearson_r,
    ROUND(REGR_SLOPE(b, a), 6)     AS slope,
    ROUND(REGR_INTERCEPT(b, a), 6) AS intercept
FROM pivoted
WHERE a IS NOT NULL AND b IS NOT NULL;
```

### 5-9. MPR ピン別の分布（マルチピン測定）

```sql
SELECT pin_num, pin_name, units,
       COUNT(*)                 AS n,
       ROUND(AVG(result), 4)    AS mean,
       ROUND(STDDEV(result), 4) AS sigma
FROM test_data_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND rec_type = 'MPR'
  AND test_name = 'YOUR_TEST_NAME'
GROUP BY pin_num, pin_name, units
ORDER BY pin_num;
```

---

## 6. リテスト分析

### 6-1. リテスト回数の分布（最終 retest_num 別ダイ数）

```sql
SELECT sub_process, retest_num, COUNT(*) AS dies
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID'
GROUP BY sub_process, retest_num
ORDER BY sub_process, retest_num;
```

### 6-2. リテストによる歩留り改善量（初回 vs 最終）

`retest_num = 0`（初回の run）と最終（`parts_final`）の合否を比較。

```sql
WITH first AS (
    SELECT wafer_id, x_coord, y_coord, passed AS passed0
    FROM parts
    WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND retest_num = 0
    -- 同じファイル内で同じダイが複数回あれば後ろの part（part_seq 大）を採る
    QUALIFY ROW_NUMBER() OVER (PARTITION BY wafer_id, x_coord, y_coord
                               ORDER BY part_seq DESC) = 1
),
final AS (
    SELECT wafer_id, x_coord, y_coord, passed AS passed_final
    FROM parts_final
    WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS'
)
SELECT
    COUNT(*)                                                   AS dies,
    SUM(CASE WHEN passed0 THEN 1 ELSE 0 END)                   AS good_run0,
    SUM(CASE WHEN passed_final THEN 1 ELSE 0 END)              AS good_final,
    SUM(CASE WHEN NOT passed0 AND passed_final THEN 1 ELSE 0 END) AS recovered_by_retest
FROM first f
JOIN final fn USING (wafer_id, x_coord, y_coord);
```

> [!NOTE]
> これは CP 用（`wafer_id` + 座標で die を一意化）。FT は `wafer_id` / 座標が空で、
> パッケージの識別は `die_key` 列です（eFuse の `chip_key`。eFuse を読む前に落ちたものは
> バーコードで同じパッケージの eFuse につないだ値）。FT の結合は `die_key` を使ってください
> （生の `parts` / `test_data` にも同じ列があります）。

### 6-3. リテストでも Fail のままのダイ（恒久不良）

```sql
SELECT wafer_id, die_key, x_coord, y_coord, hard_bin, soft_bin, retest_num
FROM parts_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS' AND passed = FALSE AND retest_num > 0
ORDER BY wafer_id, y_coord, x_coord;
```

---

## 7. クロステーブル / 工程横断

### 7-1. ロット歩留りトレンド（日次・parts_final 由来）

```sql
SELECT
    DATE_TRUNC('day', l.start_time) AS test_date,
    l.product, l.sub_process,
    COUNT(DISTINCT l.lot_id)        AS lot_count,
    COUNT(*)                        AS dies,
    SUM(CASE WHEN p.passed THEN 1 ELSE 0 END) AS good,
    ROUND(100.0 * SUM(CASE WHEN p.passed THEN 1 ELSE 0 END)
          / NULLIF(COUNT(*), 0), 2) AS yield_pct
FROM lots l
JOIN parts_final p
  ON  p.product = l.product AND p.test_category = l.test_category
  AND p.sub_process = l.sub_process AND p.lot_id = l.lot_id
WHERE l.product = 'YOUR_PRODUCT'
GROUP BY test_date, l.product, l.sub_process
ORDER BY test_date;
```

### 7-2. テスター × オペレータ別の歩留り比較

```sql
SELECT
    l.tester_type, l.operator,
    COUNT(DISTINCT l.lot_id) AS lot_count,
    COUNT(*)                 AS dies,
    SUM(CASE WHEN p.passed THEN 1 ELSE 0 END) AS good,
    ROUND(100.0 * SUM(CASE WHEN p.passed THEN 1 ELSE 0 END)
          / NULLIF(COUNT(*), 0), 2) AS yield_pct
FROM lots l
JOIN parts_final p
  ON  p.product = l.product AND p.test_category = l.test_category
  AND p.sub_process = l.sub_process AND p.lot_id = l.lot_id
GROUP BY l.tester_type, l.operator
ORDER BY yield_pct;
```

### 7-3. Fail ビンとテスト項目の紐付け（fail-nonstop 対応）

> [!IMPORTANT]
> **fail してもテストを続行する設定（fail-nonstop / continue-on-fail）では、1 ダイが
> 複数のテストで落ちます。** 単純に `COUNT(*)` すると同じダイが各テストに計上され、
> 合計が不良ダイ数を超えます（合成データでは不良ダイ 79 個に対し 101 件）。
> 下のクエリは `COUNT(DISTINCT ダイ)` で数え、**`sole_fail_dies`（他は全部通っていて
> そのテストだけで落ちたダイ数）** を併記します。派生的に落ちたテストと原因テストを
> 切り分けるには、`fail_dies` より `sole_fail_dies` を見てください。

```sql
WITH fail AS (
    SELECT p.wafer_id, p.hard_bin, p.soft_bin, td.test_num, td.test_name,
           -- ダイ識別は die_key（mounts.py。CP=座標 / FT=eFuse chip_key）+ wafer_id。
           -- part_id はリテストファイルで振り直されるため使わない
           CONCAT_WS('|', p.wafer_id, p.die_key) AS die_uid
    FROM parts_final p
    JOIN test_data_final td
      ON  td.product       = p.product
      AND td.test_category = p.test_category
      AND td.sub_process   = p.sub_process
      AND td.lot_id        = p.lot_id
      AND td.wafer_id      = p.wafer_id
      AND td.die_key       = p.die_key
    WHERE p.lot_id = 'YOUR_LOT_ID' AND p.sub_process = 'YOUR_SUB_PROCESS'
      AND p.passed = FALSE
      AND td.passed = 'F'
),
die AS (   -- ダイごとの fail テスト数
    SELECT die_uid, COUNT(DISTINCT test_num) AS n_fail_tests
    FROM fail GROUP BY die_uid
),
bin_total AS (   -- ウェーハ × bin ごとの不良ダイ数（シェアの分母）
    SELECT wafer_id, soft_bin, COUNT(DISTINCT die_uid) AS bin_fail_dies
    FROM fail GROUP BY wafer_id, soft_bin
)
SELECT
    f.wafer_id, f.hard_bin, f.soft_bin, f.test_num, f.test_name,
    COUNT(DISTINCT f.die_uid)                                   AS fail_dies,
    COUNT(DISTINCT f.die_uid) FILTER (WHERE d.n_fail_tests = 1) AS sole_fail_dies,
    ROUND(100.0 * COUNT(DISTINCT f.die_uid)
          / ANY_VALUE(b.bin_fail_dies), 1)                      AS pct_of_bin
FROM fail f
JOIN die d USING (die_uid)
JOIN bin_total b ON b.wafer_id = f.wafer_id AND b.soft_bin = f.soft_bin
GROUP BY f.wafer_id, f.hard_bin, f.soft_bin, f.test_num, f.test_name
ORDER BY f.wafer_id, f.soft_bin, fail_dies DESC;
```

> **ロット全体でまとめて見たいとき**は `wafer_id` を 3 箇所（`SELECT` の並び / `bin_total`
> の `GROUP BY` と join 条件 / 最終の `GROUP BY`）から外してください。`pct_of_bin` の
> 分母がロット単位の不良ダイ数になります。FT データ（`wafer_id = ''`）はもともと
> 1 グループにまとまるので、外しても結果は変わりません。

> **原理的な限界**: fail-nonstop で bin を決めるのは通常「**最初に**落ちたテスト」ですが、
> これは現在のスキーマでは復元できません。`test_data` に実行順の列がないためです
> （`exec_seq` は同一 `test_num` 内の出現順であって、テスト間の順序ではありません）。
> Parquet の物理行順は保存されていますが、DuckDB の並列スキャンで順序は保証されません。
> `test_num` の昇順が実行順と一致する運用なら `MIN(test_num)` で代用できます。

### 7-4. Fail 行の全件取得（bin 付き）

7-3 の集計の素データです。`passed = 'F'` の測定を 1 行も落とさずに取り出します。

```sql
SELECT
    td.lot_id, td.sub_process, td.wafer_id, td.x_coord, td.y_coord, td.die_key,
    p.hard_bin, p.soft_bin, p.passed AS die_passed,
    td.test_num, td.test_name, td.rec_type, td.exec_seq,
    td.result, td.lo_limit, td.hi_limit, td.units
FROM test_data_final td
LEFT JOIN parts_final p
  ON  p.product       = td.product
  AND p.test_category = td.test_category
  AND p.sub_process   = td.sub_process
  AND p.lot_id        = td.lot_id
  AND p.wafer_id      = td.wafer_id
  AND p.die_key       = td.die_key
WHERE td.lot_id = 'YOUR_LOT_ID' AND td.sub_process = 'YOUR_SUB_PROCESS'
  AND td.passed = 'F'
ORDER BY p.soft_bin, td.wafer_id, td.x_coord, td.y_coord, td.test_num, td.exec_seq;
```

**設計上のポイント**

- **`LEFT JOIN`** — bin が引けない行があっても fail 行を落としません。`soft_bin` が
  NULL で出たら `parts` 側の欠損を疑ってください。
- **`p.passed = FALSE` を条件にしていない** — リテストで復活したダイの fail も残ります。
  `die_passed` 列で区別してください。条件に入れると「最終的に良品になったダイの fail」が
  消えます。
- **`rec_type` を出力** — **FTR（機能試験）は `result` が NULL でも `passed = 'F'` で
  入ります**。bin の原因は FTR であることも多いので、`rec_type IN ('PTR','MPR')` で
  絞らないでください（8-2 は Cpk 計算用なので絞っていますが、fail 解析では別です）。
- **`exec_seq`** — ループ計測で同一ダイ・同一 `test_num` の複数行を区別できます。

> **リテスト前の fail も見たい場合**: `test_data_final` は各ダイの最新の出現（run × part）の
> 行だけです。過去 run で落ちたテストや、リテストで測らなかったテストは含まれません。全 run を見るには `test_data_final` を
> 生の `test_data` に置き換え、出力に `td.retest_flag`（0 = 最新 / 1 以上 = 過去）
> を追加してください（生の `test_data` にも `die_key` 列があるので、そのまま `p.die_key` と結合できます）。

### 7-5. 複数ロットの歩留り比較

```sql
SELECT
    l.lot_id, l.job_rev,
    COUNT(*)                 AS dies,
    SUM(CASE WHEN p.passed THEN 1 ELSE 0 END) AS good,
    ROUND(100.0 * SUM(CASE WHEN p.passed THEN 1 ELSE 0 END)
          / NULLIF(COUNT(*), 0), 2) AS yield_pct
FROM lots l
JOIN parts_final p
  ON  p.product = l.product AND p.test_category = l.test_category
  AND p.sub_process = l.sub_process AND p.lot_id = l.lot_id
WHERE l.lot_id IN ('LOT_A', 'LOT_B', 'LOT_C')
  AND l.sub_process = 'YOUR_SUB_PROCESS'
GROUP BY l.lot_id, l.job_rev
ORDER BY yield_pct DESC;
```

---

## 8. Cp / Cpk 算出（工程能力）

### 8-1. ロット単位の Cp / Cpk（現行スペックに対する簡易版）

```sql
SELECT
    test_num, test_name, units, lo_limit, hi_limit,
    COUNT(*)                  AS n,
    ROUND(AVG(result), 6)     AS mean,
    ROUND(STDDEV(result), 6)  AS sigma,
    -- Cp = (USL - LSL) / (6σ)
    ROUND((hi_limit - lo_limit) / (6 * STDDEV(result)), 3) AS cp,
    -- Cpk = min((USL - μ)/3σ, (μ - LSL)/3σ)
    ROUND(LEAST(
        (hi_limit - AVG(result)) / (3 * STDDEV(result)),
        (AVG(result) - lo_limit) / (3 * STDDEV(result))
    ), 3) AS cpk
FROM test_data_final
WHERE lot_id = 'YOUR_LOT_ID' AND sub_process = 'YOUR_SUB_PROCESS'
  AND lo_limit IS NOT NULL AND hi_limit IS NOT NULL
  AND rec_type IN ('PTR', 'MPR')
GROUP BY test_num, test_name, units, lo_limit, hi_limit
HAVING COUNT(*) > 1
ORDER BY cpk;
```

> Cpk < 1.33 はマージン不足の目安。`5-5`（規格マージン）と併せて確認します。

### 8-2. 次期プログラム向けスペック検討（Cpk < 1.33 の洗い出し）

現行データから **Cp / Cpk が 1.33 を割っているテストを洗い出し**、新しいリミット候補を
**目標帯**（`mean ± 3 × cpk_min × σ` 〜 `mean ± 3 × cpk_max × σ`）で算出します。
現行スペックが帯の中なら動かさず、狭すぎれば広げ、広すぎれば締めます。あわせて **pass/fail 件数**と、その現行
リミットが**どのテストプログラムのものか**を突き合わせます。8-1 との違い:

| | 8-1 | 8-2 |
|---|---|---|
| 母集団 | 1 ロット | 工程 × 試験プログラムで絞ったロット全部 |
| 現行スペック | 行が持つリミットで `GROUP BY` | **基準ロット**（`start_time` 最大）のリミット |
| 出力 | Cp / Cpk | + 新リミット候補 / fail 件数 / プログラム版 |

> [!IMPORTANT]
> **`test_category` と `sub_process` は必ず指定してください。** 省略すると CP1 と CP2 の
> ように測定条件の違うデータが同じ `test_num` で混ざります。加えて全工程の Parquet を
> 読むことになり、集約キーに文字列が 3 本増えて実測 +31% 遅くなります。

> [!NOTE]
> **`cur_lsl` / `cur_usl` が空欄（`NOT_IN_LATEST_LOT`）になる、同じテストが 2 行に
> 割れる**場合は、`test_num` と `test_name` の対応がロットによってずれています
> （同じテストプログラムでも起こります）。派生クエリを使ってください。
>
> | | 集約キー | 現行スペック |
> |---|---|---|
> | **8-2**（本節） | `test_num` | 基準ロットのみ。無ければ空欄 |
> | **8-2-1** | `test_num` | 基準ロット優先 → 無ければ直近ロットへ遡る |
> | **8-2-2** | 代表テスト名 | 出さない。改番をまたいで 1 行にまとめ、**統計値だけを生の値で返す**（複数プログラム版に対応） |
>
> ズレそのものの洗い出しは **8-7** です。

**このクエリが答える 3 つの問い**

- *「Cpk が足りないテストはどれか」* — `cpk_current < cpk_min` で絞り、昇順に並べます。
  新リミット候補は `direction`（`LOOSEN` / `TIGHTEN` / `MIXED`）付きで出ます。
- *「そのスペックは最新か」* — リミットは STDF の PTR/MPR にロット（＝ファイル）ごとに
  記録されています。**基準ロット（`start_time` 最大）のリミットを「現行」**とし、Cp / Cpk と
  `direction` はこれに対して計算します。全ロットを通してリミットが変わっているかは
  `limits_changed` / `LIMIT_CHANGED` で示します。
- *「どのテストプログラムか」* — `lots.job_name` / `job_rev` を join し、基準ロットの版を
  `ref_lot_id` / `latest_job_name` / `latest_job_rev` に出します。逆に**特定の
  プログラム版だけを対象にしたい場合は `params` の `job_name` / `job_rev` に値を
  入れます**（`NULL` なら工程内の全版が対象）。指定するとロット集合・基準ロットの
  両方がその版に揃うので、プログラム改版をまたいだ母集団の混在を避けられます。
  使える値は 1-1 / 1-2 のクエリで確認してください。

**データの流れ**（丸数字は SQL 中の CTE コメントに対応）

```mermaid
flowchart TD
    LO["lots"] --> TL["⓪ target_lots<br/>工程 + 試験プログラム<br/>job_name / job_rev で絞る"]
    TD["test_data_final<br/>retest_flag = 0"] --> BASE
    TL --> BASE
    BASE["① base<br/>対象ロットの全測定<br/>rec_type = PTR / MPR<br/>test_name ILIKE（任意）<br/>lo_limit &lt; hi_limit<br/>units = V / A 系"]

    TL --> LL["② latest_lot<br/>対象ロット内で<br/>start_time 最大の 1 本<br/>= 基準ロット"]
    LL --> CS["③ current_spec<br/>基準ロットのリミット<br/>= 現行スペック"]
    TD -->|"基準ロットのぶんだけ"| CS

    BASE --> ST["④ stats<br/>キー: test_num<br/>n / mean / σ / fail 件数"]
    ST --> CAND["⑤ 目標帯<br/>広げる先 mean ± 3 × cpk_min × σ<br/>締める先 mean ± 3 × cpk_max × σ<br/>有効数字 3 桁・緩い側へ丸め"]
    CAND --> CL["⑥ clamped<br/>現行スペックを帯で挟む<br/>帯の中ならそのまま"]
    CS --> CL
    CS --> JUDGE["⑦ Cpk 判定・direction・フラグ"]
    CL --> JUDGE
```

**判定フロー**（`direction` 列）

```mermaid
flowchart TD
    S["片側ごとに<br/>現行を目標帯で挟む"] --> A{"基準ロットに<br/>そのテストがある?"}
    A -->|"なし"| NB["NO_BASELINE<br/>新規追加 or 削除されたテスト<br/>→ 現行スペックとの比較不可"]
    A -->|"あり"| B{"両側とも外側へ?"}
    B -->|"はい"| L["LOOSEN（緩和候補）<br/>現行が帯より狭い = Cpk 不足<br/>→ cpk_min の線まで広げる"]
    B -->|"いいえ"| C{"両側とも内側へ?"}
    C -->|"はい"| T["TIGHTEN（締め候補）<br/>現行が帯より広い = spec 過剰<br/>→ cpk_max の線まで締める"]
    C -->|"いいえ"| D{"現行と完全一致?"}
    D -->|"はい"| N["NO_CHANGE<br/>現行が帯の中<br/>= 動かす理由がない"]
    D -->|"いいえ"| M["MIXED<br/>片側は緩め・片側は締め"]
```

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'         AS product,
           'CP'                   AS test_category,   -- 必ず指定（上記 IMPORTANT）
           'CP1'                  AS sub_process,     -- 必ず指定
           -- 新リミットの目標帯。現行スペックがこの帯の外にあるときだけ動かす
           -- （帯の中なら NO_CHANGE）。σ 換算は 3 × Cpk
           CAST(1.33 AS DOUBLE)   AS cpk_min,   -- 下回るなら広げる（±3.99σ）
           CAST(3.00 AS DOUBLE)   AS cpk_max,   -- 上回るなら締める（±9σ）
           30                     AS min_n,             -- これ未満は LOW_SAMPLE
           -- テスト名のあいまい検索。ILIKE なので大文字小文字を区別しない。
           -- 例 CAST('%IDD%' AS VARCHAR) / NULL なら全テスト
           CAST(NULL AS VARCHAR)  AS test_name_like,
           -- 試験プログラムで絞る。NULL なら工程内の全プログラム版が対象。
           -- 使える値は 1-1 / 1-2 のクエリで確認できる
           CAST(NULL AS VARCHAR)  AS job_name,          -- 例 'PROG_A'
           CAST(NULL AS VARCHAR)  AS job_rev,           -- 例 'Rev04'
           -- 除外ロット。例 CAST('2620%' AS VARCHAR) / 不要なら NULL のまま
           CAST(NULL AS VARCHAR)  AS exclude_lot_pattern
),

-- ⓪ 対象ロット: 工程 + 試験プログラム + 除外パターンで確定させる。
--    以降の base / latest_lot は必ずこの集合に揃える
target_lots AS (
    SELECT l.lot_id, l.job_name, l.job_rev, l.start_time
    FROM lots l CROSS JOIN params pa
    WHERE l.product       = pa.product
      AND l.test_category = pa.test_category
      AND l.sub_process   = pa.sub_process
      AND (pa.job_name IS NULL OR l.job_name = pa.job_name)
      AND (pa.job_rev  IS NULL OR l.job_rev  = pa.job_rev)
      AND (pa.exclude_lot_pattern IS NULL
           OR l.lot_id NOT LIKE pa.exclude_lot_pattern)
),

-- ① 母集団: 対象ロットの全測定（最新 run のみ = test_data_final）
base AS (
    SELECT td.test_num, td.test_name, td.units,
           td.lo_limit, td.hi_limit, td.result, td.passed
    FROM test_data_final td CROSS JOIN params pa
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.rec_type IN ('PTR', 'MPR')
      AND td.lot_id IN (SELECT lot_id FROM target_lots)
      AND (pa.test_name_like IS NULL OR td.test_name ILIKE pa.test_name_like)
      AND td.result IS NOT NULL   AND isfinite(td.result)
      AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
      AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
      AND td.lo_limit < td.hi_limit   -- リミット無しテストの (0,0) もここで落ちる
      -- 単位は V / A 系のみ（V, MV, UV, NA, PA … 接頭辞 1 文字まで許容）。
      -- 全テストを対象にするならこの 1 行を削除
      AND regexp_matches(UPPER(TRIM(td.units)), '^.?[VA]$')
),

-- ② 基準ロット: 対象ロット内で start_time 最大の 1 本
--    lot_id はタイブレーク。start_time が同値のロットがあると基準ロットが
--    実行ごとに変わり、現行スペックが揺れるため
latest_lot AS (
    SELECT lot_id, job_name, job_rev
    FROM (
        SELECT l.*, ROW_NUMBER() OVER (
                   ORDER BY l.start_time DESC, l.lot_id DESC) AS rn
        FROM target_lots l
    ) WHERE rn = 1
),

-- ③ 現行スペック = 基準ロットが持っていたリミット（テスタが実際に適用した値）
--    lot_id はパーティション列なので、基準ロットのぶんだけ読めば済む（実測 0.02 s）
current_spec AS (
    SELECT td.test_num,
           ANY_VALUE(td.lo_limit) AS cur_lsl,
           ANY_VALUE(td.hi_limit) AS cur_usl
    FROM test_data_final td CROSS JOIN params pa
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.lot_id        = (SELECT lot_id FROM latest_lot)
      AND td.rec_type IN ('PTR', 'MPR')
      AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
      AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
      AND td.lo_limit < td.hi_limit
    GROUP BY ALL
),

-- ④ 統計
stats AS (
    SELECT
        test_num,
        ANY_VALUE(test_name)                 AS test_name,
        ANY_VALUE(units)                     AS units,
        COUNT(*)                             AS n,
        COUNT(*) FILTER (WHERE passed = 'F') AS fail_n,
        AVG(result)                          AS mean,
        STDDEV_SAMP(result)                  AS sigma,
        MIN(result)                          AS min_val,
        MAX(result)                          AS max_val,
        -- リミット変更検知。COUNT(DISTINCT ...) は行ごとにハッシュ集合を作るため
        -- 高い。MIN/MAX の不一致で等価に判定できる
        MIN(lo_limit)                        AS lo_limit_min,
        MAX(lo_limit)                        AS lo_limit_max,
        MIN(hi_limit)                        AS hi_limit_min,
        MAX(hi_limit)                        AS hi_limit_max
    FROM base
    GROUP BY ALL
    HAVING COUNT(*) > 1
),

-- ⑤ 新リミット候補 = 目標帯の 2 本の線
--    広げる先 mean ± 3 × cpk_min × σ / 締める先 mean ± 3 × cpk_max × σ。
--    現行スペックをこの 2 本で挟む（帯の中ならそのまま）
candidate AS (
    SELECT s.*, cs.cur_lsl, cs.cur_usl,
           ll.lot_id   AS ref_lot_id,
           ll.job_name AS latest_job_name,
           ll.job_rev  AS latest_job_rev,
           pa.cpk_min, pa.cpk_max, pa.min_n,
           s.mean - 3.0 * pa.cpk_min * s.sigma AS lsl_widen_exact,
           s.mean - 3.0 * pa.cpk_max * s.sigma AS lsl_tight_exact,
           s.mean + 3.0 * pa.cpk_min * s.sigma AS usl_widen_exact,
           s.mean + 3.0 * pa.cpk_max * s.sigma AS usl_tight_exact
    FROM stats s
    CROSS JOIN (SELECT cpk_min, cpk_max, min_n FROM params) pa
    CROSS JOIN latest_lot ll
    LEFT JOIN current_spec cs USING (test_num)
    WHERE s.sigma IS NOT NULL AND isfinite(s.sigma) AND s.sigma > 0
),
rounded AS (
    SELECT c.*,
           -- 表示桁数。ROUND(x, 6) 固定だと ILPP のような 1e-6 〜 1e-9 の
           -- 微小電流が 0 に丸められてしまうため、そのテスト自身のスケール
           -- （mean と sigma の小さいほう）から小数桁を決める。
           -- 例 sigma = 2.5e-9 → 15 桁。1 以上のスケールでは従来どおり 6 桁
           GREATEST(6, 6 - CAST(FLOOR(LOG10(LEAST(
               NULLIF(ABS(c.mean), 0), c.sigma))) AS INTEGER)) AS disp_digits,
           -- 帯の 4 本を有効数字 3 桁へ丸める。LSL は FLOOR / USL は CEIL なので
           -- 常に「緩い側」に丸まる（丸めで意図せず厳しくならない）。
           -- 丸めは現行値ではなく帯の線にだけかける。現行値を丸めると、
           -- 動かさない項目まで cur とズレて NO_CHANGE にならなくなる
           CASE WHEN lsl_widen_exact = 0 THEN 0 ELSE
                FLOOR(lsl_widen_exact / POW(10, FLOOR(LOG10(ABS(lsl_widen_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(lsl_widen_exact))) - 2) END AS lsl_widen,
           CASE WHEN lsl_tight_exact = 0 THEN 0 ELSE
                FLOOR(lsl_tight_exact / POW(10, FLOOR(LOG10(ABS(lsl_tight_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(lsl_tight_exact))) - 2) END AS lsl_tight,
           CASE WHEN usl_widen_exact = 0 THEN 0 ELSE
                CEIL(usl_widen_exact / POW(10, FLOOR(LOG10(ABS(usl_widen_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(usl_widen_exact))) - 2) END AS usl_widen,
           CASE WHEN usl_tight_exact = 0 THEN 0 ELSE
                CEIL(usl_tight_exact / POW(10, FLOOR(LOG10(ABS(usl_tight_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(usl_tight_exact))) - 2) END AS usl_tight
    FROM candidate c
),

-- ⑥ 現行スペックを帯で挟む。GREATEST / LEAST は NULL を無視するので、
--    NOT_IN_LATEST_LOT の行は cpk_min の線がそのまま出る
clamped AS (
    SELECT r.*,
           GREATEST(LEAST(r.cur_lsl, r.lsl_widen), r.lsl_tight) AS new_lsl,
           LEAST(GREATEST(r.cur_usl, r.usl_widen), r.usl_tight) AS new_usl
    FROM rounded r
)

-- ⑦ 判定
SELECT
    test_num, test_name, units,

    -- 母集団と pass/fail
    n, fail_n,
    ROUND(100.0 * fail_n / NULLIF(n, 0), 3) AS fail_pct,

    -- 分布
    ROUND(mean, disp_digits)    AS mean,
    ROUND(sigma, disp_digits)   AS sigma,
    ROUND(min_val, disp_digits) AS min_val,
    ROUND(max_val, disp_digits) AS max_val,

    -- 現行スペック（基準ロット）とその出所
    -- STDF の限界値は元が 32bit float のため、DOUBLE に上がると
    -- 0.019999999999995529 のような表示になることがある。丸めは表示用のみ
    -- （cp_current / cpk_current は元の精度のまま計算している）
    ref_lot_id, latest_job_name, latest_job_rev,
    ROUND(cur_lsl, disp_digits) AS cur_lsl,
    ROUND(cur_usl, disp_digits) AS cur_usl,
    (lo_limit_min <> lo_limit_max
     OR hi_limit_min <> hi_limit_max) AS limits_changed,
    ROUND((cur_usl - cur_lsl) / (6 * sigma), 3) AS cp_current,
    -- LEAST は NULL を無視するため、片側だけ欠けていても値が出てしまう。
    -- 両側そろっている行だけ Cpk を出す
    CASE WHEN cur_lsl IS NULL OR cur_usl IS NULL THEN NULL ELSE
        ROUND(LEAST((cur_usl - mean) / (3 * sigma),
                    (mean - cur_lsl) / (3 * sigma)), 3) END AS cpk_current,

    -- 新スペック候補
    ROUND(new_lsl, disp_digits) AS new_lsl,
    ROUND(new_usl, disp_digits) AS new_usl,
    ROUND(new_lsl - cur_lsl, disp_digits) AS lsl_change,
    ROUND(new_usl - cur_usl, disp_digits) AS usl_change,

    CASE
        WHEN cur_lsl IS NULL OR cur_usl IS NULL       THEN 'NO_BASELINE'
        WHEN new_lsl <  cur_lsl AND new_usl >  cur_usl THEN 'LOOSEN'
        WHEN new_lsl >  cur_lsl AND new_usl <  cur_usl THEN 'TIGHTEN'
        WHEN new_lsl =  cur_lsl AND new_usl =  cur_usl THEN 'NO_CHANGE'
        ELSE 'MIXED'
    END AS direction,

    CONCAT_WS(',',
        CASE WHEN n < min_n                  THEN 'LOW_SAMPLE'        END,
        CASE WHEN cur_lsl IS NULL
               OR cur_usl IS NULL            THEN 'NOT_IN_LATEST_LOT' END,
        CASE WHEN lo_limit_min <> lo_limit_max
               OR hi_limit_min <> hi_limit_max
                                             THEN 'LIMIT_CHANGED'     END
    ) AS flags

FROM clamped
-- Cpk 不足のものだけ。全件見るならこの WHERE を削除
WHERE cpk_current IS NULL OR cpk_current < cpk_min
ORDER BY cpk_current NULLS LAST, test_num;
```

**読み方**

- `cpk_current` が小さい順に並びます。`NULL`（= `NO_BASELINE`）は基準ロットに
  そのテストが無く、現行スペックと比較できないものです。
- `direction = 'LOOSEN'` → 現行が帯より狭い（Cpk 不足）ので `cpk_min` の線まで
  広げる提案です。`min_val` / `max_val` と見比べて、実測レンジに対して妥当な
  広げ方かを確認します。データシート上限に当たるならここで手を止めてください。
- `direction = 'TIGHTEN'` → 現行が帯より広い（spec 過剰）ので `cpk_max` の線まで
  締める提案です。`min_val` / `max_val` が新リミットの内側に収まっているかが
  歯止めになります。
- `direction = 'NO_CHANGE'` → 現行スペックが帯の中に収まっており、動かす理由が
  ありません。`cpk_min` 〜 `cpk_max` を広く取るほどこれが増えます。
- `direction = 'MIXED'` → 片側だけ帯の外。分布が偏っていて、USL 側だけ余裕がある
  ようなケースです。
- `fail_n` / `fail_pct` はそのテスト単体の fail 件数・率です（`test_data.passed`）。
- `LIMIT_CHANGED` → そのテストのリミットは対象ロットの間で変更されています。
  `cur_lsl` / `cur_usl` は基準ロット（`ref_lot_id`、プログラム版は `latest_job_rev`）の
  ものです。`fail_n` はテスタが各ロットのリミットで判定した結果なので、この
  フラグが付いた行の `fail_n` は複数基準の混ぜ物になります。
- データシートとの突き合わせは、この出力を CSV に落として Excel 側で重ねて
  ください（`test_num` / `test_name` / `cur_lsl` / `cur_usl` / `new_lsl` / `new_usl`
  が揃っています）。

**既知の限界**

- **母集団は全ダイです**（良品ダイの選別はしていません）。他テストで不良になった
  ダイの測定値も σ に乗るため、Cpk は実力より**低め＝保守的**に出ます。そのテスト
  自体の不良は `fail_n` / `fail_pct` で確認できます。
- 全ロットプールの σ なので、厳密には Cpk ではなく **Ppk（overall performance）**
  相当です。ロット間シフトも σ に乗ります。
- `mean ± 3σ` は正規分布を前提にしています。リーク電流のように対数正規・片側裾を
  引く分布では新リミット候補が実測とかけ離れるので、`min_val` / `max_val` と必ず
  突き合わせてください。
- `lots.job_name` / `job_rev` は `runs`（wafer 単位 / FT lot run 単位で MIR を保持する
  テーブル）から集約した VIEW の値で、**lot 内の最新 run のもの**です（`start_time` が
  最も新しい run）。lot 内でプログラムが変わったケース（TP 混在）は `lots.job_mixed`
  で検知でき、どの wafer がどちらの版かは `runs` を直接引けば追跡できます
  （下記「TP 混在検出」参照）。8-2 のように lot 単位でリミットを比較する場合、
  `job_mixed` の lot は複数版の測定値が混ざっている点に注意してください。
- パーサは PTR の `OPT_FLAG` を解釈せずリミット領域を読むため（`parser.py`）、
  リミット未定義のテストに 0 等が入り得ます。`lo_limit < hi_limit` で大半は
  落ちますが、`min_val` / `max_val` と突き合わせて確認してください。
- **`test_name` を突合キーにしないでください**（Excel で重ねるときも `test_num` で
  VLOOKUP します）。`parser.py` はテスト名をファイルごとに最初の PTR から 1 回だけ
  取りますが、STDF の TEST_TXT は任意フィールドなので、ロットによって空だったり
  プログラム改版で変わったりします。逆に、同じ名前のテストが版によって別の
  `test_num` になる（改番）こともあります。同じ `test_num` に複数の名前がぶら下がると
  `ANY_VALUE` がどれを返すか不定です。**両方向の対応ズレは 8-7 で洗い出せます。**
  名前の揺れだけなら次でも確認できます:

  ```sql
  SELECT test_num, COUNT(DISTINCT test_name) AS name_variants,
         string_agg(DISTINCT '[' || test_name || ']', ' ') AS names
  FROM test_data_final
  WHERE product = 'YOUR_PRODUCT' AND test_category = 'CP' AND sub_process = 'CP1'
    AND rec_type IN ('PTR', 'MPR')
  GROUP BY 1 HAVING COUNT(DISTINCT test_name) > 1 ORDER BY 1;
  ```
- 集約キーは `test_num` のみで、`pin_num` は含めていません。MPR（ピンごとの測定）の
  テストは**全ピンが 1 つの分布にまとまります**。ピン別に見る必要がある場合は、
  `base` / `stats` / `current_spec` のキーと `LEFT JOIN ... USING` に `pin_num`
  （PTR は NULL なので `COALESCE(pin_num, -1)`）を足してください。
  対象データに MPR があるかは `SELECT COUNT(*) FROM test_data_final WHERE
  rec_type = 'MPR'` で確認できます。

**性能上の注意**

合成データ（`test_data` 800 万行）で測った、重い要素の単価です。本クエリは
`test_data` を 1 パス走査するだけなので、複数回参照によるマテリアライズも起きません
（メモリ量に依存しない）。

| 要素 | 追加時間 | 本クエリでの扱い |
|---|---|---|
| `MEDIAN` + `MAD`（robust 外れ値判定） | +0.95 s | 不採用 |
| `QUANTILE_CONT` × 2（IQR） | +0.48 s | 不採用 |
| パーティション列を集約キーに含める | +0.27 s | 不採用（工程を指定して回避） |
| `COUNT(DISTINCT ...)` × 3 | +0.44 s | 不採用（`MIN`/`MAX` で等価判定） |
| 分位点 / skewness | +0.34 s | 不採用 |
| 良品ダイ選別（`parts` との join） | +0.24 s | 不採用 |
| 逸脱 ppm の再走査 | +0.09 s | 不採用 |

### 8-2-1. 8-2 の派生 — 現行スペックが空欄になるのを防ぐ

8-2 は現行スペックを**基準ロット（`start_time` 最大）1 本**からしか採りません。
そのため基準ロットで

1. そのテストが**別の `test_num` で流れている**（改番）
2. そのテストが**流れていない**（追加削除・条件分岐）
3. 最初の PTR が `OPT_FLAG` 無効で `(0, 0)` だった（8-6 の原因 3）

のどれかが起きているだけで `cur_lsl` / `cur_usl` が空欄になり、`cpk_current` も
`direction` も出せません（`NOT_IN_LATEST_LOT` / `NO_BASELINE`）。**同じテスト
プログラムでも `test_num` と `test_name` の対応はロットによってずれる**ので（8-7）、
これは珍しくありません。

この派生では、現行スペックを**そのテストのリミットを持つ「最も新しいファイル」**から
採ります。基準ロットにあればそれを使い、無ければ直近のロットへ遡ります。**採った
ファイルの出所を行ごとに列へ出す**ので、遡った行は一目で分かります。

| | 8-2 | 8-2-1 |
|---|---|---|
| 集約キー | `test_num` | `test_num`（同じ） |
| 現行スペック | 基準ロットのみ。無ければ空欄 | 基準ロット優先 → 無ければ直近ロットへ遡る |
| 出所の列 | `ref_lot_id` / `latest_job_name` / `latest_job_rev`（全行同じ） | `spec_lot_id` / `spec_job_name` / `spec_job_rev`（**行ごと**） |
| `test_name` / `units` | `ANY_VALUE`（どれが出るか不定） | スペックを採ったファイルの値。空名は飛ばす |
| 追加フラグ | — | `SPEC_FROM_OLDER_LOT` / `NAME_VARIES` |
| `test_data` の走査 | 1 パス + 基準ロット再読み（実測 0.02 s） | 1 パスのみ |

> [!IMPORTANT]
> 遡って埋めた `cur_lsl` / `cur_usl` は**基準ロットで適用された値ではありません**。
> `spec_lot_id` を必ず確認してください。`SPEC_FROM_OLDER_LOT` が多数の行に一斉に
> 付く場合は、母集団の取り方（基準ロットだけ別プログラムだった、など）を
> 疑ってください。

**データの流れ**（8-2 からの変更は ②〜④）

```mermaid
flowchart TD
    LO["lots"] --> TL["⓪ target_lots<br/>工程 + 試験プログラム<br/>job_name / job_rev で絞る"]
    TD["test_data_final<br/>retest_flag = 0"] --> BASE
    TL --> BASE
    BASE["① base<br/>対象ロットの全測定<br/>+ lot_id / wafer_id / retest_num"]

    BASE --> SP["② spec_pool<br/>ファイル単位のリミット<br/>lot × wafer × retest"]
    TL --> LL["③ latest_lot<br/>start_time 最大の 1 本<br/>= 基準ロット"]
    SP --> CS["④ current_spec<br/>そのテストのリミットを持つ<br/>最も新しいファイル<br/>基準ロット優先 → 無ければ遡る<br/>= 現行スペック / test_name / units"]
    LL --> CS

    BASE --> ST["⑤ stats<br/>キー: test_num"]
    ST --> CAND["⑥ 目標帯"]
    CAND --> CL["⑦ clamped<br/>現行スペックを帯で挟む"]
    CS --> CL
    CS --> JUDGE["⑧ Cpk 判定・direction・フラグ"]
    CL --> JUDGE
```

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'         AS product,
           'CP'                   AS test_category,   -- 必ず指定（上記 IMPORTANT）
           'CP1'                  AS sub_process,     -- 必ず指定
           -- 新リミットの目標帯。現行スペックがこの帯の外にあるときだけ動かす
           -- （帯の中なら NO_CHANGE）。σ 換算は 3 × Cpk
           CAST(1.33 AS DOUBLE)   AS cpk_min,   -- 下回るなら広げる（±3.99σ）
           CAST(3.00 AS DOUBLE)   AS cpk_max,   -- 上回るなら締める（±9σ）
           -- テスト名のあいまい検索。ILIKE なので大文字小文字を区別しない。
           -- 例 CAST('%IDD%' AS VARCHAR) / NULL なら全テスト
           CAST(NULL AS VARCHAR)  AS test_name_like,
           -- 試験プログラムで絞る。NULL なら工程内の全プログラム版が対象。
           -- 使える値は 1-1 / 1-2 のクエリで確認できる
           CAST(NULL AS VARCHAR)  AS job_name,          -- 例 'PROG_A'
           CAST(NULL AS VARCHAR)  AS job_rev,           -- 例 'Rev04'
           -- 除外ロット。例 CAST('2620%' AS VARCHAR) / 不要なら NULL のまま
           CAST(NULL AS VARCHAR)  AS exclude_lot_pattern
),

-- ⓪ 対象ロット: 工程 + 試験プログラム + 除外パターンで確定させる。
--    以降の base / latest_lot は必ずこの集合に揃える
target_lots AS (
    SELECT l.lot_id, l.job_name, l.job_rev, l.start_time
    FROM lots l CROSS JOIN params pa
    WHERE l.product       = pa.product
      AND l.test_category = pa.test_category
      AND l.sub_process   = pa.sub_process
      AND (pa.job_name IS NULL OR l.job_name = pa.job_name)
      AND (pa.job_rev  IS NULL OR l.job_rev  = pa.job_rev)
      AND (pa.exclude_lot_pattern IS NULL
           OR l.lot_id NOT LIKE pa.exclude_lot_pattern)
),

-- ① 母集団: 対象ロットの全測定（最新 run のみ = test_data_final）
--    ② の現行スペックもこの集合から採るので、ファイルを識別する
--    lot_id / wafer_id / retest_num も持たせる
base AS (
    SELECT td.lot_id, td.wafer_id, td.retest_num,
           td.test_num, td.test_name, td.units,
           td.lo_limit, td.hi_limit, td.result, td.passed
    FROM test_data_final td CROSS JOIN params pa
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.rec_type IN ('PTR', 'MPR')
      AND td.lot_id IN (SELECT lot_id FROM target_lots)
      AND (pa.test_name_like IS NULL OR td.test_name ILIKE pa.test_name_like)
      AND td.result IS NOT NULL   AND isfinite(td.result)
      AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
      AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
      AND td.lo_limit < td.hi_limit   -- リミット無しテストの (0,0) もここで落ちる
      -- 単位は V / A 系のみ（V, MV, UV, NA, PA … 接頭辞 1 文字まで許容）。
      -- 全テストを対象にするならこの 1 行を削除
      AND regexp_matches(UPPER(TRIM(td.units)), '^.?[VA]$')
),

-- ② 現行スペックの候補プール: ファイル（lot × wafer × retest）ごとに 1 行。
--    parser.py はリミット・テスト名・単位を「ファイル内で最初に出てきた PTR / MPR」
--    から 1 回だけ採って全行へコピーするので、ファイル内では必ず定数 =
--    ANY_VALUE で厳密に取れる（8-6 参照）。base から作るので追加の走査は無い
spec_pool AS (
    SELECT b.test_num, b.lot_id, b.wafer_id, b.retest_num,
           ANY_VALUE(b.lo_limit)  AS lo,
           ANY_VALUE(b.hi_limit)  AS hi,
           ANY_VALUE(b.test_name) AS test_name,
           ANY_VALUE(b.units)     AS units
    FROM base b
    -- base と同条件。base のフィルタを緩めても無効リミットを拾わないための保険
    WHERE b.lo_limit IS NOT NULL AND b.hi_limit IS NOT NULL
      AND b.lo_limit < b.hi_limit
    GROUP BY ALL
),

-- ③ 基準ロット: 対象ロット内で start_time 最大の 1 本
--    lot_id はタイブレーク。start_time が同値のロットがあると基準ロットが
--    実行ごとに変わり、現行スペックが揺れるため
latest_lot AS (
    SELECT lot_id, job_name, job_rev
    FROM (
        SELECT l.*, ROW_NUMBER() OVER (
                   ORDER BY l.start_time DESC, l.lot_id DESC) AS rn
        FROM target_lots l
    ) WHERE rn = 1
),

-- ④ 現行スペック = そのテストのリミットを持つ「最も新しいファイル」の値。
--    基準ロットにあればそれを、無ければ直近のロットへ遡って採る。
--    基準ロット 1 本に固定すると、そのロットで
--      * そのテストが流れていない（改番・テストの追加削除・条件分岐）
--      * 最初の PTR が OPT_FLAG 無効で (0, 0) だった（8-6 の原因 3）
--    というだけで cur_lsl / cur_usl が空欄になり、Cpk も direction も出なくなる。
--    出所は spec_lot_id / spec_job_name / spec_job_rev に出す
spec_ranked AS (
    SELECT sp.*, tl.job_name, tl.job_rev,
           ROW_NUMBER() OVER (
               PARTITION BY sp.test_num
               -- 基準ロットを最優先。同値なら新しいロット → 新しいウェーハ。
               -- lot_id / wafer_id / retest_num はタイブレーク（結果を固定する）
               ORDER BY (sp.lot_id = ll.lot_id) DESC,
                        tl.start_time DESC, sp.lot_id DESC,
                        sp.wafer_id DESC, sp.retest_num DESC) AS rn
    FROM spec_pool sp
    JOIN target_lots tl USING (lot_id)
    CROSS JOIN latest_lot ll
),
current_spec AS (
    SELECT test_num,
           -- arg_min(値, rn) = rn が最小の行（= 採用ファイル）の値
           arg_min(lo, rn)       AS cur_lsl,
           arg_min(hi, rn)       AS cur_usl,
           arg_min(lot_id, rn)   AS spec_lot_id,
           arg_min(job_name, rn) AS spec_job_name,
           arg_min(job_rev, rn)  AS spec_job_rev,
           -- 名前と単位も同じ順序で採る。arg_min は NULL を無視するので、
           -- 空の TEST_TXT は飛ばして「名前を持つ最も新しいファイル」の値になる
           arg_min(NULLIF(TRIM(test_name), ''), rn)    AS test_name,
           arg_min(NULLIF(TRIM(units), ''), rn)        AS units,
           -- 名前の揺れ。2 以上なら test_name では突合できない（8-7 で切り分け）
           COUNT(DISTINCT NULLIF(TRIM(test_name), '')) AS name_variants
    FROM spec_ranked
    GROUP BY test_num
),

-- ⑤ 統計。test_name / units は ④ から採るのでここでは集約しない
stats AS (
    SELECT
        test_num,
        COUNT(*)                             AS n,
        COUNT(*) FILTER (WHERE passed = 'F') AS fail_n,
        AVG(result)                          AS mean,
        STDDEV_SAMP(result)                  AS sigma,
        MIN(result)                          AS min_val,
        MAX(result)                          AS max_val,
        -- リミット変更検知。COUNT(DISTINCT ...) は行ごとにハッシュ集合を作るため
        -- 高い。MIN/MAX の不一致で等価に判定できる
        MIN(lo_limit)                        AS lo_limit_min,
        MAX(lo_limit)                        AS lo_limit_max,
        MIN(hi_limit)                        AS hi_limit_min,
        MAX(hi_limit)                        AS hi_limit_max
    FROM base
    GROUP BY ALL
    HAVING COUNT(*) > 1
),

-- ⑥ 新リミット候補 = 目標帯の 2 本の線
--    広げる先 mean ± 3 × cpk_min × σ / 締める先 mean ± 3 × cpk_max × σ。
--    現行スペックをこの 2 本で挟む（帯の中ならそのまま）
candidate AS (
    SELECT s.*,
           cs.test_name, cs.units, cs.name_variants,
           cs.cur_lsl, cs.cur_usl,
           cs.spec_lot_id, cs.spec_job_name, cs.spec_job_rev,
           (cs.spec_lot_id = ll.lot_id) AS spec_from_ref_lot,
           -- 目標帯の 4 本。しきい値はここで使い切り、以降の CTE へは持ち回さない
           -- （最後の SELECT で使う cpk_min は params から直接読む）
           s.mean - 3.0 * pa.cpk_min * s.sigma AS lsl_widen_exact,
           s.mean - 3.0 * pa.cpk_max * s.sigma AS lsl_tight_exact,
           s.mean + 3.0 * pa.cpk_min * s.sigma AS usl_widen_exact,
           s.mean + 3.0 * pa.cpk_max * s.sigma AS usl_tight_exact
    FROM stats s
    CROSS JOIN (SELECT cpk_min, cpk_max FROM params) pa
    CROSS JOIN latest_lot ll
    LEFT JOIN current_spec cs USING (test_num)
    WHERE s.sigma IS NOT NULL AND isfinite(s.sigma) AND s.sigma > 0
),
rounded AS (
    SELECT c.*,
           -- 表示桁数。ROUND(x, 6) 固定だと ILPP のような 1e-6 〜 1e-9 の
           -- 微小電流が 0 に丸められてしまうため、そのテスト自身のスケール
           -- （mean と sigma の小さいほう）から小数桁を決める。
           -- 例 sigma = 2.5e-9 → 15 桁。1 以上のスケールでは従来どおり 6 桁
           GREATEST(6, 6 - CAST(FLOOR(LOG10(LEAST(
               NULLIF(ABS(c.mean), 0), c.sigma))) AS INTEGER)) AS disp_digits,
           -- 帯の 4 本を有効数字 3 桁へ丸める。LSL は FLOOR / USL は CEIL なので
           -- 常に「緩い側」に丸まる（丸めで意図せず厳しくならない）。
           -- 丸めは現行値ではなく帯の線にだけかける。現行値を丸めると、
           -- 動かさない項目まで cur とズレて NO_CHANGE にならなくなる
           CASE WHEN lsl_widen_exact = 0 THEN 0 ELSE
                FLOOR(lsl_widen_exact / POW(10, FLOOR(LOG10(ABS(lsl_widen_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(lsl_widen_exact))) - 2) END AS lsl_widen,
           CASE WHEN lsl_tight_exact = 0 THEN 0 ELSE
                FLOOR(lsl_tight_exact / POW(10, FLOOR(LOG10(ABS(lsl_tight_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(lsl_tight_exact))) - 2) END AS lsl_tight,
           CASE WHEN usl_widen_exact = 0 THEN 0 ELSE
                CEIL(usl_widen_exact / POW(10, FLOOR(LOG10(ABS(usl_widen_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(usl_widen_exact))) - 2) END AS usl_widen,
           CASE WHEN usl_tight_exact = 0 THEN 0 ELSE
                CEIL(usl_tight_exact / POW(10, FLOOR(LOG10(ABS(usl_tight_exact))) - 2))
                     * POW(10, FLOOR(LOG10(ABS(usl_tight_exact))) - 2) END AS usl_tight
    FROM candidate c
),

-- ⑦ 現行スペックを帯で挟む。GREATEST / LEAST は NULL を無視するので、
--    現行スペックが取れなかった行（NO_BASELINE）は cpk_min の線がそのまま出る
clamped AS (
    SELECT r.*,
           GREATEST(LEAST(r.cur_lsl, r.lsl_widen), r.lsl_tight) AS new_lsl,
           LEAST(GREATEST(r.cur_usl, r.usl_widen), r.usl_tight) AS new_usl
    FROM rounded r
)

-- ⑧ 判定
SELECT
    test_num, test_name, units,

    -- 母集団と pass/fail
    n, fail_n,
    ROUND(100.0 * fail_n / NULLIF(n, 0), 3) AS fail_pct,

    -- 分布
    ROUND(mean, disp_digits)    AS mean,
    ROUND(sigma, disp_digits)   AS sigma,
    ROUND(min_val, disp_digits) AS min_val,
    ROUND(max_val, disp_digits) AS max_val,

    -- 現行スペックとその出所（行ごとに違い得る。基準ロット以外なら
    -- flags に SPEC_FROM_OLDER_LOT が付く）
    -- STDF の限界値は元が 32bit float のため、DOUBLE に上がると
    -- 0.019999999999995529 のような表示になることがある。丸めは表示用のみ
    -- （cp_current / cpk_current は元の精度のまま計算している）
    spec_lot_id, spec_job_name, spec_job_rev,
    ROUND(cur_lsl, disp_digits) AS cur_lsl,
    ROUND(cur_usl, disp_digits) AS cur_usl,
    (lo_limit_min <> lo_limit_max
     OR hi_limit_min <> hi_limit_max) AS limits_changed,
    ROUND((cur_usl - cur_lsl) / (6 * sigma), 3) AS cp_current,
    -- LEAST は NULL を無視するため、片側だけ欠けていても値が出てしまう。
    -- 両側そろっている行だけ Cpk を出す
    CASE WHEN cur_lsl IS NULL OR cur_usl IS NULL THEN NULL ELSE
        ROUND(LEAST((cur_usl - mean) / (3 * sigma),
                    (mean - cur_lsl) / (3 * sigma)), 3) END AS cpk_current,

    -- 新スペック候補
    ROUND(new_lsl, disp_digits) AS new_lsl,
    ROUND(new_usl, disp_digits) AS new_usl,
    ROUND(new_lsl - cur_lsl, disp_digits) AS lsl_change,
    ROUND(new_usl - cur_usl, disp_digits) AS usl_change,

    CASE
        WHEN cur_lsl IS NULL OR cur_usl IS NULL       THEN 'NO_BASELINE'
        WHEN new_lsl <  cur_lsl AND new_usl >  cur_usl THEN 'LOOSEN'
        WHEN new_lsl >  cur_lsl AND new_usl <  cur_usl THEN 'TIGHTEN'
        WHEN new_lsl =  cur_lsl AND new_usl =  cur_usl THEN 'NO_CHANGE'
        ELSE 'MIXED'
    END AS direction,

    CONCAT_WS(',',
        CASE WHEN cur_lsl IS NULL
               OR cur_usl IS NULL            THEN 'NO_BASELINE'         END,
        -- 基準ロットに無く、直近のロットまで遡って採ったリミット
        CASE WHEN NOT spec_from_ref_lot      THEN 'SPEC_FROM_OLDER_LOT' END,
        -- 同じ test_num に複数のテスト名。表示名は最も新しいものを採用（8-7）
        CASE WHEN name_variants > 1          THEN 'NAME_VARIES'         END,
        CASE WHEN lo_limit_min <> lo_limit_max
               OR hi_limit_min <> hi_limit_max
                                             THEN 'LIMIT_CHANGED'       END
    ) AS flags

FROM clamped
-- Cpk 不足のものだけ。全件見るならこの WHERE を削除
WHERE cpk_current IS NULL OR cpk_current < (SELECT cpk_min FROM params)
ORDER BY cpk_current NULLS LAST, test_num;
```

**8-2 からの読み替え**

- `spec_lot_id` / `spec_job_name` / `spec_job_rev` — **その行の `cur_lsl` / `cur_usl` を
  採ったファイル**のロットとプログラム版です（8-2 の `ref_lot_id` /
  `latest_job_name` / `latest_job_rev` を置き換えます）。
- `SPEC_FROM_OLDER_LOT` — 基準ロットにそのテストの有効なリミットが無く、
  `spec_lot_id` まで遡って採りました。原因の切り分けは 8-7（対応ズレ）と
  8-6（リミットの揺れ）で行います。
- `NAME_VARIES` — その `test_num` が対象ロットの中で複数のテスト名を持っています。
  表示している `test_name` は「名前を持つ最も新しいファイル」のものです。どの
  ファイルにも名前が無ければ `NULL` になります（8-2 は `ANY_VALUE` なので空文字が
  出ることがあります）。
- `LOW_SAMPLE` と `params.min_n` は廃止しました（母集団の大小は `n` を直接見れば
  分かるため）。8-2 には残っています。
- `NOT_IN_LATEST_LOT` は出ません（遡って埋めるため）。`NO_BASELINE` は、母集団の
  どのファイルにも有効なリミット（`lo < hi`）が無いときだけの保険で、`base` の
  フィルタをそのまま使う限り出ません。
- それ以外の列・フラグ・読み方・既知の限界は 8-2 と同じです。キーは `test_num` の
  ままなので、8-3（生データ）と 8-4（CSV 検証）もそのまま使えます。

> [!NOTE]
> 8-4 の `n_newly_fail` は現行スペックを基準ロットから採ります。8-2-1 と数字を
> 揃えたい場合は、8-4 の `latest_lot` / `current_spec` を上の ②〜④ で置き換えて
> ください（8-4 の `base` に `lot_id` / `wafer_id` / `retest_num` / `lo_limit` /
> `hi_limit` を持たせる必要があります）。

### 8-2-2. 8-2 の派生 — `test_name` で集計した素データ（複数テストプログラム対応）

集約キーを `test_num` から**テスト名**に変えて、改番（同じテストが版によって別の
`test_num` になる）をまたいで 1 本の分布にまとめます。**複数の試験プログラムを
同時に対象にできます。**

**判定はしません。** Cp / Cpk・現行スペック・新リミット候補・丸めは入れず、
`n` / `mean` / `sigma` / `min` / `max` を生の値で返すだけです。判定込みで見たい
場合は 8-2 / 8-2-1 を使ってください。

> [!WARNING]
> **名前が同じだけの別テストも統合します。** STDF の `TEST_TXT` に一意性の保証は
> ありません。**使う前に 8-7 の ③' で、番号ごとの版と期間が重なっていないことを
> 確認してください。** 重なっていれば改番ではなく別テストです。

**プログラムの指定**

`job_names` / `job_revs` / `job_pairs` に**カンマ区切りの文字列**で書きます（前後の
空白は無視。1 つだけならそのまま）。3 つとも AND で効き、`NULL` なら絞りません。
使える値は 1-1 / 1-2 のクエリで確認できます。

| params | 書き方 | 意味 |
|---|---|---|
| `job_names` | `CAST('PROG_A,PROG_B' AS VARCHAR)` | プログラム名で絞る |
| `job_revs` | `CAST('Rev09_02_00,Rev10_00_00' AS VARCHAR)` | 版で絞る |
| `job_pairs` | `CAST('PROG_A/Rev09_02_00' AS VARCHAR)` | **名前と版の組**で厳密に絞る |

`job_names` と `job_revs` を別々に指定すると `PROG_A/Rev05` と `PROG_B/Rev05` の
ような意図しない組み合わせも入ります（8-6 の原因 1）。狙った版だけを集めるなら
`job_pairs` を使ってください。配列リテラル（`['Rev09_02_00']`）は不要です。

母集団は `lots` ではなく **`runs`（ファイル単位）**で絞ります。`lots.job_name` /
`job_rev` はロット内で最も新しいランの値なので、ロット内でプログラムが変わって
いるロット（`lots.job_mixed`）では版を取り違えるためです。

**キーの決め方**

`test_name` をそのままキーにすると、`TEST_TXT` が空のファイルが丸ごと母集団から
落ちます（`parser.py` はファイル内で最初の PTR / MPR から名前を 1 回だけ採るので、
そこに名前が無ければ**そのファイル全体が空名**になります）。そこで**先に
`test_num` → 代表名**（名前を持つ最も新しいファイルの名前）を決め、それをキーに
集計します。これで空名のファイルも `test_num` 経由でぶら下がります。名前が一度も
無い `test_num` はキーが `#1234` になります。名前の正規化は `UPPER(TRIM(...))`
だけです。

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'          AS product,
           'CP'                    AS test_category,  -- 必ず指定（8-2 の IMPORTANT）
           'CP1'                   AS sub_process,    -- 必ず指定
           -- 試験プログラムの指定。カンマ区切りで複数書ける（前後の空白は無視。
           -- 1 つだけならそのまま書く）。3 つとも AND で効き、NULL なら絞らない
           CAST(NULL AS VARCHAR)   AS job_names,      -- 例 CAST('PROG_A,PROG_B' AS VARCHAR)
           CAST(NULL AS VARCHAR)   AS job_revs,       -- 例 CAST('Rev09_02_00,Rev10_00_00' AS VARCHAR)
           CAST(NULL AS VARCHAR)   AS job_pairs,      -- 例 CAST('PROG_A/Rev09_02_00' AS VARCHAR)
           CAST(NULL AS VARCHAR)   AS test_name_like, -- 例 CAST('%IDD%' AS VARCHAR)
           CAST(NULL AS VARCHAR)   AS exclude_lot_pattern
),

-- ① プログラム指定をリストへ開く。'A, B' → ['A','B']。NULL は NULL のまま
job_filter AS (
    SELECT list_transform(string_split(job_names, ','), lambda x: TRIM(x)) AS job_names,
           list_transform(string_split(job_revs,  ','), lambda x: TRIM(x)) AS job_revs,
           list_transform(string_split(job_pairs, ','), lambda x: TRIM(x)) AS job_pairs
    FROM params
),

-- ② 対象ラン。lots ではなく runs（ファイル単位）で絞るので、ロット内で
--    プログラムが変わっていても（lots.job_mixed）版を取り違えない
target_runs AS (
    SELECT r.lot_id, r.wafer_id, r.retest_num, r.start_time
    FROM runs r CROSS JOIN params pa CROSS JOIN job_filter jf
    WHERE r.product       = pa.product
      AND r.test_category = pa.test_category
      AND r.sub_process   = pa.sub_process
      AND (jf.job_names IS NULL OR list_contains(jf.job_names, r.job_name))
      AND (jf.job_revs  IS NULL OR list_contains(jf.job_revs,  r.job_rev))
      AND (jf.job_pairs IS NULL
           OR list_contains(jf.job_pairs, CONCAT_WS('/', r.job_name, r.job_rev)))
      AND (pa.exclude_lot_pattern IS NULL
           OR r.lot_id NOT LIKE pa.exclude_lot_pattern)
),

-- ③ 母集団。フィルタは 8-2 と同じ
base AS (
    SELECT tr.start_time,
           td.lot_id, td.wafer_id, td.retest_num,
           td.test_num, td.test_name, td.units, td.result, td.passed
    FROM test_data_final td CROSS JOIN params pa
    JOIN target_runs tr USING (lot_id, wafer_id, retest_num)
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.rec_type IN ('PTR', 'MPR')
      -- join だけでは Parquet のパーティション枝刈りが効かないので明示する
      AND td.lot_id IN (SELECT lot_id FROM target_runs)
      AND (pa.test_name_like IS NULL OR td.test_name ILIKE pa.test_name_like)
      AND td.result IS NOT NULL   AND isfinite(td.result)
      AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
      AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
      AND td.lo_limit < td.hi_limit   -- リミット無しテストの (0,0) もここで落ちる
      -- 単位は V / A 系のみ。全テストを対象にするならこの 1 行を削除
      AND regexp_matches(UPPER(TRIM(td.units)), '^.?[VA]$')
),

-- ④ ファイル × test_num の名前。parser.py はファイル内で最初に出てきた
--    PTR / MPR から名前を 1 回だけ採るので、ファイル内では定数（8-6 参照）
file_names AS (
    SELECT test_num, lot_id, wafer_id, retest_num,
           ANY_VALUE(UPPER(TRIM(test_name))) AS name_key,
           ANY_VALUE(start_time)             AS start_time
    FROM base
    GROUP BY ALL
),

-- ⑤ test_num → 代表名 = 「名前を持つ最も新しいファイル」の名前。
--    空名のファイルは候補から外すので、TEST_TXT が空でも母集団は落ちない
name_of_num AS (
    SELECT test_num, name_key
    FROM file_names
    WHERE NULLIF(name_key, '') IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
                PARTITION BY test_num
                ORDER BY start_time DESC, lot_id DESC,
                         wafer_id DESC, retest_num DESC) = 1
)

-- ⑥ 代表名で集計。値は丸めずそのまま返す
SELECT
    COALESCE(nn.name_key, '#' || CAST(b.test_num AS VARCHAR)) AS test_name,
    ANY_VALUE(b.units)                       AS units,
    COUNT(*)                                 AS n,
    COUNT(*) FILTER (WHERE b.passed = 'F')   AS fail_n,
    AVG(b.result)                            AS mean,
    STDDEV_SAMP(b.result)                    AS sigma,
    MIN(b.result)                            AS min_val,
    MAX(b.result)                            AS max_val
FROM base b
LEFT JOIN name_of_num nn USING (test_num)
GROUP BY 1
ORDER BY 1;
```

**出力**

| 列 | 意味 |
|---|---|
| `test_name` | 代表名。名前が一度も無ければ `#1234` |
| `units` | 単位（母集団内のいずれか 1 つ） |
| `n` / `fail_n` | 測定数と、テスタが fail と判定した数 |
| `mean` / `sigma` / `min_val` / `max_val` | 統計値。`sigma` は `STDDEV_SAMP`（`n` = 1 なら `NULL`） |

丸めていません（`DOUBLE` のまま）。`fail_n` はテスタが**各ランのリミット**で
判定した結果なので、版やロットをまたぐと複数基準の混ぜ物になります。母集団は
全ダイで、全ロットプールの σ なので厳密には Ppk 相当です。

### 8-2-3. 確認用 — CSV のテスト名リストで生データを取得（複数テストプログラム対応）

CSV に列挙した `test_name` に該当する測定行を、そのまま返します。8-5 と同じ形式で、
違いは**母集団を `lots` ではなく `runs`（ファイル単位）で絞る**ことです。プログラム版を
カンマ区切りで複数指定できるので、`job_rev` が複数あるデータでもまとめて取れます。
`params` は 8-2-2 と同じ値を入れてください（同じロット・ウェーハが対象になります）。

改番されていても**名前が同じなら新旧どちらの `test_num` の行も入ります**。各行に
`lot_id` / `wafer_id` / `job_name` / `job_rev` が付くので、対象のロット / ウェーハ /
テストプログラムの確認にも使えます（下記「対象ランだけ見る」）。

> [!WARNING]
> 母集団は測定 1 行 = 1 レコードです。CSV に挙げるテスト数が多いほど行数が増えます。
> 件数が多いときは `COPY (...) TO 'check.csv' (HEADER)` で CSV に落としてください。

**入力 CSV（`test_list.csv`）の形式**

読むのは `test_name` 列だけです。他の列（8-2-2 の出力ならそのまま）があっても
無視されます。

```csv
test_name
ILEAK
VDD_MIN
```

> [!IMPORTANT]
> - 突合は `UPPER(TRIM(...))` をかけた**完全一致**です。大文字小文字と前後の空白は
>   吸収されますが、それ以外の表記違いは拾えません。8-2-2 の出力 CSV から
>   `test_name` 列をそのまま持ってくるのが確実です。
> - 保存形式は「CSV UTF-8」、列名は小文字で完全一致。

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'          AS product,
           'CP'                    AS test_category,  -- 8-2-2 と同じ値にする
           'CP1'                   AS sub_process,    -- 8-2-2 と同じ値にする
           CAST(NULL AS VARCHAR)   AS job_names,      -- 8-2-2 と同じ値にする
           CAST(NULL AS VARCHAR)   AS job_revs,       -- 8-2-2 と同じ値にする
           CAST(NULL AS VARCHAR)   AS job_pairs,      -- 8-2-2 と同じ値にする
           CAST(NULL AS VARCHAR)   AS exclude_lot_pattern
),

-- ① プログラム指定をリストへ開く（8-2-2 と同一）
job_filter AS (
    SELECT list_transform(string_split(job_names, ','), lambda x: TRIM(x)) AS job_names,
           list_transform(string_split(job_revs,  ','), lambda x: TRIM(x)) AS job_revs,
           list_transform(string_split(job_pairs, ','), lambda x: TRIM(x)) AS job_pairs
    FROM params
),

-- ② 対象ラン（8-2-2 と同一。ダンプに出すため job_name / job_rev も持つ）。
--    lots ではなく runs で絞るので、ロット内でプログラムが変わっていても
--    （lots.job_mixed）版を取り違えない
target_runs AS (
    SELECT r.lot_id, r.wafer_id, r.retest_num, r.start_time,
           r.job_name, r.job_rev
    FROM runs r CROSS JOIN params pa CROSS JOIN job_filter jf
    WHERE r.product       = pa.product
      AND r.test_category = pa.test_category
      AND r.sub_process   = pa.sub_process
      AND (jf.job_names IS NULL OR list_contains(jf.job_names, r.job_name))
      AND (jf.job_revs  IS NULL OR list_contains(jf.job_revs,  r.job_rev))
      AND (jf.job_pairs IS NULL
           OR list_contains(jf.job_pairs, CONCAT_WS('/', r.job_name, r.job_rev)))
      AND (pa.exclude_lot_pattern IS NULL
           OR r.lot_id NOT LIKE pa.exclude_lot_pattern)
),

-- ③ 対象テスト名（重複除去）。8-2-2 の test_name は UPPER(TRIM(...)) 済みなので
--    ここでも同じ正規化をかけて突き合わせる。パスは定数のみ
test_list AS (
    SELECT DISTINCT UPPER(TRIM(test_name)) AS test_key
    FROM read_csv('test_list.csv', header = true)
)

-- ④ 該当する測定行をそのまま返す（条件は 8-2-2 の base と同じ）
SELECT
    td.test_name,
    td.test_num,
    td.units,
    td.lot_id,
    td.wafer_id,
    td.retest_num,
    tr.job_name,
    tr.job_rev,
    tr.start_time,
    td.x_coord,
    td.y_coord,
    td.part_txt,
    td.rec_type,
    td.exec_seq,          -- ループ計測の識別（同一ダイ・同一 test_num で複数行）
    td.result,
    td.lo_limit,
    td.hi_limit,
    td.passed AS test_passed
FROM test_data_final td
CROSS JOIN params pa
JOIN target_runs tr USING (lot_id, wafer_id, retest_num)
WHERE UPPER(TRIM(td.test_name)) IN (SELECT test_key FROM test_list)
  AND td.product       = pa.product
  AND td.test_category = pa.test_category
  AND td.sub_process   = pa.sub_process
  AND td.rec_type IN ('PTR', 'MPR')
  AND td.lot_id IN (SELECT lot_id FROM target_runs)
  AND td.result IS NOT NULL   AND isfinite(td.result)
  AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
  AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
  AND td.lo_limit < td.hi_limit
  AND regexp_matches(UPPER(TRIM(td.units)), '^.?[VA]$')
ORDER BY td.test_name, td.lot_id, td.wafer_id, td.x_coord, td.y_coord, td.exec_seq;
```

**出力列**

| 列 | 意味 |
|---|---|
| `test_name` / `test_num` | そのファイルが持っていた名前と番号。**改番をまたぐと同じ名前に複数の番号が出ます** |
| `lot_id` / `wafer_id` / `retest_num` | ファイルの識別子。FT は `wafer_id` が空 |
| `job_name` / `job_rev` / `start_time` | **そのランの**テストプログラムと開始時刻 |
| `x_coord` / `y_coord` / `part_txt` | ダイの位置（CP）/ パッケージの 2D バーコード（FT） |
| `exec_seq` | ループ計測の識別（同一ダイ・同一 `test_num` で複数行になる場合） |
| `result` / `lo_limit` / `hi_limit` / `test_passed` | 測定値と、そのランで適用されたリミット・テスタ判定 |

> [!NOTE]
> `test_name` で直接引くので、**`TEST_TXT` が空のファイルの行は入りません**
> （`parser.py` はファイルごとに最初の PTR から名前を 1 回だけ採るため、そこに
> 名前が無いとそのファイル全体が空名になります）。8-2-2 は `test_num` 経由で
> それも拾うので、そういうテストでは 8-2-2 の `n` の方が多くなります。名前が
> 途中で変わったテストも、旧名を CSV に併記しないと過去分は入りません。
> どちらが起きているかは 8-7 で確認できます。

**取りこぼしの確認**

CSV にあるが母集団に 1 行も無かったテスト名（表記違い、単位が V/A 系以外、
リミット未定義など）は、結果に含まれず**サイレントに消えます**。

```sql
SELECT tl.test_name
FROM (SELECT DISTINCT UPPER(TRIM(test_name)) AS test_name
      FROM read_csv('test_list.csv', header = true)) tl
WHERE NOT EXISTS (
    SELECT 1 FROM (/* ↑ 8-2-3 のクエリを貼る。末尾の ; は外す */) d
    WHERE UPPER(TRIM(d.test_name)) = tl.test_name
);
```

**対象ランだけ見る**（lot / wafer / テストプログラムの確認）

```sql
SELECT DISTINCT lot_id, wafer_id, retest_num, job_name, job_rev, start_time
FROM (/* ↑ 8-2-3 のクエリを貼る。末尾の ; は外す */) dump
ORDER BY start_time, lot_id, wafer_id;
```

`job_name` / `job_rev` が 2 種類以上出れば、複数版をまたいでいます。1 版に絞るなら
`job_pairs` に `'PROG_A/Rev09_02_00'` のように組で指定します。同じロットの中で
ウェーハごとに版が違えば、それが `lots.job_mixed` です。

**CSV に落とす**

```sql
COPY (/* ↑ 8-2-3 のクエリをそのまま貼る */) TO 'check.csv' (HEADER, DELIMITER ',');
```

### 8-3. 確認用 — 8-2 と同じ母集団の生データ取得

8-2 の集計値（`n` / `mean` / `sigma` / `fail_n`）を手元で検算するための、**行レベルの
ダンプ**です。`params` / `target_lots` と `base` の条件は 8-2 と**一字一句同じ**なので、
同じパラメータを入れれば必ず同じ母集団になります。

> [!WARNING]
> 母集団は測定 1 行 = 1 レコードです。工程まるごとだと数千万行になり得るので、
> **`test_name_like` で対象を絞ってください**。件数が多いときは
> `COPY (...) TO 'check.csv' (HEADER)` で CSV に落とします。

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'         AS product,
           'CP'                   AS test_category,
           'CP1'                  AS sub_process,
           -- 確認したいテスト。8-2 の test_name 列から拾う。NULL で全テスト（重い）
           CAST('%VTH%' AS VARCHAR) AS test_name_like,
           CAST(NULL AS VARCHAR)  AS job_name,
           CAST(NULL AS VARCHAR)  AS job_rev,
           CAST(NULL AS VARCHAR)  AS exclude_lot_pattern
),

-- ⓪ 対象ロット（8-2 と同じ）
target_lots AS (
    SELECT l.lot_id, l.job_name, l.job_rev, l.start_time
    FROM lots l CROSS JOIN params pa
    WHERE l.product       = pa.product
      AND l.test_category = pa.test_category
      AND l.sub_process   = pa.sub_process
      AND (pa.job_name IS NULL OR l.job_name = pa.job_name)
      AND (pa.job_rev  IS NULL OR l.job_rev  = pa.job_rev)
      AND (pa.exclude_lot_pattern IS NULL
           OR l.lot_id NOT LIKE pa.exclude_lot_pattern)
)

-- ① 母集団（8-2 の base と同じ条件）
SELECT
    td.lot_id,
    td.wafer_id,
    td.x_coord,
    td.y_coord,
    td.part_txt,
    tl.job_name,
    tl.job_rev,
    td.test_num,
    td.test_name,
    td.units,
    td.rec_type,
    td.exec_seq,          -- ループ計測の識別（同一ダイ・同一 test_num で複数行）
    td.result,
    td.lo_limit,
    td.hi_limit,
    td.passed AS test_passed
FROM test_data_final td
JOIN target_lots tl ON tl.lot_id = td.lot_id
CROSS JOIN params pa
WHERE td.product       = pa.product
  AND td.test_category = pa.test_category
  AND td.sub_process   = pa.sub_process
  AND td.rec_type IN ('PTR', 'MPR')
  AND (pa.test_name_like IS NULL OR td.test_name ILIKE pa.test_name_like)
  AND td.result IS NOT NULL   AND isfinite(td.result)
  AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
  AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
  AND td.lo_limit < td.hi_limit
  AND regexp_matches(UPPER(TRIM(td.units)), '^.?[VA]$')
ORDER BY td.test_num, td.lot_id, td.wafer_id, td.x_coord, td.y_coord, td.exec_seq;
```

**8-2 の集計値との突合**

上のクエリを `dump` として、次を回すと 8-2 の `n` / `mean` / `sigma` / `fail_n` が
再現します。値が合わなければ、どちらかのパラメータがずれています。
**貼り付けるときは末尾の `;` を外してください**（サブクエリ内では構文エラーになります）。

```sql
SELECT
    test_num,
    COUNT(*)                                  AS n,
    COUNT(*) FILTER (WHERE test_passed = 'F') AS fail_n,
    -- 微小電流（1e-6 〜 1e-9）が 0 に潰れないよう、桁数は値のスケールに追従させる
    ROUND(AVG(result), GREATEST(6, 6 - CAST(FLOOR(LOG10(
        NULLIF(ABS(AVG(result)), 0))) AS INTEGER)))         AS mean,
    ROUND(STDDEV_SAMP(result), GREATEST(6, 6 - CAST(FLOOR(LOG10(
        NULLIF(STDDEV_SAMP(result), 0))) AS INTEGER)))      AS sigma
FROM (/* ↑ 8-3 のクエリをそのまま貼る */) dump
GROUP BY test_num
ORDER BY test_num;
```

**CSV に落とす**

```sql
COPY (/* ↑ 8-3 のクエリをそのまま貼る */) TO 'check.csv' (HEADER, DELIMITER ',');
```

**外れ値ダイの特定**

上の出力を `result` でソートすれば、**先頭行と末尾行が `min_val` / `max_val` の
該当ダイ**です（`lot_id` / `wafer_id` / `x_coord` / `y_coord` が同じ行に出ています）。
CSV に落として Excel でソートするか、`ORDER BY td.result` に変えてください。特定の
ウェーハの外周に固まっていればプローブ接触、ロット・ウェーハに散っていれば分布の裾
です。

### 8-4. 手直しした spec を CSV で戻して検証

8-2 の新リミット候補を**手で整えた結果**を CSV で読み戻し、8-2 と同じ母集団に当てて
影響を確認します。DuckDB が CSV を直接読めるので、コード追加は不要です。

```
8-2 → COPY で CSV 出力
        ↓ Excel で編集（丸め / データシート整合 / 外れ値の手当て）
      spec_review.csv   列: test_num, rev_lsl, rev_usl   ← 手直し後
        ↓
8-4 → 同じ母集団に当てて cpk_rev / fail 件数 / 新たに落ちるダイ数を出す
```

**現行スペックは 8-2 と同じく基準ロット（`start_time` 最大）のリミット**です。
`n_newly_fail` は「現行では通っていたか」の判定にこれを使います。データシートとの
突き合わせ（`SPEC_DIFF`）は 8-2 側で見てください。

**手順 1 — 候補を CSV に出す**

```sql
COPY (/* ↑ 8-2 のクエリを貼る。末尾の ; は外す */)
TO 'spec_candidate.csv' (HEADER, DELIMITER ',');
```

**手順 2 — Excel で手直し**

`new_lsl` / `new_usl` を編集し、**列名を `rev_lsl` / `rev_usl` に変えて**
`spec_review.csv` として保存します。読み込むのは次の 3 列だけです。

| 列名 | 型 | 内容 |
|---|---|---|
| `test_num` | 整数 | 8-2 の `test_num`。ここで突合する |
| `rev_lsl` | 数値 | 手直し後の下限 |
| `rev_usl` | 数値 | 手直し後の上限 |

`spec_review.csv` の中身（最小形）:

```csv
test_num,rev_lsl,rev_usl
1001,0.35,0.75
1002,38.4,569.0
1003,-1.06,-0.02
```

8-2 の出力をそのまま残して `new_lsl` / `new_usl` の**列名だけ**変えた形でも動きます
（余分な列は無視されます）:

```csv
test_num,test_name,units,n,cur_lsl,cur_usl,rev_lsl,rev_usl,flags
1001,Vth_N,V,4150,0.3,0.8,0.35,0.75,
1002,Idsat_N,UA,4150,200.0,400.0,38.4,569.0,
```

> [!IMPORTANT]
> - 保存形式は **「CSV UTF-8」**。Shift-JIS のままだと `test_name` が化けます。
> - **列名は小文字で完全一致**（`rev_lsl` / `rev_usl` / `test_num`）。`REV_LSL` や
>   `rev lsl` は認識されません。
> - `test_num` が指数表記（`1.23E+05`）にならないよう、セル書式は数値のままに。
> - **行を削れば「その test_num は検証対象外」**になり、`MISSING_IN_CSV` が付きます。
>   セルを空にした場合も同じ扱いです（`NULL` として読まれます）。
> - **同じ `test_num` の行を重複させないこと。** 重複していると `DUP_IN_CSV` が付き、
>   `rev_lsl` / `rev_usl` はそのうち 1 行が任意に採用されます。
> - `read_csv` のパスは DuckDB プロセスの作業ディレクトリ基準です。確実にするなら
>   絶対パス（Windows は `'C:/work/spec_review.csv'`、区切りは `/` でも動きます）。

**手順 3 — 検証**

`params` は **8-2 と同じ値を入れてください**（母集団が変わると数字の意味が変わります）。
`read_csv` のパスは定数でなければならないので、2 本とも直接書き換えます。

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'         AS product,
           'CP'                   AS test_category,
           'CP1'                  AS sub_process,
           CAST(1.33 AS DOUBLE)   AS target_cpk,
           CAST(NULL AS VARCHAR)  AS test_name_like,
           CAST(NULL AS VARCHAR)  AS job_name,
           CAST(NULL AS VARCHAR)  AS job_rev,
           CAST(NULL AS VARCHAR)  AS exclude_lot_pattern
),

-- 手直し後のスペック。パスは定数のみ（params には入れられない）
--   GROUP BY で test_num ごと 1 行に潰している。手編集で同じ test_num が重複すると
--   join で母集団が二重になり n が倍になるため。重複は csv_rows > 1 = DUP_IN_CSV で出す
review AS (
    SELECT CAST(test_num AS BIGINT) AS test_num,
           ANY_VALUE(CAST(rev_lsl AS DOUBLE)) AS rev_lsl,
           ANY_VALUE(CAST(rev_usl AS DOUBLE)) AS rev_usl,
           COUNT(*)                           AS csv_rows
    FROM read_csv('spec_review.csv', header = true)
    GROUP BY 1
),

-- ⓪①②③ は 8-2 と同一
target_lots AS (
    SELECT l.lot_id, l.job_name, l.job_rev, l.start_time
    FROM lots l CROSS JOIN params pa
    WHERE l.product       = pa.product
      AND l.test_category = pa.test_category
      AND l.sub_process   = pa.sub_process
      AND (pa.job_name IS NULL OR l.job_name = pa.job_name)
      AND (pa.job_rev  IS NULL OR l.job_rev  = pa.job_rev)
      AND (pa.exclude_lot_pattern IS NULL
           OR l.lot_id NOT LIKE pa.exclude_lot_pattern)
),
base AS (
    SELECT td.test_num, td.test_name, td.units, td.result, td.passed
    FROM test_data_final td CROSS JOIN params pa
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.rec_type IN ('PTR', 'MPR')
      AND td.lot_id IN (SELECT lot_id FROM target_lots)
      AND (pa.test_name_like IS NULL OR td.test_name ILIKE pa.test_name_like)
      AND td.result IS NOT NULL   AND isfinite(td.result)
      AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
      AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
      AND td.lo_limit < td.hi_limit
      AND regexp_matches(UPPER(TRIM(td.units)), '^.?[VA]$')
),
latest_lot AS (
    SELECT lot_id FROM (
        SELECT l.*, ROW_NUMBER() OVER (
                   ORDER BY l.start_time DESC, l.lot_id DESC) AS rn
        FROM target_lots l
    ) WHERE rn = 1
),
-- 現行スペック = 基準ロットのリミット（8-2 と同じ）
current_spec AS (
    SELECT td.test_num,
           ANY_VALUE(td.lo_limit) AS cur_lsl,
           ANY_VALUE(td.hi_limit) AS cur_usl
    FROM test_data_final td CROSS JOIN params pa
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.lot_id        = (SELECT lot_id FROM latest_lot)
      AND td.rec_type IN ('PTR', 'MPR')
      AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
      AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
      AND td.lo_limit < td.hi_limit
    GROUP BY ALL
),

-- 手直し後リミットを同じ母集団に当てる
agg AS (
    SELECT b.test_num,
           ANY_VALUE(b.test_name) AS test_name,
           ANY_VALUE(b.units)     AS units,
           COUNT(*)               AS n,
           AVG(b.result)          AS mean,
           STDDEV_SAMP(b.result)  AS sigma,
           MIN(b.result)          AS min_val,
           MAX(b.result)          AS max_val,
           ANY_VALUE(cs.cur_lsl)  AS cur_lsl,
           ANY_VALUE(cs.cur_usl)  AS cur_usl,
           ANY_VALUE(r.rev_lsl)   AS rev_lsl,
           ANY_VALUE(r.rev_usl)   AS rev_usl,
           ANY_VALUE(r.csv_rows)  AS csv_rows,
           -- 現行スペックでの fail（テスタ判定）
           COUNT(*) FILTER (WHERE b.passed = 'F') AS fail_n_cur,
           -- 手直し後リミットを当てたときの fail
           COUNT(*) FILTER (WHERE b.result < r.rev_lsl
                              OR b.result > r.rev_usl) AS fail_n_rev,
           -- 現行では通るが手直し後は落ちる = 締めたことによる実害
           COUNT(*) FILTER (WHERE b.result >= cs.cur_lsl AND b.result <= cs.cur_usl
                              AND (b.result < r.rev_lsl
                                OR b.result > r.rev_usl)) AS n_newly_fail
    FROM base b
    LEFT JOIN review r       USING (test_num)
    LEFT JOIN current_spec cs USING (test_num)
    GROUP BY b.test_num
),
judged AS (
    SELECT a.* EXCLUDE (fail_n_rev, n_newly_fail), pa.target_cpk,
           -- CSV に無いテストは 0 件ではなく NULL（「影響なし」と誤読しないため）
           CASE WHEN a.rev_lsl IS NULL OR a.rev_usl IS NULL
                THEN NULL ELSE a.fail_n_rev   END AS fail_n_rev,
           -- n_newly_fail は現行スペックとの差分なので、基準ロット側が
           -- 欠けていても NULL（0 = 実害なし と読めてしまうため）
           CASE WHEN a.rev_lsl IS NULL OR a.rev_usl IS NULL
                  OR a.cur_lsl IS NULL OR a.cur_usl IS NULL
                THEN NULL ELSE a.n_newly_fail END AS n_newly_fail,
           LEAST((a.rev_usl - a.mean) / (3 * a.sigma),
                 (a.mean - a.rev_lsl) / (3 * a.sigma)) AS cpk_rev,
           -- 表示桁数（理由は 8-2 の disp_digits と同じ）
           GREATEST(6, 6 - CAST(FLOOR(LOG10(LEAST(
               NULLIF(ABS(a.mean), 0), a.sigma))) AS INTEGER)) AS disp_digits
    FROM agg a CROSS JOIN (SELECT target_cpk FROM params) pa
)

SELECT
    test_num, test_name, units, n,
    ROUND(mean, disp_digits)    AS mean,
    ROUND(sigma, disp_digits)   AS sigma,
    ROUND(min_val, disp_digits) AS min_val,
    ROUND(max_val, disp_digits) AS max_val,
    ROUND(cur_lsl, disp_digits) AS cur_lsl,
    ROUND(cur_usl, disp_digits) AS cur_usl,
    rev_lsl, rev_usl,
    ROUND(cpk_rev, 3) AS cpk_rev,
    fail_n_cur, fail_n_rev, n_newly_fail,
    ROUND(1000000.0 * fail_n_rev / NULLIF(n, 0), 1) AS fail_ppm_rev,
    CONCAT_WS(',',
        CASE WHEN rev_lsl IS NULL OR rev_usl IS NULL THEN 'MISSING_IN_CSV'   END,
        CASE WHEN cur_lsl IS NULL OR cur_usl IS NULL THEN 'NO_CURRENT_SPEC'  END,
        CASE WHEN csv_rows > 1                       THEN 'DUP_IN_CSV'       END,
        CASE WHEN rev_lsl >= rev_usl                 THEN 'INVERTED'         END,
        CASE WHEN min_val < rev_lsl
               OR max_val > rev_usl                  THEN 'OUTSIDE_MEASURED' END,
        CASE WHEN cpk_rev < target_cpk               THEN 'CPK_SHORT'        END
    ) AS flags
FROM judged
ORDER BY n_newly_fail DESC, cpk_rev NULLS FIRST, test_num;
```

**読み方**

- `n_newly_fail` — 現行スペックでは通っていたのに手直し後リミットでは落ちるダイ数。
  **締めたときの歩留り影響そのもの**なので、降順に並べています。`0` なら実害なし。
- `fail_n_rev` / `fail_ppm_rev` — 手直し後リミットを実測に当てた fail 件数・ppm。
  `fail_n_cur`（テスタが実際に落とした数）と比べて、緩めたのか締めたのかが分かります。
- `cpk_rev` — 手直し後リミットでの Cpk。`CPK_SHORT` は 8-2 の目的（1.33 確保）を
  満たしていないという意味です。
- `flags`
  - `MISSING_IN_CSV` — 母集団にはあるが CSV に無い（手直し漏れ、または意図的に除外）。
    このとき `fail_n_rev` / `n_newly_fail` は `0` ではなく `NULL` になります
  - `NO_CURRENT_SPEC` — 基準ロットにその `test_num` が無い（新規追加テストなど）。
    比較対象が無いので `n_newly_fail` は `NULL` になります
  - `DUP_IN_CSV` — `spec_review.csv` に同じ `test_num` の行が複数ある。どの値が使われたか不定なので
    CSV を直して再実行してください
  - `INVERTED` — `rev_lsl >= rev_usl`。Excel での編集ミス
  - `OUTSIDE_MEASURED` — 実測の `min_val` / `max_val` が手直し後リミットの外。
    `n_newly_fail` と合わせて、落とす気があるのか確認してください
  - `CPK_SHORT` — `cpk_rev < target_cpk`

**新たに落ちるダイの内訳**

`n_newly_fail` が付いたテストについて、どのウェーハのどの座標かを見るには、8-3 の
ダンプに同じ CSV を join します。

```sql
WITH review AS (
    SELECT CAST(test_num AS BIGINT) AS test_num,
           CAST(rev_lsl AS DOUBLE)  AS rev_lsl,
           CAST(rev_usl AS DOUBLE)  AS rev_usl
    FROM read_csv('spec_review.csv', header = true)
)
SELECT d.lot_id, d.wafer_id, d.x_coord, d.y_coord, d.part_txt,
       d.test_num, d.test_name, d.result,
       d.lo_limit, d.hi_limit, r.rev_lsl, r.rev_usl
FROM (/* ↑ 8-3 のクエリを貼る。末尾の ; は外す */) d
JOIN review r USING (test_num)
WHERE d.result BETWEEN d.lo_limit AND d.hi_limit      -- 現行では通っている
  AND (d.result < r.rev_lsl OR d.result > r.rev_usl)  -- 手直し後は落ちる
ORDER BY d.test_num, d.lot_id, d.wafer_id;
```

判定は行が持つリミット（そのロットで実際に適用された値）です。`LIMIT_CHANGED` の
テストでは、8-4 本体の `n_newly_fail`（基準ロットのリミット基準）と行数が
ずれることがあります。

### 8-5. 確認用 — CSV のテスト名リストで生データをまとめて取得

8-3 は 1 パターンずつしか絞れませんが、こちらは **CSV に列挙した複数の `test_name`**
をまとめて対象にします。8-2 / 8-4 の出力 CSV（`test_name` 列がある）をそのまま
使い回せます。母集団の条件（`params` / `target_lots` / `base` 相当）は 8-2 / 8-3 と
同じです。

> [!WARNING]
> 母集団は測定 1 行 = 1 レコードです。CSV に挙げるテスト数が多いほど行数が増えます。
> 件数が多いときは `COPY (...) TO 'check.csv' (HEADER)` で CSV に落としてください。

**入力 CSV（`test_list.csv`）の形式**

読むのは `test_name` 列だけです。他の列（8-2 / 8-4 の出力ならそのまま）があっても
無視されます。

```csv
test_name
Vth_N
Idsat_N
Leakage
```

> [!IMPORTANT]
> - `test_name` は**完全一致**です（8-3 の `ILIKE` のようなあいまい検索はしません）。
>   `test_data_final.test_name` の表記と 1 文字でも違うと拾えません。8-2 の出力
>   CSV から `test_name` 列をそのまま持ってくるのが確実です。
> - 保存形式は「CSV UTF-8」、列名は小文字で完全一致。

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'         AS product,
           'CP'                   AS test_category,
           'CP1'                  AS sub_process,
           CAST(NULL AS VARCHAR)  AS job_name,
           CAST(NULL AS VARCHAR)  AS job_rev,
           CAST(NULL AS VARCHAR)  AS exclude_lot_pattern
),

-- ⓪ 対象ロット（8-2 / 8-3 と同じ）
target_lots AS (
    SELECT l.lot_id, l.job_name, l.job_rev, l.start_time
    FROM lots l CROSS JOIN params pa
    WHERE l.product       = pa.product
      AND l.test_category = pa.test_category
      AND l.sub_process   = pa.sub_process
      AND (pa.job_name IS NULL OR l.job_name = pa.job_name)
      AND (pa.job_rev  IS NULL OR l.job_rev  = pa.job_rev)
      AND (pa.exclude_lot_pattern IS NULL
           OR l.lot_id NOT LIKE pa.exclude_lot_pattern)
),

-- 対象テスト名（重複除去）。パスは定数のみ
test_list AS (
    SELECT DISTINCT test_name FROM read_csv('test_list.csv', header = true)
)

-- ① 母集団（8-2 の base と同じ条件。test_name_like の代わりに CSV の IN で絞る）
SELECT
    td.lot_id,
    td.wafer_id,
    td.x_coord,
    td.y_coord,
    td.part_txt,
    tl.job_name,
    tl.job_rev,
    td.test_num,
    td.test_name,
    td.units,
    td.rec_type,
    td.exec_seq,
    td.result,
    td.lo_limit,
    td.hi_limit,
    td.passed AS test_passed
FROM test_data_final td
JOIN target_lots tl ON tl.lot_id = td.lot_id
CROSS JOIN params pa
WHERE td.product       = pa.product
  AND td.test_category = pa.test_category
  AND td.sub_process   = pa.sub_process
  AND td.rec_type IN ('PTR', 'MPR')
  AND td.test_name IN (SELECT test_name FROM test_list)
  AND td.result IS NOT NULL   AND isfinite(td.result)
  AND td.lo_limit IS NOT NULL AND isfinite(td.lo_limit)
  AND td.hi_limit IS NOT NULL AND isfinite(td.hi_limit)
  AND td.lo_limit < td.hi_limit
  AND regexp_matches(UPPER(TRIM(td.units)), '^.?[VA]$')
ORDER BY td.test_num, td.lot_id, td.wafer_id, td.x_coord, td.y_coord, td.exec_seq;
```

CSV にあるが母集団に 1 行も無かったテスト名（表記違い・単位が V/A 系以外など）は、
結果に含まれず**サイレントに消えます**。取りこぼしがないか確認するには:

```sql
SELECT tl.test_name
FROM (SELECT DISTINCT test_name FROM read_csv('test_list.csv', header = true)) tl
WHERE NOT EXISTS (
    SELECT 1 FROM (/* ↑ 8-5 のクエリを貼る。末尾の ; は外す */) d
    WHERE d.test_name = tl.test_name
);
```

**CSV に落とす**

```sql
COPY (/* ↑ 8-5 のクエリをそのまま貼る */) TO 'check.csv' (HEADER, DELIMITER ',');
```

### 8-6. 確認用 — `LIMIT_CHANGED` の原因切り分け

8-2 の `limits_changed` / `LIMIT_CHANGED` が立ったときに、**本当にリミットが
変わったのか**を切り分けます。`job_rev` で絞っているのに立つ場合はまずこれを
実行してください。

**`limits_changed` が何を比べているか**

リミット・テスト名・単位は、`parser.py` が **1 ファイルにつき最初に出てきた
PTR / MPR から 1 回だけ**登録し（OPT_FLAG で「limit なし/無効」ならその limit は NULL に
して、後のレコードに有効な値があればそれで補完）、`storage.py` がその 1 個をそのファイルの
全行へコピーして書きます。つまり **1 ファイル内では `lo_limit` / `hi_limit` は必ず定数**で、
8-2 の

```sql
MIN(lo_limit) <> MAX(lo_limit) OR MIN(hi_limit) <> MAX(hi_limit)
```

が TRUE になるのは「**母集団の中に、最初の PTR のリミットが違うファイルが 2 本以上
ある**」ときだけです。母集団はロット × ウェーハ（＝ファイル）単位なので、**1 ロットの
中のウェーハ間**でも起こります。

**同じ `job_rev` でも立つ理由**（可能性の高い順）

| # | 原因 | 見分け方 |
|---|---|---|
| 1 | **`job_name` を指定していない** — 8-2 の `job_name` / `job_rev` は独立したフィルタなので、`PROG_A/Rev04` と `PROG_B/Rev04` が混ざる | 下のクエリの `jobs` 列に 2 つ以上出る |
| 2 | 同じ `test_num` がフローの**複数箇所で別リミット**で使われている。パーサは「ファイル内で最初の 1 個」を採るので、1 枚目のダイがどの分岐を通ったかで採用値が入れ替わる | `jobs` は 1 つ。少数のファイルだけ別の値 |
| 3 | パーサが **OPT_FLAG を見ていない**（`parser.py` は opt_flag を含む 4 バイトを読み飛ばして無条件に続く 4 バイトをリミットとして読む）。「このレコードのリミットは無効」と宣言した PTR が最初に来たファイルでは、無意味な値（多くは `0.0`）が入る | `variants` に `0.0` や `NULL` が混ざる |
| 4 | **rev を上げずにリミットだけ変えた** / リミットが外部の limit ファイル由来。`limits_changed` が本来検出したいケース | `jobs` は 1 つ。ロット単位できれいに 2 群に割れる |

```mermaid
flowchart TD
    Q["limits_changed = true"] --> J{"jobs 列に<br/>2 版以上ある?"}
    J -->|"はい"| C1["原因 1: 母集団の混在<br/>→ 8-2 の params に job_name も入れる"]
    J -->|"いいえ"| Z{"variants に<br/>0.0 / NULL がある?"}
    Z -->|"はい"| C3["原因 3: OPT_FLAG 無視<br/>→ その値は現行スペックではない"]
    Z -->|"いいえ"| S{"ロット単位で<br/>きれいに割れる?"}
    S -->|"はい"| C4["原因 4: 本物のリミット変更<br/>→ 基準ロット側が正"]
    S -->|"いいえ"| C2["原因 2: 同一 test_num の使い回し<br/>→ フローを確認"]
```

> [!NOTE]
> 8-2 の `base` と違い、このクエリは単位の正規表現も `lo_limit < hi_limit` も
> かけません。8-2 が黙って落としている `(0, 0)` や `NULL` のファイルを見るためです。
> `ANY_VALUE` を使えるのは、上記のとおり**値がファイル内で定数だから**です。

**① どのテストが何通りのリミットを持っているか**

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'         AS product,
           'CP'                   AS test_category,   -- 8-2 と同じ値にする
           'CP1'                  AS sub_process,     -- 8-2 と同じ値にする
           CAST(NULL AS VARCHAR)  AS job_name,        -- 例 'PROG_A'
           CAST(NULL AS VARCHAR)  AS job_rev,         -- 例 'Rev04'
           CAST(NULL AS VARCHAR)  AS exclude_lot_pattern
),

-- ⓪ 対象ロット（8-2 の target_lots と同一）
target_lots AS (
    SELECT l.lot_id, l.job_name, l.job_rev, l.start_time
    FROM lots l CROSS JOIN params pa
    WHERE l.product       = pa.product
      AND l.test_category = pa.test_category
      AND l.sub_process   = pa.sub_process
      AND (pa.job_name IS NULL OR l.job_name = pa.job_name)
      AND (pa.job_rev  IS NULL OR l.job_rev  = pa.job_rev)
      AND (pa.exclude_lot_pattern IS NULL
           OR l.lot_id NOT LIKE pa.exclude_lot_pattern)
),

-- ① ファイル（lot × wafer × retest）ごとに 1 行へ畳む。
--    値はファイル内で定数なので ANY_VALUE で厳密に取れる
per_file AS (
    SELECT td.test_num, td.lot_id, td.wafer_id, td.retest_num,
           ANY_VALUE(td.test_name) AS test_name,
           ANY_VALUE(td.units)     AS units,
           ANY_VALUE(td.lo_limit)  AS lo,
           ANY_VALUE(td.hi_limit)  AS hi
    FROM test_data_final td CROSS JOIN params pa
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.rec_type IN ('PTR', 'MPR')
      AND td.lot_id IN (SELECT lot_id FROM target_lots)
    GROUP BY ALL
),

-- ② リミット文字列。CONCAT は NULL を空文字として扱うので、
--    NULL を握りつぶさないよう明示的に 'NULL' へ落とす
labeled AS (
    SELECT p.*, tl.job_name, tl.job_rev,
           CONCAT(COALESCE(CAST(p.lo AS VARCHAR), 'NULL'), ' / ',
                  COALESCE(CAST(p.hi AS VARCHAR), 'NULL')) AS limit_pair
    FROM per_file p JOIN target_lots tl USING (lot_id)
)

SELECT test_num,
       ANY_VALUE(test_name)                AS test_name,
       COUNT(*)                            AS files,
       COUNT(DISTINCT limit_pair)          AS limit_variants,
       COUNT(DISTINCT test_name)           AS name_variants,
       string_agg(DISTINCT limit_pair, '  |  ')                       AS variants,
       string_agg(DISTINCT CONCAT_WS('/', job_name, job_rev), ', ')   AS jobs
FROM labeled
GROUP BY test_num
HAVING COUNT(DISTINCT limit_pair) > 1
    OR COUNT(DISTINCT test_name)  > 1
ORDER BY limit_variants DESC, name_variants DESC, test_num;
```

| 列 | 意味 |
|---|---|
| `files` | その test_num を含むファイル数（ロット × ウェーハ × リテスト） |
| `limit_variants` | リミットの種類数。2 以上なら 8-2 で `LIMIT_CHANGED` が立つ |
| `name_variants` | テスト名の種類数。2 以上なら `test_name` での突合は不可 |
| `variants` | `lo / hi` の実値。`0.0` や `NULL` が混ざれば原因 3 |
| `jobs` | 内訳の `job_name/job_rev`。2 つ以上なら原因 1 |

**② 気になった test_num を 1 本掘る**

`params` / `target_lots` / `per_file` / `labeled` は ① をそのまま貼り、末尾だけ
差し替えます。

```sql
SELECT limit_pair, job_name, job_rev, units,
       COUNT(*)                          AS files,
       string_agg(DISTINCT lot_id, ', ') AS lots,
       MIN(wafer_id)                     AS wafer_min,
       MAX(wafer_id)                     AS wafer_max
FROM labeled
WHERE test_num = 1234        -- ← ① で見つけた test_num
GROUP BY ALL
ORDER BY files DESC;
```

少数のファイルだけ違う値なら原因 2 か 3、ロット単位できれいに割れているなら
原因 4（本物のリミット変更）です。原因 1 なら 8-2 の `params` に `job_name` も
入れて絞り直してください。

---

### 8-7. 確認用 — `test_num` と `test_name` の対応ズレ（改番 / 名前の揺れ）

**同じテストプログラムでも `test_num` と `test_name` の対応は 1 : 1 とは限りません。**
8-2 で「同じテストが 2 行に割れる」「片方だけ現行スペックが入り、もう片方が空欄になる」の
原因はほぼこれです。ズレは 2 方向あります。

| 方向 | 何が起きているか | 8-2 での見え方 |
|---|---|---|
| **改番**（1 名前 → 複数 `test_num`） | 同じテストがロット / 版によって別の番号で流れている | 同じ `test_name` の行が 2 本。母集団（`n`）も割れる。基準ロットに無い側は現行スペックが空欄（8-2-1 なら `SPEC_FROM_OLDER_LOT`） |
| **名前の揺れ**（1 `test_num` → 複数名） | `TEST_TXT` が空だったり改版で変わったりする | 1 行のまま。表示名だけ揺れる（8-2-1 なら `NAME_VARIES`） |

**なぜ起きるか**（`parser.py` / `storage.py`）

リミット・テスト名・単位は **1 ファイル（lot × wafer × retest）につき最初に出てきた
PTR / MPR から 1 回だけ**採られ、そのファイルの全行にコピーされます。STDF の
`TEST_TXT` は任意フィールドなので、

- そのファイルの最初の 1 レコードに名前が無ければ、**そのファイル全体で名前が空**になる
- テスト番号の割り当てはプログラム側の都合で変わる（フローの差し替え、テスト追加時の
  採番、条件分岐で別番号を通る）

という理由で、**ロットごとに対応が変わり得ます**。`test_num` と `test_name` の
どちらも単独では安定キーになりません。

```mermaid
flowchart TD
    Q["8-2 で同じテストが<br/>2 行に割れている / 空欄がある"] --> A{"①' で<br/>同じ名前が複数の<br/>test_num を持つ?"}
    A -->|"はい"| R{"③' で<br/>版 / 期間が<br/>重なっていない?"}
    R -->|"重ならない"| C1["改番<br/>→ 8-2-2 で 1 本にまとめる<br/>or job_name / job_rev で母集団を絞る"]
    R -->|"重なる"| C2["別テストが同じ名前<br/>（フローの別箇所）<br/>→ まとめてはいけない"]
    A -->|"いいえ"| B{"②' で<br/>同じ test_num が<br/>複数の名前を持つ?"}
    B -->|"はい"| C3["名前の揺れ<br/>→ 突合は test_num で行う<br/>8-2-1 は NAME_VARIES を表示"]
    B -->|"いいえ"| C4["対応ズレではない<br/>→ 8-6 でリミット側を見る"]
```

`params` / `job_filter` / `target_runs` / `per_file` / `named` は ①' ②' ③' で
共通です。まずこれを貼り、
末尾の `SELECT` だけ差し替えてください。

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'          AS product,
           'CP'                    AS test_category,   -- 8-2 と同じ値にする
           'CP1'                   AS sub_process,     -- 8-2 と同じ値にする
           -- 改番は改版に伴って起きることが多いので、複数版をまとめて見られる
           -- ようにしてある。カンマ区切りで複数書ける（前後の空白は無視）。
           -- 3 つとも AND で効き、NULL なら絞らない（8-2-2 と同じ）
           CAST(NULL AS VARCHAR)   AS job_names,       -- 例 CAST('PROG_A' AS VARCHAR)
           CAST(NULL AS VARCHAR)   AS job_revs,        -- 例 CAST('Rev09_02_00,Rev10_00_00' AS VARCHAR)
           CAST(NULL AS VARCHAR)   AS job_pairs,       -- 例 CAST('PROG_A/Rev09_02_00' AS VARCHAR)
           CAST(NULL AS VARCHAR)   AS exclude_lot_pattern
),

-- ⓪-1 プログラム指定をリストへ開く（8-2-2 と同一）。'A, B' → ['A','B']
job_filter AS (
    SELECT list_transform(string_split(job_names, ','), lambda x: TRIM(x)) AS job_names,
           list_transform(string_split(job_revs,  ','), lambda x: TRIM(x)) AS job_revs,
           list_transform(string_split(job_pairs, ','), lambda x: TRIM(x)) AS job_pairs
    FROM params
),

-- ⓪-2 対象ラン（8-2-2 の target_runs と同一）。lots ではなく runs で絞るので、
--      ロット内でプログラムが変わっていても（lots.job_mixed）版を取り違えない。
--      どのウェーハがどの版かを 1 枚単位で判定できるのがここでは重要
target_runs AS (
    SELECT r.lot_id, r.wafer_id, r.retest_num, r.start_time,
           CONCAT_WS('/', r.job_name, r.job_rev) AS job_key
    FROM runs r CROSS JOIN params pa CROSS JOIN job_filter jf
    WHERE r.product       = pa.product
      AND r.test_category = pa.test_category
      AND r.sub_process   = pa.sub_process
      AND (jf.job_names IS NULL OR list_contains(jf.job_names, r.job_name))
      AND (jf.job_revs  IS NULL OR list_contains(jf.job_revs,  r.job_rev))
      AND (jf.job_pairs IS NULL
           OR list_contains(jf.job_pairs, CONCAT_WS('/', r.job_name, r.job_rev)))
      AND (pa.exclude_lot_pattern IS NULL
           OR r.lot_id NOT LIKE pa.exclude_lot_pattern)
),

-- ① ファイル（lot × wafer × retest）ごとに 1 行。値はファイル内で定数なので
--    ANY_VALUE で厳密に取れる（8-6 の NOTE 参照）
per_file AS (
    SELECT td.test_num, td.lot_id, td.wafer_id, td.retest_num,
           ANY_VALUE(td.test_name) AS test_name,
           ANY_VALUE(td.units)     AS units,
           ANY_VALUE(td.lo_limit)  AS lo,
           ANY_VALUE(td.hi_limit)  AS hi
    FROM test_data_final td CROSS JOIN params pa
    WHERE td.product       = pa.product
      AND td.test_category = pa.test_category
      AND td.sub_process   = pa.sub_process
      AND td.rec_type IN ('PTR', 'MPR')
      -- 粗い枝刈り。ラン単位の厳密な絞り込みは ② の join で行う
      AND td.lot_id IN (SELECT lot_id FROM target_runs)
    GROUP BY ALL
),

-- ② 名前の正規化。大文字小文字と前後の空白だけ吸収する。
--    空名（TEST_TXT 無し）は「別の名前」ではないので落とす
named AS (
    SELECT p.*, tr.job_key, tr.start_time,
           UPPER(TRIM(p.test_name)) AS name_key,
           CONCAT(COALESCE(CAST(p.lo AS VARCHAR), 'NULL'), ' / ',
                  COALESCE(CAST(p.hi AS VARCHAR), 'NULL')) AS limit_pair
    FROM per_file p JOIN target_runs tr USING (lot_id, wafer_id, retest_num)
    WHERE NULLIF(TRIM(p.test_name), '') IS NOT NULL
)

-- ①' 改番の疑い: 同じ名前が複数の test_num を持つ
SELECT name_key                                                      AS test_name,
       COUNT(DISTINCT test_num)                                      AS num_variants,
       string_agg(DISTINCT CAST(test_num AS VARCHAR), ', '
                  ORDER BY CAST(test_num AS VARCHAR))                  AS test_nums,
       COUNT(DISTINCT limit_pair)                                    AS limit_variants,
       string_agg(DISTINCT job_key, ', ' ORDER BY job_key)            AS jobs,
       COUNT(*)                                                      AS files
FROM named
GROUP BY name_key
HAVING COUNT(DISTINCT test_num) > 1
ORDER BY num_variants DESC, test_name;
```

| 列 | 意味 |
|---|---|
| `num_variants` | その名前に付いている `test_num` の数。2 以上 = 改番の疑い |
| `test_nums` | 実際の番号。8-2 でこれらが別行に割れている |
| `limit_variants` | 番号をまたいでリミットが同じか（`1` なら同じテストの可能性が高い） |
| `jobs` | 内訳の `job_name/job_rev`（**ラン単位で判定**）。**1 つしか無いのに割れていれば「同じ TP でのズレ」**、2 つ以上なら改版に伴う改番の疑い |

**②' 名前の揺れ: 同じ `test_num` が複数の名前を持つ**（末尾だけ差し替え）

```sql
SELECT test_num,
       COUNT(DISTINCT name_key)                                      AS name_variants,
       string_agg(DISTINCT '[' || name_key || ']', ' '
                  ORDER BY '[' || name_key || ']')                    AS names,
       string_agg(DISTINCT job_key, ', ' ORDER BY job_key)            AS jobs,
       COUNT(*)                                                      AS files
FROM named
GROUP BY test_num
HAVING COUNT(DISTINCT name_key) > 1
ORDER BY name_variants DESC, test_num;
```

こちらは 8-2-1 の `NAME_VARIES` と同じ集合です（8-2-1 の表示名は「名前を持つ最も
新しいファイル」のものになります）。8-2 は `ANY_VALUE` なのでどれが出るか不定です。
**突合は必ず `test_num` で行ってください。**

**③' 1 つの名前を掘る — 改番か、別テストの同名か**（末尾だけ差し替え）

```sql
SELECT test_num, limit_pair, units,
       COUNT(*)                                                      AS files,
       string_agg(DISTINCT lot_id, ', ' ORDER BY lot_id)              AS lots,
       string_agg(DISTINCT job_key, ', ' ORDER BY job_key)            AS jobs,
       MIN(start_time)                                               AS first_seen,
       MAX(start_time)                                               AS last_seen
FROM named
WHERE name_key = 'ILEAK'        -- ← ①' で見つけた名前（大文字で書く）
GROUP BY ALL
ORDER BY last_seen DESC;
```

- **`jobs`（版）と期間がきれいに分かれる**（古い番号 → 新しい番号）= 改番です。
  8-2-2 でまとめられます。`lots` は重なることがあります — 1 ロットの中で版が
  変わっていれば（`lots.job_mixed`）、同じロットに新旧両方の番号が出るためです。
  判断は**版と期間**で行ってください。
- **同じ版・同じ期間に両方出る** = 同じ名前の別テスト（フローの別箇所）です。
  **まとめてはいけません**（8-2-2 は誤って統合します）。8-2 / 8-2-1 のまま 2 行で
  読んでください。

**④' まとめたい場合**

③' で改番と確認できたら、**8-2-2**（`test_name` で集計する派生）を使うと、
古い番号の測定値も 1 本の分布にまとまります。まとめずに済ませたい場合は、8-2 /
8-2-1 の `params` の `job_name` / `job_rev` / `exclude_lot_pattern` で
**片方の採番だけが入るように母集団を絞る**のが最も安全です。

---

## 9. ChipID トレーサビリティ（EN-S0-CHIPID_R / TSMC）

FT の chiplet 製品は 1 パッケージに 2 die を含み、各 die の出自（fab / lot /
wafer / x / y）は GDR の `EN-S0-CHIPID_R`（**5 文字目は数字ゼロ**）をデコードして
**`parts` の列**（`c0_*` = C0 die、`c1_*` = C1 die）に入ります。別テーブル・別ビュー
（`chipid` / `chipid_final` / `chipid_package`）はありません。リテストの解決は
`parts_final` がそのまま行います。

- **パッケージの identity = `chip_key`**（`"EF|" + 16 桁 16 進`。C0 の eFuse、無ければ C1。
  eFuse が全 0 / 全 1 の場合や、C0/C1 が複数値の場合は作らない）。
- **eFuse を読む前に落ちたパッケージ**（VDF / IDSX などで stop-on-fail）は `chip_key` が空。
  同じロット・sub_process の別 run で同じバーコード（`part_txt`、無ければ `part_serial`）を
  持つ part の eFuse につなぎ、`die_key` はその `FT|EF|...` になる。バーコードを使うのは、
  そのグループで「値が 2 つの eFuse に割れない・1 つの eFuse が 2 つの値に割れない・
  eFuse 付きで 2 run に出たパッケージがある（裏付け）」を満たすときだけ（ファイル内連番の
  PART_ID などは自動で外れる）。eFuse がどの run にも無ければ `FT|BC|<バーコード>`、
  どちらも使えなければ run 固有の `FT|NOEF|...`（リテスト間で重ならない）。
- C0 / C1 の区別は CHIP ID の直後（最大 64 GDR 先まで）のテストタイム GDR
  （`CHIPID_NRD0_C0:...` / `C1`）の名前で決まる。GDR の出現順や tester の site とは無関係。
- 列: `c{0,1}_chipid_hex` / `_origin_fab` / `_origin_lot` / `_origin_wafer` / `_origin_x` /
  `_origin_y`。`chip_status` = NULL（CHIP ID 無し）/ `complete` / `ambiguous`（C0 または C1 が
  複数。最初の候補の値が入る）/ `missing C0` / `missing C1` / `missing C0, C1`。
  `chip_warnings` は `'; '` 区切り（デコード不能・C0 と C1 が同値・suite 対応が取れない等）。
  デコードできなかった die の `c*_chipid_hex` / `c*_origin_*` は NULL。
- TSMC 以外の fab は `*_origin_lot` が NULL（lot デコードは TSMC1/TSMC2 のみ）。

C0 / C1 を縦持ちにしたいクエリが多いので、まず一時ビューを作っておくと以降が簡単です
（`parts_final` の上なのでリテスト解決済み。CHIP ID の無い行は含まない）。

```sql
CREATE OR REPLACE TEMP VIEW chip_dies AS
SELECT product, test_category, sub_process, lot_id, wafer_id, die_key,
       part_id, part_txt, retest_num, passed, chip_status, 'C0' AS die_id,
       c0_origin_fab AS origin_fab, c0_origin_lot AS origin_lot,
       c0_origin_wafer AS origin_wafer, c0_origin_x AS origin_x, c0_origin_y AS origin_y
FROM parts_final WHERE c0_chipid_hex IS NOT NULL
UNION ALL
SELECT product, test_category, sub_process, lot_id, wafer_id, die_key,
       part_id, part_txt, retest_num, passed, chip_status, 'C1',
       c1_origin_fab, c1_origin_lot, c1_origin_wafer, c1_origin_x, c1_origin_y
FROM parts_final WHERE c1_chipid_hex IS NOT NULL;
```

### 9-1. パッケージ → 2 die の CP 出自を一覧

```sql
SELECT part_txt, part_id, chip_status,
       c0_origin_fab, c0_origin_lot, c0_origin_wafer, c0_origin_x, c0_origin_y,
       c1_origin_fab, c1_origin_lot, c1_origin_wafer, c1_origin_x, c1_origin_y
FROM parts_final
WHERE lot_id = 'YOUR_FT_LOT' AND sub_process = 'YOUR_SUB_PROCESS'
  AND chip_status IS NOT NULL
ORDER BY part_txt, part_id;
```

### 9-2. 単一バーコードから全 die をたどる（現品トレース）

最新の測定は `parts_final`。リテスト履歴ごと見たいときは `parts`（`retest_flag` が
0 = 最新）を引きます。バーコードは検索のラベルとしてだけ使います。

```sql
SELECT retest_num, retest_flag, chip_status, chip_warnings,
       c0_origin_fab, c0_origin_lot, c0_origin_wafer, c0_origin_x, c0_origin_y,
       c1_origin_fab, c1_origin_lot, c1_origin_wafer, c1_origin_x, c1_origin_y
FROM parts
WHERE part_txt = 'YOUR_2D_BARCODE'
ORDER BY retest_num;
```

### 9-3. CP 出自（ロット / ウェハ）から FT パッケージを逆引き

```sql
SELECT origin_wafer, origin_x, origin_y, part_txt, die_id
FROM chip_dies
WHERE origin_lot = 'E6B156' AND origin_wafer = 11
ORDER BY origin_x, origin_y;
```

### 9-4. FT 不良を CP 出自ウェハ別に集計（CP↔FT 歩留り相関の起点）

```sql
SELECT
    origin_fab, origin_lot, origin_wafer,
    COUNT(*)                                   AS dies,
    SUM(CASE WHEN passed THEN 0 ELSE 1 END)    AS fail_dies,
    ROUND(100.0 * SUM(CASE WHEN passed THEN 0 ELSE 1 END)
          / COUNT(*), 2)                       AS fail_pct
FROM chip_dies
WHERE lot_id = 'YOUR_FT_LOT' AND sub_process = 'YOUR_SUB_PROCESS'
  AND passed IS NOT NULL
GROUP BY origin_fab, origin_lot, origin_wafer
ORDER BY fail_pct DESC;
```

### 9-5. 出自ロット × ウェハの不良ヒートマップ素データ

```sql
SELECT
    origin_lot, origin_wafer, origin_x, origin_y,
    COUNT(*)                                  AS dies,
    SUM(CASE WHEN passed THEN 0 ELSE 1 END)   AS fails
FROM chip_dies
WHERE lot_id = 'YOUR_FT_LOT' AND sub_process = 'YOUR_SUB_PROCESS'
  AND passed IS NOT NULL
GROUP BY origin_lot, origin_wafer, origin_x, origin_y
ORDER BY fails DESC;
```

### 9-6. 不良パッケージの 2 die が「どの CP ウェハの組み合わせ」か

```sql
SELECT
    c0_origin_lot || ':W' || c0_origin_wafer AS c0_origin,
    c1_origin_lot || ':W' || c1_origin_wafer AS c1_origin,
    COUNT(*)                                  AS fail_count
FROM parts_final
WHERE lot_id = 'YOUR_FT_LOT' AND sub_process = 'YOUR_SUB_PROCESS'
  AND chip_status = 'complete' AND passed = FALSE
GROUP BY c0_origin, c1_origin
ORDER BY fail_count DESC;
```

### 9-7. fab 組み合わせ別のパッケージ歩留り（TSMC1+2 vs 同一 fab）

```sql
SELECT
    LEAST(c0_origin_fab, c1_origin_fab) || '+' || GREATEST(c0_origin_fab, c1_origin_fab) AS fab_combo,
    COUNT(*)                                  AS packages,
    SUM(CASE WHEN passed THEN 1 ELSE 0 END)   AS good,
    ROUND(100.0 * SUM(CASE WHEN passed THEN 1 ELSE 0 END)
          / COUNT(*), 2)                      AS yield_pct
FROM parts_final
WHERE lot_id = 'YOUR_FT_LOT' AND sub_process = 'YOUR_SUB_PROCESS'
  AND chip_status = 'complete' AND passed IS NOT NULL
GROUP BY fab_combo
ORDER BY yield_pct;
```

### 9-8. CP 工程の die を FT 結果と突合（工程横断トレース）

FT の出自（lot/wafer/x/y）を、その CP ロットの `parts_final` に結合します。
**CP の `wafer_id` 表記**（例 `W11` / `11`）が `origin_wafer`（整数）と一致するよう
`LPAD` 等で整形してください（実データの命名規則に合わせる）。CP は CP1 / CP2 など
複数の sub_process があり得るので、突き合わせる工程（`YOUR_CP_SUB_PROCESS`）を決めます。

```sql
SELECT
    c.lot_id           AS ft_lot,
    c.part_txt         AS ft_package,
    c.origin_lot       AS cp_lot,
    c.origin_wafer, c.origin_x, c.origin_y,
    cp.passed          AS cp_passed,   -- CP 工程での合否
    c.passed           AS ft_passed    -- FT 工程での合否
FROM chip_dies c
JOIN parts_final cp
  ON cp.test_category = 'CP'
 AND cp.sub_process   = 'YOUR_CP_SUB_PROCESS'
 AND cp.lot_id        = c.origin_lot
 AND cp.wafer_id      = 'W' || LPAD(CAST(c.origin_wafer AS VARCHAR), 2, '0')
 AND cp.x_coord       = c.origin_x
 AND cp.y_coord       = c.origin_y
WHERE c.lot_id = 'YOUR_FT_LOT' AND c.sub_process = 'YOUR_SUB_PROCESS'
  AND cp.passed = TRUE AND c.passed = FALSE   -- CP 良 → FT 不良の die
ORDER BY c.origin_lot, c.origin_wafer;
```

### 9-9. デコード健全性チェック（取りこぼし / 非対応 fab / die 対応）

```sql
-- パッケージ単位: complete 以外（missing C0/C1・ambiguous）を洗い出す。
-- NULL は CHIP ID 自体が無いパッケージ。
SELECT chip_status, COUNT(*) AS packages
FROM parts_final
WHERE lot_id = 'YOUR_FT_LOT' AND sub_process = 'YOUR_SUB_PROCESS'
GROUP BY chip_status
ORDER BY packages DESC;

-- 警告つきの行（デコード不能 / 非対応 fab / suite 対応なし 等）
SELECT part_txt, chip_status, chip_warnings
FROM parts_final
WHERE lot_id = 'YOUR_FT_LOT' AND sub_process = 'YOUR_SUB_PROCESS'
  AND chip_warnings <> '';
```

> **注**: CP では die 出自＝プローブ座標（`parts` の `wafer_id` / `x_coord` / `y_coord`）で
> 取得できるので CHIP ID 列は通常使いません。候補ごとの詳細（どの GDR がどの suite に
> 対応したか）は `scripts/diag_chipid.py`。

### 9-10. FT 測定値 × CP 出自座標（分布・ウェーハマップ用の生データ）

FT には座標がない（`wafer_id = ''` / `x_coord = y_coord = -32768`）ので、xy は
**ChipID からデコードした CP 側の出自座標**（`origin_wafer` / `origin_x` /
`origin_y`）を使います。特定のテスト項目の測定値を die 位置つきで取り出し、
値の分布やウェーハ面の傾向を見るための生データです。上の `chip_dies` ビューを使います。

> [!WARNING]
> **chiplet 製品は 1 パッケージ = 2 die** なので、FT の測定値 1 つに対して出自座標が
> 2 行出ます（`die_id` = C0 / C1）。測定値はパッケージ単位なので、
> どちらの die のものかは原理的に決まりません。
> **値のヒストグラムを描くときは `die_id = 'C0'` に絞ってください**
> （絞らないと全数が 2 倍に二重計上されます）。ウェーハマップに載せる場合は
> 両方出したままで構いません（同じ値が 2 箇所にプロットされます）。

```sql
WITH params AS (
    SELECT 'YOUR_PRODUCT'           AS product,
           'FT1'                    AS sub_process,      -- FT の工程
           -- 特定ロットだけ見るなら値を入れる。NULL で工程内の全 FT ロット
           CAST(NULL AS VARCHAR)    AS lot_id,
           -- テスト名のあいまい検索。ILIKE なので大文字小文字を区別しない
           CAST('%VTH%' AS VARCHAR) AS test_name_like
)
SELECT
    td.lot_id,
    td.part_txt,                       -- パッケージ（2D バーコード）
    c.die_id,                          -- C0 / C1
    c.origin_fab,
    c.origin_lot,
    c.origin_wafer,
    c.origin_x,
    c.origin_y,
    td.test_num,
    td.test_name,
    td.units,
    td.exec_seq,                       -- ループ計測の識別
    td.result,
    td.lo_limit,
    td.hi_limit,
    td.passed AS test_passed
FROM test_data_final td
JOIN chip_dies c
  ON  c.product       = td.product
  AND c.test_category = td.test_category
  AND c.sub_process   = td.sub_process
  AND c.lot_id        = td.lot_id
  AND c.wafer_id      = td.wafer_id
  AND c.die_key       = td.die_key
CROSS JOIN params pa
WHERE td.product       = pa.product
  AND td.test_category = 'FT'
  AND td.sub_process   = pa.sub_process
  AND (pa.lot_id IS NULL OR td.lot_id = pa.lot_id)
  AND (pa.test_name_like IS NULL OR td.test_name ILIKE pa.test_name_like)
  AND td.rec_type IN ('PTR', 'MPR')
  AND td.result IS NOT NULL AND isfinite(td.result)
ORDER BY td.test_num, c.origin_lot, c.origin_wafer, c.origin_x, c.origin_y;
```

**ウェーハ面の分布に落とす**

出自ウェーハ × 座標ごとに集約すると、そのままウェーハマップの素データになります。
リテストは `test_data_final` / `parts_final` の時点で最新の測定のみに絞られていますが、
**ループ計測**（1 test_num に複数回書かれる測定。`exec_seq` で区別）があると同じ
die 位置に複数行残るため、平均を取っています。

```sql
SELECT
    origin_lot, origin_wafer, origin_x, origin_y,
    COUNT(*)              AS n,
    ROUND(AVG(result), 6) AS mean_result,
    MIN(result)           AS min_result,
    MAX(result)           AS max_result
FROM (/* ↑ 9-10 のクエリをそのまま貼る。末尾の ; は外す */) d
GROUP BY origin_lot, origin_wafer, origin_x, origin_y
ORDER BY origin_lot, origin_wafer, origin_y, origin_x;
```

**注意点**

- `chip_dies` は CHIP ID がデコードできた die だけです。取りこぼしの量は 9-9 の
  健全性チェックで確認してください。
- 出自座標は CP のプローブ座標系です。CP 側の実測値と重ねたい場合は 9-8 を使うと
  同じ die の CP 結果に突き合わせられます。
- CHIP ID の無いパッケージはこのクエリでは何も返りません。
  `part_txt` の有無は関係ありません（ここでの結合は eFuse の値）。

---

## 注意事項

- プレースホルダ（`YOUR_LOT_ID` 等）は実際の値に置き換えてください。
- **歩留り・解析は `parts_final` / `test_data_final` / `wafer_yield_final` を使用**。
  生テーブルはリテスト全試行を含み二重計上になります。
- **sub_process を混ぜない**: 同じロットの CP1 / CP2（FT1 / FT2）は別の測定です。ロット単位の
  集計・結合では `sub_process`（必要なら `product` / `test_category`）も GROUP BY / JOIN キーに
  含めるか、`AND sub_process = '...'` で 1 つに絞ります。`wafer_yield_final` も
  `(product, test_category, sub_process, lot_id, wafer_id)` ごとの行です。
- `runs.part_count` / `good_count`（WRR 値）は **CP のみ**で、リテストは部分母集団。
  歩留りには使わず、時刻・`rtst_count` 等のメタ参照に留めます。
- `parts.passed` は **BOOL** 型（PART_FLG 0x10 = 合否無効のとき NULL）、`test_data.passed` は
  **STRING** 型（`'P'` / `'F'`。未実行・合否無効は NULL）。`test_data.result` は TEST_FLG 0x02
  のとき NULL、`lo_limit` / `hi_limit` は OPT_FLAG が「リミットなし」のとき NULL。
- FT は `wafer_id` / 座標が無いため、`*_final` の重複排除は eFuse の `chip_key`
  （C0、なければ C1）を identity に使います。eFuse の無いパッケージは run 固有の
  キーになりリテスト間で重なりません。CHIP ID は `parts` の `c0_*` / `c1_*` 列です。
- `parts_final` / `test_data_final` の重複排除は ingest 時に付与された `retest_flag` によるもの
  （どちらも `WHERE retest_flag = 0`。run の MIR 開始時刻 → `retest_num` → ファイル内 PIR 順で
  新しい測定が勝つ）。`test_data_final` では (die, test, pin) につき複数行が残り得ます（ループ計測）。
  区別には `exec_seq` を使ってください。`retest_flag IS NULL` の行（旧スキーマ）は
  `*_final` から除外されます — 要再取り込み。
