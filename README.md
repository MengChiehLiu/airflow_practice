# Daily Transactions Pipeline

每日 00:30（UTC+8）處理前一天的交易檔 `transactions_D.csv`，輸出 D、D-1、D-2 三天的每日成功交易彙總。

## 1. 觀察與假設
### 資料問題與處理

| 檔案 | 交易 | 問題 | 處理 |
|---|---|---|---|
| 0601 | TXN0002 | 同檔重複 | 保留最後一筆 |
| 0601 | TXN0003 | 日期用 `/` | 接受 |
| 0601 | TXN0004 | `customer_id` 為空 | 剔除 |
| 0601 | TXN0005 | 金額 -200 | 剔除 |
| 0602 | TXN0003 | 跨檔重送，內容相同 | 視為更正，結果不變 |
| 0602 | TXN0008 | 金額為空 | 剔除 |
| 0602 | TXN0009 | 06-01 的交易補送 | 納入 06-01 |
| 0602 | TXN0010 | `PENDING` | 入庫，不算成功交易 |
| 0603 | TXN0011 | 更正 06-02 的交易，1100 → 1200 | 採用新值 |
| 0603 | TXN0014 | 月份 13 | 剔除 |
| 0603 | TXN0015 | 金額 0 | 有效（金額可為 0） |
| 0603 | TXN0016 | 幣別 USD | 依幣別分開加總，不換算 |
| 0604 | — | 只有 header（67 bytes） | DAG 失敗 |
| 0605 | — | 5 bytes | DAG 失敗 |


### 主要假設
1. 假設交易日 D 為每一日曆日執行，於每 D+1 日 00:00（UTC+8）拋送 D 日交易資料 (設定 logical_date interval = 1 day)。
2. 假設拋送之資料為唯一正確之資料來源，且拋送資料之保存期間足以應對重新執行之需求。
3. 假設拋送時依原交易日檔名重新拋送並覆蓋原始檔案，並且可直接依重新拋送之資料進行彙總，無須計算過去某一真實時間點之彙總。重送 D 檔後重跑 D，會一併重算已產出的 D+1、D+2 彙總。
4. 假設拋送之交易資料不含未來之預約交易，並且除當日交易外，亦可能包含 D-1, D-2 之交易之補送或更正，並於每一日皆須輸出 D, D-1, D-2 日之交易彙總。
5. 重跑之基準為資料日期 (拋檔日期)，對過去交易的更正，並不會影響過去之輸出結果，舉例來說，6/2 對 6/1 交易的更正，只反映在 6/2 的輸出（6/1 的彙總），不回頭改 6/1 那次的輸出。
6. 假設原始資料之資料順序，亦為每筆交易的實際寫入順序。
7. 假設拋送之檔案必需有 transaction_id、customer_id、transaction_time、amount、status 共 5 個欄位，惟亦可能包含有其他欄位，如已知 currency 欄位亦應考慮進入後續處理，其餘欄位暫不考慮。針對各欄位資料之問題與假設，任一交易紀錄不符合下述欄位規則者為不完整或錯誤之交易紀錄，不納入統計：
    * **transaction_id**: 交易序號。長度固定為 7 之字串，格式必須為 "TXN" 加上 4 碼數字，transaction_id 是每一筆交易的唯一鍵值，每一筆新交易之交易序號數字部分單調遞增 (含交易成功與交易失敗)，不可為空，不考慮交易序號 TXN9999 後之情況。交易序號重複時，假設後寫入之交易是對先前交易之更正 (非沖銷)，所有欄位皆可更正。
    * **customer_id**: 客戶序號。長度為 4 之字串，格式為 "C" 加上 3 碼數字，customer_id 為客戶之唯一鍵值，每一位客戶序號數字部分單調遞增，不可為空，不考慮客戶序號 C999 後之情況。
    * **transaction_time**: 交易時間。格式為 YYYY/MM/DD HH:mm:ss 或 YYYY-MM-DD HH:mm:ss，不可為空，交易時間不必然為資料原始寫入時間，寫入順序依拋送檔案之資料順序為主。
    * **amount**: 交易金額。大於等於 0 之數值。
    * **status**: 交易狀態。只能為 "SUCCESS" 交易成功、"PENDING" 交易等待中，或 "FAILED" 交易失敗，並假設交易狀態更新時會直接在同一個交易序號下更新。
    * **currency**: 交易幣別。若未提供，則預設交易幣別為新台幣 **TWD**。允許的幣別清單參考 https://www.cathaybk.com.tw/cathaybk/personal/product/deposit/currency-billboard/。
8. 不考慮原始檔與 DB 之 housekeeping
9. 假設來源系統於 00:00 準時拋檔，00:30 執行時檔案即已到齊，不等待檔案（不使用 Sensor）；檔案不存在即判定失敗並告警，待補檔後以 rerun 重新執行。


## 2. 環境與版本

| 項目 | 版本 |
|---|---|
| Python | 3.12（用 uv 管理，`pyproject.toml` + `uv.lock`） |
| Apache Airflow | 2.10.5（Docker image `apache/airflow:2.10.5-python3.12`，LocalExecutor） |
| PostgreSQL | 16（Airflow metadata 和資料共用一個 container，分成 `airflow`、`warehouse` 兩個 database） |

本機用 `uv` 跑單元測試；Airflow 直接用官方 image。`pyproject.toml` 裡的 pandas、SQLAlchemy、psycopg2、numpy 版本釘成和 image 內建的一樣，無須自訂 image。
環境需求：Docker（含 Docker Compose v2）；本機跑測試另需 uv。


## 3. 主要架構

### Pipeline (Airflow DAG)

```
validate_file → load_transactions → build_daily_summary
```

| Task | 內容 |
|---|---|
| `validate_file` | 檔案不存在、`size < 50 bytes`、header 以外沒有資料、缺必要欄位 → 失敗且不重試 |
| `load_transactions` | pandas 驗證與去重 → 先刪後寫 `transactions` 中該 `data_date` 的資料；不合格的列原樣輸出到 `output/rejected/`，原因寫在 log |
| `build_daily_summary` | 重算 D、D-1、D-2 的彙總寫入 `daily_success_summary`，匯出到 `output/summary/`，寫入 `pipeline_run_log` |

- 排程：`CronTriggerTimetable("30 0 * * *", interval=1 day)`，D+1 00:30 執行，資料區間起點即 D。
- `catchup=False`、`max_active_runs=1`、`retries=1`（間隔 10 秒）。
- 每次寫入都在同一個 DB transaction 內先刪後寫，重跑結果不變。

### Data Model（`warehouse` database）

| Table | 內容 | PK |
|---|---|---|
| `transactions` | 清洗後的有效交易（含 SUCCESS / FAILED / PENDING），保留每個 `data_date` 的版本 | `(data_date, transaction_id)` |
| `daily_success_summary` | 每次執行產出的彙總：`transaction_count`、`total_amount`，依幣別彙總 | `(data_date, transaction_date, currency)` |
| `pipeline_run_log` | 每次執行的狀態、入庫筆數、剔除筆數、錯誤訊息 | `run_id` |

彙總邏輯：取 `data_date` 在 D-2 ~ D 之間的交易，每個 `transaction_id` 取最新 `data_date` 的版本，再保留 `transaction_date` 在 D-2 ~ D 且 `status = 'SUCCESS'` 的交易，依 `transaction_date`、`currency` 加總。

### Logs

任一 task 失敗時，`on_failure_callback` 會：

- 輸出一行結構化 error log：`PIPELINE FAILED | run_id=... data_date=... file=... | 原因 | log=...`
- 在 `pipeline_run_log` 寫入 `status = failed` 與錯誤訊息

本作業不串接實際通知管道。正式環境可在 `on_failure_callback` 串接既有的 Email／Slack／Teams，或由監控系統監聽 `PIPELINE FAILED` 關鍵字觸發告警。檔案層級錯誤（檔案過小、無資料）重試無效，直接失敗不重試；其他錯誤重試 1 次。

剔除比例超過 50% 時記 warning，DAG 不失敗。Log 路徑：`logs/daily_transactions/<run_id>/<task>_<次數>.log`（run_id 為 UTC 時間）。


## 4. 啟動與執行
### 啟動

```bash
docker compose down -v
docker compose up -d
docker compose exec airflow-scheduler airflow dags reserialize
```

- `airflow-init` 會建立 Airflow metadata、登入帳號，並建好 `logs/`、`output/` 的寫入權限；`sql/init.sql` 建立 `warehouse` 的資料表。
- `reserialize` 讓 Airflow 立刻載入 DAG，避免剛啟動時 backfill 找不到 DAG。
- Airflow UI：http://localhost:8080
    - account: airflow
    - password: airflow

### 每日排程

```bash
docker compose exec airflow-scheduler airflow dags unpause daily_transactions
```

DAG 預設為暫停，unpause 後每日 00:30（UTC+8）自動執行。

### 跑 06-01 ~ 06-05

```bash
docker compose exec airflow-scheduler airflow dags backfill daily_transactions --continue-on-failures -s 2026-06-02 -e 2026-06-06T01:00
```

`-s`、`-e` 填**實際執行日**（D+1）：06-02 00:30 的執行處理 `transactions_20260601.csv`。06-04、06-05 依題目要求會失敗，指令最後顯示 `BackfillUnfinished` 為正常。

### 重跑某一天

例如重跑 D = 06-03（執行日 06-04）：

```bash
docker compose exec airflow-scheduler airflow dags backfill daily_transactions --reset-dagruns -y -s 2026-06-04 -e 2026-06-04T01:00
```

重跑 D 時，會一併重算已產出的 D+1、D+2 彙總（它們的計算範圍包含 D 的資料）。

### 單元測試

```bash
uv sync
uv run pytest
```

## 5. 執行結果驗證

```bash
docker compose exec postgres psql -U airflow -d warehouse -c "SELECT * FROM daily_success_summary ORDER BY data_date, transaction_date, currency"
```

預期結果（也可直接看 `output/summary/`）：

 data_date  | transaction_date | currency | transaction_count | total_amount 
------------|------------------|----------|-------------------|--------------
 2026-06-01 | 2026-06-01       | TWD      |                 3 |      2500.00
 2026-06-02 | 2026-06-01       | TWD      |                 4 |      2950.00
 2026-06-02 | 2026-06-02       | TWD      |                 2 |      1800.00
 2026-06-03 | 2026-06-01       | TWD      |                 4 |      2950.00
 2026-06-03 | 2026-06-02       | TWD      |                 2 |      1900.00
 2026-06-03 | 2026-06-03       | TWD      |                 3 |      2600.00
 2026-06-03 | 2026-06-03       | USD      |                 1 |        25.00

(7 rows)


```bash
docker compose exec postgres psql -U airflow -d warehouse -c "SELECT data_date, status, loaded_rows, rejected_rows, error_message FROM pipeline_run_log ORDER BY data_date"
```

 data_date  | status  | loaded_rows | rejected_rows |                            error_message                            
------------|---------|-------------|---------------|---------------------------------------------------------------------
 2026-06-01 | success |           4 |             2 | 
 2026-06-02 | success |           5 |             1 | 
 2026-06-03 | success |           5 |             1 | 
 2026-06-04 | failed  |             |               | validate_file: transactions_20260604.csv: no data rows after header
 2026-06-05 | failed  |             |               | validate_file: transactions_20260605.csv: file too small (5 bytes)

(5 rows)





