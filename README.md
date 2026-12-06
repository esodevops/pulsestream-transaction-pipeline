# PulseStream

PulseStream is a local data engineering project that simulates transaction activity for fictional Kitebridge Payments. Apache Airflow generates a batch every 12 hours, saves its CSV, loads it into MySQL, and verifies the row count. Use Metabase or Grafana to build reports and phpMyAdmin to inspect the database.

## Architecture

```mermaid
flowchart LR
    A["Airflow · financial_data_pipeline"] --> B["Generate synthetic transactions"]
    B --> C["Keep one CSV per run in data/"]
    C --> D["Load batch into MySQL"]
    D --> E["Verify batch row count"]
    D --> G["Metabase, Grafana, and phpMyAdmin"]
    A --> H["PostgreSQL · Airflow metadata"]
```

| Component | Role |
| --- | --- |
| Airflow 3.3.2 and Python 3.12 | Schedule and execute the DAG with LocalExecutor. The scheduler, DAG processor, and API server run in separate containers. |
| Faker and PyMySQL | Generate reproducible synthetic records and load them into MySQL. |
| MySQL 8.0 | Store transaction history in the `transactions` table. |
| PostgreSQL 15 | Store Airflow metadata, including DAG and task run state. |
| Metabase | Build questions and dashboards from MySQL. A persistent H2 volume stores Metabase's own settings and saved content. |
| phpMyAdmin | Browse MySQL tables and run validation queries. |

## Quick start

Install and start Docker Desktop or a Docker Engine with Docker Compose v2. If using Docker Desktop, allocate at least 4 GB of memory. From the project directory, run:

```sh
docker compose version
cp -n .env.example .env
grep -q '^AIRFLOW_FERNET_KEY=.' .env || printf 'AIRFLOW_FERNET_KEY=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_')" >> .env
mkdir -p data
docker compose up -d --build
docker compose ps -a
```

The copy preserves an existing `.env`. Edit the credentials before starting a fresh stack if you want to use values other than the supplied local defaults. The first startup downloads images, initializes MySQL and PostgreSQL, and creates the Airflow login. `airflow-init` should exit with code 0. The scheduler starts automatically when its dependencies are ready.

| Service | Address | Sign-in |
| --- | --- | --- |
| Airflow | [localhost:8080](http://localhost:8080) | `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Metabase | [localhost:3000](http://localhost:3000) | Create a Metabase admin during first-run setup |
| Grafana | [localhost:3001](http://localhost:3001) | `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD` from `.env` (defaults to `admin` / `admin` on first start) |
| phpMyAdmin | [localhost:8081](http://localhost:8081) | `MYSQL_USER` and `MYSQL_PASSWORD` from `.env` |
| MySQL from your computer | `127.0.0.1:3307` | `MYSQL_USER` and `MYSQL_PASSWORD` from `.env` |
| MySQL from Metabase | `mysql:3306` | MySQL credentials with access to `MYSQL_DATABASE` |

### Configuration

| Setting | Default in the example or Compose | Purpose |
| --- | --- | --- |
| `ROWS_PER_BATCH` | `500` | Positive integer for the number of transactions generated per batch. |
| `MYSQL_DATABASE` | `finance_db` | Database containing the transactions table. |
| `MYSQL_USER`, `MYSQL_PASSWORD` | See [`.env.example`](.env.example) | MySQL account used by the loader. |
| `MYSQL_HOST`, `MYSQL_PORT` | `mysql`, `3306` | MySQL endpoint used inside the Compose network. |
| `AIRFLOW_PORT`, `METABASE_PORT` | `8080`, `3000` | Host ports for the web interfaces. |
| `AIRFLOW_UID` | `50000` | Container user that runs Airflow tasks and writes the CSV export. |
| `POSTGRES_PASSWORD` | See [`.env.example`](.env.example) | Airflow metadata database password. Use URL-safe characters because Compose inserts it into a connection URI. |
| `AIRFLOW_SECRET_KEY`, `AIRFLOW_JWT_SECRET` | See [`.env.example`](.env.example) | Airflow API and execution authentication settings. |

Apply a batch-size or port change with `docker compose up -d`. MySQL and PostgreSQL initialize database credentials when their volumes are first created. For an existing database, change the account credentials in the database itself and update the corresponding settings in `.env`.

## Pipeline behavior

The DAG is named `financial_data_pipeline`. It runs at 00:00 and 12:00 UTC, allows one active run at a time, and skips missed intervals when the scheduler resumes. Failed tasks can retry twice, with 30 seconds between attempts.

| Task | What it does |
| --- | --- |
| `generate_data` | Builds the batch ID from the UTC logical date, seeds Faker with that ID, and saves one CSV per batch in `data/` and reuses it on retry. Synthetic transaction times range across the hour ending at the batch's interval end. |
| `load_to_mysql` | Checks the CSV columns, batch ID, and expected row count. Inserts a new batch in one transaction. If the batch already exists, checks its row count and keeps its rows. |
| `verify_load` | Counts the batch rows in MySQL and compares the count with the load result. |

### Verify a batch

1. Open Airflow and select **financial_data_pipeline**. Trigger a run or wait for the next scheduled interval.
2. In **Grid**, confirm that **generate_data**, **load_to_mysql**, and **verify_load** succeeded for the same run.
3. In phpMyAdmin, select the database configured by `MYSQL_DATABASE` and run the first query in [`sql/checks.sql`](sql/checks.sql). Check the batch ID and row count against the task logs.
4. Open `data/transactions_<batch_id>.csv` to see the dataset for a run. Airflow keeps a separate file for each generated batch, including runs that later fail. Use the run status in Airflow to check which batches passed verification. Older files copied from the original Airflow volume retain their original names.

To test a retry, clear **load_to_mysql** and its downstream **verify_load** task for a completed run. The same batch ID should appear once in the grouped validation results with its original row count and load timestamp.

## Transaction data

The full schema is in [`sql/schema.sql`](sql/schema.sql).

| Field | Meaning |
| --- | --- |
| `transaction_id` | Unique transaction identifier and MySQL primary key. |
| `account_id`, `customer_name` | Synthetic account identifier and display name. Use account ID for account-level counts. |
| `transaction_type` | Deposit, withdrawal, transfer, card payment, bill payment, or fee. |
| `category`, `merchant` | Synthetic reporting attributes. Older migrated rows can have missing values. |
| `amount`, `currency` | Decimal amount in NGN, ZAR, or USD. |
| `status` | Generated values are `completed`, `pending`, and `failed`. Earlier rows can use `successful`. |
| `transaction_ts` | UTC transaction time. Use it for activity and payment reports. |
| `batch_id`, `loaded_at` | Batch identifier and UTC database load timestamp. Use them for pipeline freshness. MySQL supplies `loaded_at`, so it is absent from the source CSV. |

## Reporting with Grafana

Start Grafana with `docker compose up -d --wait grafana` and sign in at [localhost:3001](http://localhost:3001). The `grafana-data` volume stores your users, data sources, and dashboards. Set `GRAFANA_PORT` in `.env` if you need a different port.

If your Grafana instance has the **PulseStream Reporting** dashboard, open it from **Dashboards**. Create and edit dashboard panels in the Grafana UI.

For a new connection, open **Connections → Data sources → Add data source → MySQL**. Set the host to `mysql:3306`, enter the value of `MYSQL_DATABASE` from `.env`, and use a MySQL account with `SELECT` access to the `transactions` table. Select **Save & test**.

In a dashboard panel, use the MySQL data source and the **Code** editor. Copy one query at a time from [the gold reporting SQL](src/gold/transaction_reports.sql) and select **Table** as the query format. For a time-series panel, return a time column and use Grafana's dashboard time filter:

```sql
SELECT
    $__timeGroupAlias(transaction_ts, '1d'),
    COUNT(*) AS transactions
FROM transactions
WHERE $__timeFilter(transaction_ts)
GROUP BY 1
ORDER BY 1;
```

## Reporting with Metabase

Open Metabase and add a **MySQL** database connection. Enter **mysql** for the host, **3306** for the port, and the value of `MYSQL_DATABASE` in `.env` for the database name. Use a MySQL account with read access to that database. The Compose stack provisions the loader account, so a dedicated reporting account must be created separately if you want Metabase to have read-only access.

### Build questions from a model

1. Create a model using the visual query builder and select the MySQL `transactions` table as its source.
2. Name the model **Transactions** and keep one row per transaction. Keep fields needed for reporting, including both timestamps, status, currency, amount, and account and batch IDs.
3. Start each saved question from **Transactions**. Add filters, choose a calculation under **Summarize**, then group by the reporting fields.

| Question | Filter | Summarize and group |
| --- | --- | --- |
| Daily transaction activity | Last full week | Count of rows by `transaction_ts` day |
| Weekly transaction totals | Last two full weeks | Count of rows by `transaction_ts` week |
| Completed value by type | This month, statuses `completed` and `successful` | Sum of `amount` by `currency` and `transaction_type` |
| Failure hotspots | Past seven days, all statuses | Count of rows and failed count by `transaction_type`. Divide failed count by total attempts for the rate. |
| Pending backlog | Status `pending`, more than two hours old based on `transaction_ts` | Count of rows and sum of `amount` by `currency` and `transaction_type` |
| Weekly active accounts | Last full week, completed statuses | Distinct count of `account_id` |
| Recent batch sizes | All rows | Count of rows and minimum `loaded_at` by `batch_id`. Sort by load time descending and limit to 20. |

Use UTC for reporting, Monday through Sunday for complete weeks, and show monetary totals separately for each currency. Date groupings in the visual query builder may omit dates with no activity.

### Run the SQL examples

The [manager reporting requests](sql/manager_reporting_requests.md) cover ten reporting tasks. The [MySQL solutions](sql/solutions/) include transaction activity, completed value, failures, pending transactions, deposits versus withdrawals, merchants, category trends, active accounts, peak hours, and freshness.

Run scripts that contain multiple statements, including `SET` commands, as a file in the MySQL client so all statements share the same session. For example, from the project directory:

```sh
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -u "$MYSQL_USER" "$MYSQL_DATABASE"' \
  < sql/solutions/01_weekly_transaction_activity.sql
```

Metabase's native SQL editor expects a single statement per question. Use the model recipes above for visual questions.

## Pipeline failure emails

1. In Airflow, create or update the connection with ID `smtp_default` and type **SMTP**. Set your provider's host, port, authentication, and TLS options. Set `from_email` in the connection extras to a sender your provider allows.
2. Set `PIPELINE_FAILURE_EMAIL_TO` in `.env` to the recipient address or a comma-separated list.
3. Apply the configuration with `docker compose up -d`.

All Airflow services use `AIRFLOW_FERNET_KEY` from `.env` to decrypt saved connection passwords. Keep this key when recreating containers.

Airflow invokes the alert when the pipeline run is marked failed. Individual task retry attempts do not send alerts. An empty recipient setting disables email delivery. If delivery fails, inspect the Airflow callback logs for the SMTP error.

## Operations and troubleshooting

| What you need | Command or check |
| --- | --- |
| Check all services, including init | `docker compose ps -a` |
| Diagnose startup | `docker compose logs airflow-init mysql postgres` |
| Follow DAG discovery and scheduling | `docker compose logs -f airflow-dag-processor airflow-scheduler` |
| Diagnose a Metabase startup issue | `docker compose logs metabase` |
| Stop containers and retain stored data | `docker compose down` |
| Restart the stack | `docker compose up -d` |

- **Airflow has no runs.** Check that the scheduler and DAG processor are running and that the DAG is enabled. Trigger a run to test it without waiting for the next interval.
- **Metabase cannot connect to MySQL.** Use the Compose service address `mysql:3306` in Metabase and confirm the MySQL service is healthy. Host clients use the published address `127.0.0.1:3307`.
- **A batch CSV is missing.** Check whether **generate_data** completed. If the task log shows a write permission error, check that the host `data/` directory is writable by the configured Airflow container user.
- **A web port is already in use.** Change `AIRFLOW_PORT` or `METABASE_PORT` in `.env` and rerun `docker compose up -d`.
- **A historical report is empty.** Check the available `transaction_ts` range in MySQL. The DAG skips missed schedule intervals and starts accumulating history when it runs.

Compose keeps MySQL history, Airflow metadata and batch files, Airflow logs, and Metabase settings in named volumes. The per-run CSV archive is on the host. Running `docker compose down -v` removes the named volumes and their stored data.

### Upgrade an existing Airflow 2 stack

Keep the existing `.env`, add a long random `AIRFLOW_JWT_SECRET` if needed, and back up the Airflow metadata before starting the upgraded stack:

```sh
docker compose down --remove-orphans
docker compose up -d --wait postgres
docker compose exec -T postgres pg_dump -U airflow airflow > airflow-metadata-backup.sql
docker compose up -d --build
```

The initialization service migrates the legacy transactions schema in place and derives account IDs from legacy customer IDs. Existing batch IDs and transaction history are retained. Historical names, categories, and merchants may be missing.

## Project layout

| Path | Contents |
| --- | --- |
| [`docker-compose.yml`](docker-compose.yml) | Local services, health checks, ports, and volumes. |
| [`Dockerfile`](Dockerfile) and [`requirements.txt`](requirements.txt) | Airflow image and Python dependencies. |
| [`dags/financial_pipeline_dag.py`](dags/financial_pipeline_dag.py) | Airflow tasks for generation, loading, and verification. |
| [`src/bronze/batches.py`](src/bronze/batches.py) | Generate and archive raw batch CSVs. |
| [`src/silver/mysql.py`](src/silver/mysql.py) | Load and verify MySQL batches and upgrade older schemas. |
| [`src/gold/transaction_reports.sql`](src/gold/transaction_reports.sql) | Read-only reports for the MySQL transactions table. Run one query at a time in Metabase or phpMyAdmin. |
| [`src/notifications.py`](src/notifications.py) | Send Airflow failure alerts. |
| [`include/generator.py`](include/generator.py) | Synthetic transaction generation and CSV writing. |
| [`sql/schema.sql`](sql/schema.sql) and [`sql/checks.sql`](sql/checks.sql) | MySQL schema and validation queries. |
| [`sql/solutions/`](sql/solutions/) | MySQL reporting scripts. |
| [`docs/project-run-book.docx`](docs/project-run-book.docx) | Project runbook. |
| `data/` | Generated CSV export directory. |

For local Python development, use Python 3.12 and install the project dependencies in a virtual environment. Docker handles these dependencies for regular pipeline runs.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```
