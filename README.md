# SQL MI ↔ Salesforce PySpark ETL

Configurable PySpark jobs for a three-stage pipeline:

| Job | Flow |
|-----|------|
| `onprem_to_mi` | SQL Server (on-prem) → Azure SQL Managed Instance |
| `mi_to_mi` | Azure SQL MI → Azure SQL MI (transforms / curation) |
| `mi_to_salesforce` | Azure SQL MI → Salesforce |

Designed so the **same code** runs in every environment: only YAML + secrets change.

## Layout

```
configs/
  environments/     # dev | staging | prod (connections, Spark, Key Vault)
  jobs/             # per-job read/write/transform/Salesforce settings
src/
  common/           # config, secrets, JDBC, Spark, transforms
  connectors/       # Salesforce
  jobs/             # the three job runners
  cli.py            # unified entrypoint
scripts/
  run_job.sh
  submit_spark.sh
jars/               # place mssql-jdbc-*.jar here (not committed)
```

## Dev test runbook (another environment)

Use this checklist when cloning the repo onto a Dev machine/VM/cluster and running end-to-end.

### 0. Prerequisites

| Need | Notes |
|------|--------|
| Python 3.9+ | `python3 --version` |
| Java 11+ | Required by Spark (`java -version`) |
| Network | Host can reach on-prem SQL, Azure SQL MI, and Salesforce |
| Microsoft JDBC jar | [Download](https://learn.microsoft.com/sql/connect/jdbc/download-microsoft-jdbc-driver-for-sql-server) `mssql-jdbc-*-jre11.jar` |
| Salesforce Connected App | OAuth enabled; **password** flow allowed; callback can be `https://login.salesforce.com/services/oauth2/success` |
| Salesforce user | API Enabled; CRUD on target object; External ID field exists for upsert |
| MI tables | Staging/curated schemas/tables exist (or allow JDBC overwrite to create) |

### 1. Get the code

```bash
git clone <your-repo-url>
cd SQLMISalesforce
```

### 2. Install Python deps

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Place the JDBC driver

```bash
mkdir -p jars
# copy mssql-jdbc-12.6.1.jre11.jar into jars/
# or:
export MSSQL_JDBC_JAR=/absolute/path/to/mssql-jdbc-12.6.1.jre11.jar
```

### 4. Create `.env` (Dev credentials)

```bash
cp .env.example .env
```

Fill **all** of these in `.env` (do not commit `.env`):

| Variable | Purpose |
|----------|---------|
| `ONPREM_SQL_HOST/PORT/DATABASE/USER/PASSWORD` | Job 1 source |
| `AZURE_SQL_MI_HOST/PORT/DATABASE/USER/PASSWORD` | MI source/target |
| `AZURE_SQL_MI_TARGET_*` | Job 2 target (can match `AZURE_SQL_MI_*` if same DB) |
| `SF_USERNAME` / `SF_PASSWORD` / `SF_SECURITY_TOKEN` | Salesforce user |
| `SF_CLIENT_ID` / `SF_CLIENT_SECRET` | Connected App (required for Bulk API 2.0) |
| `SF_DOMAIN` | `test` for sandbox, `login` for prod, or My Domain host |
| `ENV_NAME` | `dev` |

Optional: `SF_API_VERSION=59.0`

### 5. Point job YAML at **your** objects

Edit these (sample table/column names are placeholders):

1. `configs/jobs/onprem_to_mi.yaml` — source `query`/`table`, target `write.table`
2. `configs/jobs/mi_to_mi.yaml` — source query, transforms, curated `write.table`
3. `configs/jobs/mi_to_salesforce.yaml` — source query, SF `sobject`, `external_id_field`, field names

For a safe Salesforce smoke test, under `salesforce:` set:

```yaml
limit: 10
reject_path: ./output/salesforce_rejects
fail_on_errors: true
```

### 6. (Recommended) Validate config loads

```bash
export PYTHONPATH=.
python - <<'PY'
from src.common.config_loader import load_config
cfg = load_config("mi_to_salesforce", env_name="dev")
print("env:", cfg["_meta"]["env_name"])
print("sf user:", cfg["connections"]["salesforce"]["username"])
print("sobject:", cfg["job"]["salesforce"]["sobject"])
PY
```

If this fails on missing `${VAR}`, that variable is not set in `.env`.

### 7. Run jobs in order

```bash
chmod +x scripts/*.sh

# Job 1 — On-prem → MI
./scripts/run_job.sh onprem_to_mi dev

# Job 2 — MI → MI transforms
./scripts/run_job.sh mi_to_mi dev

# Job 3 — MI → Salesforce
./scripts/run_job.sh mi_to_salesforce dev
```

Equivalent:

```bash
export PYTHONPATH=.
python -m src.cli --job onprem_to_mi --env dev
python -m src.cli --job mi_to_mi --env dev
python -m src.cli --job mi_to_salesforce --env dev
```

### 8. Verify success

| Job | What to check |
|-----|----------------|
| 1 | Rows appear in MI `job.write.table` (e.g. staging table) |
| 2 | Curated MI table has transformed rows |
| 3 | Log shows `Salesforce Bulk 2.0 write summary` with `errors: 0`; records in Salesforce |
| 3 fails | Inspect `./output/salesforce_rejects/sf_failed_*.csv` |

### 9. Common Dev failures

| Symptom | Likely fix |
|---------|------------|
| `Environment variable 'X' is not set` | Add `X` to `.env` |
| `No suitable driver` / JDBC errors | JDBC jar path wrong; set `MSSQL_JDBC_JAR` |
| Cannot connect to on-prem / MI | Firewall, VPN, host, port (MI public often `3342`) |
| `Connected App credentials are required` | Set `SF_CLIENT_ID` and `SF_CLIENT_SECRET` |
| Salesforce auth 400 | Wrong password/token, domain (`test` vs `login`), or password flow disabled on Connected App |
| Upsert errors in reject CSV | External ID field missing/wrong API name, or field-level security |

### Quick start (short)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill credentials
# place JDBC jar under jars/ or set MSSQL_JDBC_JAR
# edit configs/jobs/*.yaml for your tables
./scripts/run_job.sh onprem_to_mi dev
./scripts/run_job.sh mi_to_mi dev
./scripts/run_job.sh mi_to_salesforce dev
```

## Configuration model

Each run merges:

1. `configs/environments/{env}.yaml` — hosts, Spark, Key Vault, named connections  
2. `configs/jobs/{job}.yaml` — source/target, SQL, transforms, write mode / SF object  

Placeholders:

| Syntax | Meaning |
|--------|---------|
| `${ENV_VAR}` | Required environment variable |
| `${ENV_VAR:default}` | Optional with default |
| `@kv:secret-name` | Azure Key Vault secret (when `key_vault.enabled: true`) |

**Never commit `.env` or real passwords.** Staging/prod examples use `@kv:...` references.

### Promoting across environments

1. Push this repo to GitHub.  
2. In each environment, set `ENV_NAME` and inject secrets (Key Vault, Databricks secrets, Synapse Linked Services, GitHub Actions secrets, etc.).  
3. Adjust only:
   - `configs/environments/{env}.yaml` (hosts, Spark sizing, KV)
   - `configs/jobs/*.yaml` (tables, queries, field maps) if schemas differ  
4. Run the same CLI / `spark-submit` command with `--env staging` or `--env prod`.

## Job details

### 1. On-prem → MI (`onprem_to_mi`)

- JDBC read from `connections.onprem_sql`
- Optional lightweight transforms (rename, audit columns)
- JDBC write to `connections.azure_sql_mi`

Network: Spark must reach on-prem SQL (VPN / ExpressRoute / Self-hosted IR style connectivity depending on where Spark runs).

### 2. MI → MI (`mi_to_mi`)

Declarative transforms in YAML (no code change for most logic):

- `select`, `rename`, `drop`, `filter`
- `with_column` / `with_columns` (Spark SQL expressions)
- `cast`, `drop_duplicates`, `fill_na`
- `add_audit_columns`, `sql` (temp view + Spark SQL)

Write modes: `overwrite` + `truncate: true` is the usual curated-table pattern.

### 3. MI → Salesforce (`mi_to_salesforce`)

Uses a **Spark Salesforce connector** built on **Bulk API 2.0** (same family of bulk load Informatica uses), not row-by-row REST `collect()`.

```
src/connectors/salesforce/
  auth.py      # OAuth password flow + Connected App
  bulk2.py     # create → upload CSV → close → poll → results
  writer.py    # Spark DataFrame → Salesforce
  reader.py    # SOQL / Bulk query → Spark DataFrame
  csv_util.py  # Salesforce-compatible CSV
```

**Write path (default `strategy: driver_chunked`)**
1. Map columns (`transforms` or `field_map`)
2. Stream rows from Spark (`toLocalIterator`) into CSV chunks (≤100k rows / ≤100MB)
3. Bulk API 2.0 ingest job per chunk
4. Poll to `JobComplete`
5. Optionally write `failedResults` CSV to `reject_path`

**Operations:** `insert` | `update` | `upsert` | `delete` | `hardDelete`

**Auth (Dev):** set in `.env`:
- `SF_USERNAME`, `SF_PASSWORD`, `SF_SECURITY_TOKEN`
- `SF_CLIENT_ID`, `SF_CLIENT_SECRET` (Connected App — required)
- `SF_DOMAIN=test` for sandbox

**Distributed mode:** set `strategy: distributed` and `concurrency: N` so each Spark partition runs its own Bulk job (watch Salesforce concurrent job limits).

Use `limit: 10` under `salesforce` for smoke tests.

## Spark / JDBC notes

- Driver class: `com.microsoft.sqlserver.jdbc.SQLServerDriver`
- Azure SQL MI often uses port **3342** (public endpoint) or 1433 (private)
- Set `encrypt` / `trust_server_certificate` per environment YAML
- On Databricks: upload the JDBC jar to DBFS/Volumes and set `MSSQL_JDBC_JAR` or `spark.jars` in the env YAML; set `spark.master` to `null`

## Azure Key Vault

In `staging.yaml` / `prod.yaml`:

```yaml
key_vault:
  enabled: true
  url: ${AZURE_KEY_VAULT_URL}
```

Auth uses `DefaultAzureCredential` (managed identity, `az login`, or `AZURE_CLIENT_ID` / `AZURE_TENANT_ID` / `AZURE_CLIENT_SECRET`).

## Example: spark-submit

```bash
export MSSQL_JDBC_JAR=/path/to/mssql-jdbc-12.6.1.jre11.jar
./scripts/submit_spark.sh mi_to_mi staging
```

## Customizing transforms (Job 2)

Edit `configs/jobs/mi_to_mi.yaml`:

```yaml
transforms:
  - type: filter
    expression: "amount > 0"
  - type: with_column
    name: amount_usd
    expression: "amount * exchange_rate"
  - type: drop_duplicates
    columns: [order_id]
```

## Requirements

- Python 3.9+
- Spark 3.4+ (via `pyspark` or cluster runtime)
- Microsoft JDBC Driver for SQL Server
- Salesforce Connected App (OAuth) + user with API Enabled and object permissions
- Network path to on-prem SQL, Azure SQL MI, and Salesforce

## Safety

- `.gitignore` excludes `.env`, secrets, jars binaries you may add locally  
- Prefer Key Vault / secret stores in non-dev environments  
- Start Salesforce loads with `limit` and a sandbox (`SF_DOMAIN=test`)
