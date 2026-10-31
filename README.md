# Kafka Streaming Iceberg

A local end-to-end lakehouse for retail events. The project is a development
stack, not a production deployment. It is meant to be read and run in the same
order: configure it, start it, then follow one event from Kafka all the way to a
Trino query and a Superset dashboard.

```text
Kafka (KRaft)
  -> Python producer
  -> Spark Structured Streaming
  -> Apache Iceberg on MinIO (catalog: Nessie)
  -> Trino + Apache Ranger (RBAC, masking, row filters, auditing)
  -> Superset (BI / SQL Lab)
```

Everything runs in Docker Compose on a single machine. The default configuration
is deliberately small so the whole stack fits in roughly 8 GB of RAM.

## What you get

| Component | Role | Default endpoint |
|---|---|---|
| Kafka 3.9.2 (KRaft) | Event source | `kafka:9092`, host `9092` |
| Python producer | Generates valid and deliberately malformed events | no UI |
| Spark 3.5.9 (1 master, 2 workers) | Structured Streaming writer | master UI `8080`, workers `8081`/`8082`, driver `4040` |
| MinIO | S3-compatible Iceberg warehouse | API `9000`, console `9001` |
| Nessie 0.105.3 + PostgreSQL | Transactional Iceberg catalog | `19120` |
| Trino 475 | SQL engine with Ranger authorization | `https://localhost:8443` |
| Apache Ranger 2.8.0 | Grants, column masks, row filters, audit | `https://localhost:6182` |
| Ranger Solr | Audit index | `8983` |
| Superset | Dashboards and SQL Lab | `http://localhost:8088` |
| Redpanda Console | Kafka topic browser | `http://localhost:8085` |

## Prerequisites

- Docker Engine with Docker Compose v2
- Roughly 8 GB of free RAM
- `openssl` and a JDK (`keytool`, `javac`, `java`) on the host for the
  certificate script
- Free ports: `9092`, `19120`, `4040`, `7077`, `8080`-`8082`, `8085`, `8088`,
  `8443`, `8983`, `9000`, `9001`, `6182`. Most host ports can be changed in
  `.env`; the Spark master RPC port `7077` is fixed in `docker-compose.yml`.

## Quick start

```bash
cp .env.example .env
./scripts/gen-certs.sh
docker compose up -d --build
```

The first start is slow: Ranger, Trino, Spark and Superset images are pulled or
built, then each service bootstraps. Watch progress with:

```bash
docker compose ps
docker compose logs -f spark-kafka-to-iceberg
docker compose logs -f python-producer
```

The start order is handled by Compose health checks:

```text
postgres -> nessie
minio -> minio-init -> spark-master -> spark workers
ranger-db -> ranger-admin (ranger-init runs in the background)
trino-init + ranger-admin -> trino
kafka -> python-producer / spark-kafka-to-iceberg
superset-db -> superset-init -> superset
```

### If you want to use the generated secrets

`.env.example` contains working demo values. For less predictable local
credentials, regenerate these before the first start:

```bash
openssl rand -base64 32   # TRINO_INTERNAL_SHARED_SECRET
openssl rand -base64 42   # SUPERSET_SECRET_KEY
openssl rand -base64 24   # CERT_CA_KEY_PASSWORD
```

The `DEMO_*` passwords must stay identical across Trino, Superset and the
matching Ranger demo users.
If you change them after the first start, existing volumes keep the old users;
reset the stack (see [Resetting the stack](#resetting-the-stack)).

## Repository tour

The project is easiest to understand as nine pieces. Each section below explains
what the piece does, where its configuration lives, and what to inspect.

### 1. Configuration and local PKI

- `.env.example` is the documented source of truth. Copy it to `.env`; `.env`
  is git-ignored.
- `.env` is read by Docker Compose. It is not a shell file: values are not
  expanded inside other values, so keep the bucket name in
  `CHECKPOINT_LOCATION` in sync with `S3_BUCKET` by hand.
- `scripts/gen-certs.sh` creates the local certificate authority and the
  keystores used by Trino and Ranger. It reads `CERT_*` from `.env` and writes
  to `certs/`, which is git-ignored because it contains private keys.
- `gen-certs.sh` refuses to overwrite a non-empty `certs/` directory. Pass
  `--force` only when you intentionally want a new PKI.

Generated files:

```text
certs/rootCA.pem                 local CA certificate
certs/rootCA-key.pem             local CA private key (keep it local)
certs/trino.crt                  Trino server certificate
certs/trino-keystore.jks         Trino HTTPS keystore
certs/ranger-admin.crt           Ranger Admin server certificate
certs/ranger-admin-keystore.jks  Ranger Admin HTTPS keystore
certs/truststore.jks             truststore containing the local CA
certs/ranger-trino-cred.jceks    password aliases for the Ranger plugin
```

The stack will not start without these files, because several services bind
mount them read-only.

### 2. Kafka

Kafka runs in KRaft mode: one process acts as both broker and controller, so
there is no ZooKeeper. The topic `events` is created by the producer if it does
not already exist.

Where to look:

- `docker-compose.yml`, service `kafka`
- `.env`: `KAFKA_TOPIC`, `KAFKA_TOPIC_PARTITIONS`,
  `KAFKA_TOPIC_REPLICATION_FACTOR`
- Redpanda Console at `http://localhost:8085`

An existing topic is not altered. If the topic already exists with a different
partition count, the producer leaves it alone. Topic auto-creation is enabled
for convenience in this demo.

### 3. Python producer

The producer is a small `kafka-python-ng` application in `producer/app.py`. It
builds a realistic retail event, optionally corrupts it according to a named
pattern, and sends it to Kafka.

```json
{
  "event_id": "7b8f1f3d-6174-4af0-b1a3-9d30ce3a9f77",
  "producer_id": "python-producer",
  "sequence_number": 1,
  "event_type": "purchase",
  "customer_id": 4321,
  "product_id": 88,
  "product_category": "electronics",
  "quantity": 2,
  "unit_price": 149.99,
  "total_amount": 299.98,
  "event_ts": "2026-08-20T07:00:00+00:00"
}
```

The timestamp above is illustrative; Spark accepts `event_ts` values no more
than 30 days old by default.

Useful producer settings in `.env`:

| Setting | Default | Meaning |
|---|---|---|
| `PRODUCE_INTERVAL_SECONDS` | `1` | Delay between events |
| `PRODUCE_LIMIT` | `0` | `0` means run forever |
| `INVALID_EVENT_RATE` | `0.1` | Fraction of deliberately bad events |
| `INVALID_EVENT_PATTERNS` | `all` | `all`, `none`, or a comma-separated subset |
| `PRODUCER_RANDOM_SEED` | empty | Fixed seed for reproducible runs |

The producer logs every record at `INFO`, including the Kafka partition and
offset and the corruption pattern it chose:

```bash
docker compose logs -f python-producer
```

The full list of malformed patterns lives in `ALL_INVALID_PATTERNS` at the top
of `producer/app.py`. Spark rejects all of them except
`out_of_order_sequence_number`, which remains accepted because sequence order
is not tracked across batches.

### 4. Spark Structured Streaming

`streaming/kafka_to_iceberg.py` reads the Kafka topic with `readStream`, writes
the raw records to the bronze table, validates and parses them, then writes the
validated state and dead-letter tables through `foreachBatch`.

The path of one micro-batch:

1. Read up to `MAX_OFFSETS_PER_TRIGGER` records.
2. Write every raw Kafka record to `events_raw`, keyed by
   `(kafka_topic, kafka_partition, kafka_offset)`.
3. Parse the value with a fixed schema (`EVENT_SCHEMA`).
4. Validate the raw payload and Kafka key against the event contract.
5. Dead-letter invalid records and duplicate `event_id`s within the batch.
6. Deduplicate valid records by `event_id`, preferring the newest `event_ts`
   and then the newest Kafka coordinates.
7. `MERGE INTO` the validated Iceberg table, limited to an `event_ts` date
   range of `MERGE_TOLERANCE_DAYS` around the batch.
8. Write rejected records to the dead-letter table `events_rejected`.
9. Occasionally compact data files, expire old snapshots, and remove orphan
   files for all three tables.

The event contract is:

| Field | Rule |
|---|---|
| JSON | UTF-8 object, no BOM, no duplicate keys, exact allowed key set |
| `event_id` | non-empty string, at most 128 characters, no control characters |
| `producer_id` | non-empty string |
| `sequence_number` | positive integer; ordering is not enforced |
| `event_type` | `view`, `add_to_cart`, `checkout`, or `purchase` |
| `customer_id`, `product_id` | positive integers |
| `product_category` | `books`, `electronics`, `fashion`, `home`, or `sports` |
| `quantity` | positive integer; fractional values are rejected |
| `unit_price` | positive finite number |
| `total_amount` | positive finite number, consistent with `quantity * unit_price` within `0.01` |
| `event_ts` | ISO-8601 with timezone, not date-only or epoch millis, no more than 5 minutes in the future or 30 days old |
| Kafka key | non-null, non-empty, and equal to `customer_id` |

`event_ts` bounds are configurable with `EVENT_TS_MAX_FUTURE_MINUTES` and
`EVENT_TS_MAX_AGE_DAYS`.

Rejection reasons are grouped as follows:

| Area | Reasons |
|---|---|
| Encoding / JSON | `invalid_json`, `empty_payload`, `null_payload`, `empty_json_object`, `json_array`, `json_scalar`, `duplicate_json_keys`, `utf8_bom`, `invalid_utf8` |
| Shape | `missing_event_id`, `missing_event_ts`, `missing_producer_id`, `missing_event_type`, `missing_product_category`, `missing_required_fields`, `extra_fields` |
| `event_id` | `invalid_event_id`, `event_id_too_long`, `event_id_control_characters` |
| `event_ts` | `wrong_type_event_ts`, `empty_event_ts`, `event_ts_date_only`, `event_ts_missing_timezone`, `event_ts_epoch_millis`, `event_ts_invalid_calendar`, `unparseable_event_ts`, `event_ts_in_future`, `event_ts_too_old` |
| Numbers | `invalid_*`, `non_positive_*`, `fractional_quantity`, `non_finite_*`, `inconsistent_total_amount` |
| Enums | `invalid_event_type`, `unknown_event_type`, `invalid_product_category`, `unknown_product_category` |
| Kafka key | `null_key`, `empty_key`, `wrong_key` |
| Duplicates | `duplicate_event_id` (lowest partition/offset wins within the batch) |
| Internal | `validation_error` |

Cross-batch duplicate `event_id`s are still handled by the MERGE/idempotency
path; only duplicates visible in the same micro-batch are dead-lettered.

Tables created by the job:

| Table | Purpose |
|---|---|
| `nessie.streaming.events_raw` | Raw Kafka records, partitioned by `days(ingest_ts)` |
| `nessie.streaming.events` | Valid events, partitioned by `days(event_ts)` |
| `nessie.streaming.events_rejected` | Dead-letter records, partitioned by `days(rejected_ts)` |

Key behavior:

- trigger every `TRIGGER_INTERVAL` (`30 seconds` by default)
- raw Kafka values are stored as binary so invalid UTF-8 is preserved
- bronze writes are idempotent per `(kafka_topic, kafka_partition, kafka_offset)`
- Iceberg format version 2 with Merge-on-Read for validated events
- deterministic per-batch dedupe on `event_id`
- rejected records deduplicated by `(kafka_partition, kafka_offset)`
- checkpoint under `s3a://warehouse/_checkpoints/events`
- compaction every 10 micro-batches for all three tables, followed by snapshot
  expiry of snapshots older than 30 minutes (keeping the last 2 snapshots)
- orphan-file cleanup every 2 hours for all three tables, deleting orphans
  older than 2 hours
- `gc.enabled=true` on the Iceberg tables. Nessie sets this to `false` by
  default because its own GC tool understands Nessie history. This demo does
  not rely on old Nessie history and opts in to Iceberg's expire/orphan
  procedures; do not use this setup if you need to time-travel through old
  Nessie commits.
- `failOnDataLoss=false`, so a missing Kafka offset does not kill the stream

Follow it:

```bash
docker compose logs -f spark-kafka-to-iceberg
```

Query it from Spark SQL:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-sql \
  -e "SELECT COUNT(*) FROM nessie.streaming.events;"

docker compose exec -T spark-master /opt/spark/bin/spark-sql \
  -e "SELECT COUNT(*) FROM nessie.streaming.events_raw;"
```

Run the payload contract tests on the host:

```bash
python3 streaming/test_payload_validation.py
```

Verify Iceberg write/audit/publish behavior against Nessie before using it for
gold. The check creates and drops a throwaway table:

```bash
docker compose exec -T spark-kafka-to-iceberg \
  /opt/spark/bin/spark-submit --master 'local[2]' \
  /opt/spark-apps/streaming/wap_compat_check.py
```

### 5. Storage: MinIO, Nessie and Iceberg

- MinIO stores the actual Parquet data files and Iceberg metadata.
- Nessie is the Iceberg catalog. It stores table names, schemas and snapshot
  pointers in PostgreSQL, while the data files stay in MinIO.
- `minio-init` creates the `warehouse` bucket on first start.
- Spark and Trino both use the same Nessie catalog and the same bucket.

Inspect it:

- MinIO console: `http://localhost:9001`, `minio` / `minio123` by default.
  Look under `warehouse/`.
- Nessie API: `http://localhost:19120`. Spark and Trino both use the v2 API
  endpoint.
- `NESSIE_REF` selects the branch or tag (`main` by default).

### 6. Trino

Trino is the read path and the SQL surface used by Superset. It uses:

- HTTPS on `8443`
- file-based password authentication (`password.db`)
- Apache Ranger for authorization
- the same Nessie catalog as Spark

The catalog is `nessie`; query tables as `nessie.streaming.events`. The Trino
catalog configuration is in `config/trino/catalog/nessie.properties`, and the
TLS/authentication settings are in `config/trino/config.properties` and
`config/trino/password-authenticator.properties`.

`trino-init` generates `password.db` from the `DEMO_*` passwords using
`htpasswd` with bcrypt. The file lives in the `trino_security` volume.

Open a shell:

```bash
docker compose exec trino trino \
  --server https://localhost:8443 \
  --truststore-path /etc/trino/truststore.jks \
  --truststore-password "$CERT_TRUSTSTORE_PASSWORD" \
  --user admin \
  --password
```

Then run, for example:

```sql
SELECT event_type, count(*) AS events
FROM nessie.streaming.events
GROUP BY 1
ORDER BY 2 DESC;

SELECT * FROM nessie.streaming.events_rejected LIMIT 5;
```

### 7. Apache Ranger

Ranger sits in front of Trino and enforces table/column grants, column masking
and row filters. Trino ships the Ranger access-control plugin, so the project
only supplies configuration.

Bootstrap behavior:

- `ranger-init.sh` runs in the background from `ranger-entrypoint.sh`.
- It waits for Ranger Admin to be ready.
- It creates the `dev_trino` service, groups, users and demo policies.
- It is safe to re-run; policies are matched by name or resource set and merged
  rather than blindly duplicated.

Demo users and groups:

| User | Ranger group | Effect |
|---|---|---|
| `admin` | superuser (plugin config) | bypasses policies |
| `alice` | Data Analyst | selected columns, masked `sequence_number`, only `checkout` rows |
| `bob` | Data Analyst | same as Alice |
| `carol` | Junior Data Engineer | broad read access, real values |

The demo policies include:

- `describe` and `show-columns` for schema discovery
- `Data-access-data-analytics` for the analyst column list
- `mask PII`, a column-mask policy on `sequence_number` using `MASK_NULL`
- `exclude-anything-but-checkouts`, a row filter with
  `event_type = 'checkout'`
- `superset-collect-info`, so Superset can list schemas and tables

Use the Ranger UI at `https://localhost:6182` with
`admin` / `RANGER_ADMIN_PASSWORD` (default `rangerR0cks!`). This is the Ranger
admin account, not the `admin` Trino/Superset account.

#### Auditing

Auditing is enabled for the Trino Ranger plugin and written to Solr. The
relevant switches are in `config/trino/ranger-trino-audit.xml`:

- `xasecure.audit.is.enabled=true`
- `xasecure.audit.solr.is.enabled=true`
- `xasecure.audit.solr.solr_url=http://ranger-solr:8983/solr/ranger_audits`

Solr data is persisted in the named volume `ranger_solr_data`, mounted at
`/var/solr`. Ranger Admin is also configured to use Solr as its audit source
(`ranger.audit.source.type=solr` in `config/ranger/ranger-admin-site.xml`).

After running a query as one of the demo users, open Ranger **Audit** in the UI,
or query Solr directly:

```bash
curl -s "http://localhost:8983/solr/ranger_audits/select?q=*:*&rows=5&wt=json"
```

### 8. Superset

Superset is initialized by `superset-init` (a one-shot service). The init script
creates:

- the admin and demo users
- one Trino database connection per user: `admin_db`, `alice_db`, `bob_db`,
  `carol_db`
- a per-user role that grants access only to that user's connection

Non-admin users get `Gamma`, `sql_lab` and their own database role. The admin
keeps the default admin permissions. All connections use HTTPS and verify the
local root CA at `/etc/superset/certs/rootCA.pem`.

Open `http://localhost:8088` and sign in with one of the demo accounts. Because
the connection is created with the user's own Trino credentials, Ranger rules
apply exactly as they do on the Trino CLI.

### 9. Redpanda Console

Open `http://localhost:8085` to inspect topics, partitions, consumer groups and
individual messages. It connects to the internal broker at `kafka:9092`.

## Following one event end to end

1. Watch the producer choose a pattern and write to Kafka:

   ```bash
   docker compose logs -f python-producer
   ```

2. Open Redpanda Console and find the same `event_id` in the `events` topic.

3. Watch Spark report the batch:

   ```bash
   docker compose logs -f spark-kafka-to-iceberg
   ```

   Look for `Merging batch ... (event_ts in [...])` and, for bad records,
   `Batch ...: N rejected rows`.

4. Query the result as the Trino admin from the shell in Section 6.

5. Query as Alice and compare. `sequence_number` is masked and only `checkout`
   rows are visible.

6. Check Ranger **Audit** and confirm the query was recorded.

7. In Superset, use Alice's connection and observe the same restrictions.

## Accounts and URLs

| Surface | URL | Account | Password source |
|---|---|---|---|
| Redpanda Console | `http://localhost:8085` | none | - |
| Spark master | `http://localhost:8080` | none | - |
| MinIO console | `http://localhost:9001` | `minio` | `MINIO_ROOT_PASSWORD` |
| Nessie | `http://localhost:19120` | none | - |
| Trino | `https://localhost:8443` | `admin`, `alice`, `bob`, `carol` | `DEMO_*` |
| Ranger Admin | `https://localhost:6182` | `admin` | `RANGER_ADMIN_PASSWORD` |
| Ranger Solr | `http://localhost:8983` | none | - |
| Superset | `http://localhost:8088` | `admin`, `alice`, `bob`, `carol` | `DEMO_*` |

The Trino and Superset `DEMO_*` accounts are the same four identities. Ranger
has `alice`, `bob` and `carol` with the same passwords; its built-in `admin`
account is separate. The Ranger **admin UI** account
(`RANGER_ADMIN_PASSWORD`) is also separate from the Trino/Superset `admin`
account (`DEMO_ADMIN_PASSWORD`).

## Common tasks

### Start a single service

```bash
docker compose up -d --build python-producer
docker compose up -d --build spark-kafka-to-iceberg
docker compose up -d --build trino
```

### Inspect all logs

```bash
docker compose logs -f
```

### Stop without losing data

```bash
docker compose down
```

### Resetting the stack

This removes all named volumes, including MinIO data, the Nessie, Ranger and
Superset PostgreSQL databases, Trino's password file, Superset's home directory
and the Ranger Solr audit index. Host files such as `certs/` and `.env` are
kept.

```bash
docker compose down -v
docker compose up -d --build
```

Regenerate certificates only if you also want a new PKI:

```bash
./scripts/gen-certs.sh --force
```

### Re-run the one-shot initializers

```bash
docker compose run --rm minio-init
docker compose run --rm trino-init
docker compose run --rm superset-init
```

`ranger-init` is not a separate Compose service; it runs in the background from
the Ranger entrypoint and can be observed with:

```bash
docker compose logs ranger-admin | grep ranger-init
```

## Configuration reference

`.env.example` is the complete list. The most useful groups are:

| Group | Variables |
|---|---|
| Kafka | `KAFKA_TOPIC`, `KAFKA_TOPIC_PARTITIONS`, `KAFKA_TOPIC_REPLICATION_FACTOR` |
| MinIO / S3 | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `S3_BUCKET`, `S3_ENDPOINT`, `S3_REGION` |
| Nessie | `NESSIE_DB_*`, `NESSIE_REF`, `NESSIE_CATALOG`, `NESSIE_NAMESPACE`, `NESSIE_TABLE`, `ICEBERG_RAW_TABLE` |
| Producer | `PRODUCE_INTERVAL_SECONDS`, `PRODUCE_LIMIT`, `INVALID_EVENT_RATE`, `INVALID_EVENT_PATTERNS`, `PRODUCER_RANDOM_SEED` |
| Spark | `TRIGGER_INTERVAL`, `MAX_OFFSETS_PER_TRIGGER`, `MERGE_TOLERANCE_DAYS`, `EVENT_TS_MAX_FUTURE_MINUTES`, `EVENT_TS_MAX_AGE_DAYS`, `OUTPUT_SHUFFLE_PARTITIONS`, `CHECKPOINT_LOCATION` |
| Iceberg maintenance | `COMPACT_EVERY_N_BATCHES`, `SNAPSHOT_EXPIRE_MINUTES`, `SNAPSHOT_RETAIN_LAST`, `ORPHAN_CLEANUP_INTERVAL_SECONDS`, `ORPHAN_OLDER_THAN_MINUTES` |
| Demo users | `DEMO_ADMIN_PASSWORD`, `DEMO_ALICE_PASSWORD`, `DEMO_BOB_PASSWORD`, `DEMO_CAROL_PASSWORD` |
| Trino | `TRINO_PORT`, `TRINO_RANGER_SERVICE`, `TRINO_INTERNAL_SHARED_SECRET` |
| Certificates | `CERT_KEYSTORE_PASSWORD`, `CERT_TRUSTSTORE_PASSWORD`, `CERT_CA_KEY_PASSWORD` |
| Ranger | `RANGER_PORT`, `RANGER_SOLR_PORT`, `RANGER_ADMIN_*`, `RANGER_DB_*` |
| Superset | `SUPERSET_PORT`, `SUPERSET_SECRET_KEY`, `SUPERSET_DB_*`, `SUPERSET_LOAD_EXAMPLES` |
| Host ports | `KAFKA_PORT`, `SPARK_MASTER_UI_PORT`, `SPARK_WORKER_*_UI_PORT`, `SPARK_DRIVER_UI_PORT`, `MINIO_*_PORT`, `NESSIE_PORT`, `REDPANDA_CONSOLE_PORT` |

A few values are currently fixed in Compose rather than read from `.env`:
`KAFKA_STARTING_OFFSETS` is fixed to `earliest`, and the Spark master RPC port
`7077` is fixed. See [Known rough edges](#known-rough-edges).

## Troubleshooting

**The stack fails to start because certificate files are missing**

Run `./scripts/gen-certs.sh` first. The Compose file bind-mounts `certs/*` into
Trino, Ranger and Superset, so those files must exist before `docker compose up`.

**A port is already in use**

Change the corresponding host port in `.env` (for example `TRINO_PORT`,
`SUPERSET_PORT`, `KAFKA_PORT`) and recreate the service.

**Ranger policies or users are missing**

`ranger-init` runs in the background and waits up to 300 seconds for Ranger
Admin. Check:

```bash
docker compose logs -f ranger-admin
```

Look for `[ranger-init]` lines. A TLS error usually means the certificate SAN
does not match `RANGER_URL`. The compose default uses `localhost` and the
generated certificate includes `localhost`.

**Trino does not start**

Trino waits for `ranger-admin` to be healthy. Inspect both:

```bash
docker compose logs -f ranger-admin trino
```

**Superset does not start**

`superset` waits for `superset-init` to complete successfully:

```bash
docker compose logs superset-init
```

**The Spark job is waiting or restarting**

It waits up to 60 attempts for Kafka. Check Kafka first, then the job:

```bash
docker compose logs -f kafka spark-kafka-to-iceberg
```

**No data appears in Iceberg**

Check that the producer is writing and that Spark is consuming:

```bash
docker compose logs -f python-producer spark-kafka-to-iceberg
```

Remember that the trigger runs every 30 seconds by default, so a short wait is
normal.

**Maintenance fails with `GC is disabled`**

Nessie sets `gc.enabled=false` by default. This demo creates tables with
`gc.enabled=true` and also applies it to existing tables at startup. Check the
table property:

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-sql \
  -e "SHOW TBLPROPERTIES nessie.streaming.events ('gc.enabled');"
```

Enabling Iceberg GC on a Nessie catalog is a demo trade-off; use Nessie's own
GC tool if you need to preserve old Nessie commits.

**Password changes do not take effect**

Users, passwords and policy state are persisted in volumes. Change `.env` and
reset the stack with `docker compose down -v`, or recreate the affected
service and wipe its volume.

**The topic already exists with the wrong partition count**

The producer does not alter existing topics. Delete the topic through Kafka or
reset the stack if you need the configured partition count.

**No audit records appear**

Confirm that the Trino container was recreated after the audit configuration
change, then check the Solr core:

```bash
docker compose logs -f ranger-solr trino
curl -s "http://localhost:8983/solr/ranger_audits/select?q=*:*&rows=1&wt=json"
```

## Security model and limits

This is a local development stack. Never expose it to an untrusted network.

- Every credential in `.env.example` is a demo value.
- Certificates are issued by a local CA and are not trusted outside this
  machine.
- `config/ranger/ranger-admin-site.xml` is a static demo file. It hardcodes the
  Ranger database password, and the prebuilt Ranger DB image seeds the
  `rangeradmin` database user with `rangerR0cks!`. Ranger Admin's UI `admin`
  account is seeded separately with the same demo password. Changing
  `RANGER_DB_PASSWORD` in `.env` alone does not update either one.
- Superset has CSRF protection disabled to keep the local bootstrap simple.
- MinIO, Ranger Admin, Spark and Superset expose local HTTP/HTTPS endpoints for
  convenience.

## Known rough edges

- `out_of_order_sequence_number` is still accepted; the validator only checks
  that `sequence_number` is positive.
- Duplicate `event_id`s are dead-lettered only within a micro-batch. Duplicates
  in later batches are deduplicated by the MERGE path. Within a batch, the
  lowest partition/offset is kept.
- Payload validation uses Spark-native expressions. It approximates the Python
  validator; strict JSON scalar types, nested duplicate keys and some
  `event_ts` edge cases still need a JVM strict parser for exact parity. See the
  `TODO(native-validator)` block in `streaming/kafka_to_iceberg.py`.
- There are unit tests for payload validation, but no CI yet.
- Ranger's static XML prevents the database password from being fully managed
  through `.env`.
- The pipeline writes raw bronze and validated events. Gold models and
  dashboards are the next functional step.
- `events_raw` starts at deployment time. It does not contain Kafka history
  that was consumed before the raw table existed unless the checkpoint is reset
  and the topic is replayed.
- The Spark catalog is registered as `nessie` in `spark-defaults.conf`.
  `ICEBERG_CATALOG`/`NESSIE_CATALOG` change the table-name prefix but do not
  register a differently named catalog.
- `WAIT_FOR_KAFKA_ATTEMPTS` and `WAIT_FOR_KAFKA_DELAY_SECONDS` are read by the
  job but are not passed by `docker-compose.yml`, so they currently use their
  code defaults.
- `KAFKA_STARTING_OFFSETS` is hardcoded to `earliest` in Compose.
- Images are pinned inconsistently: some use digests, others use tags.
- Certificates must be regenerated after cloning, and `gen-certs.sh` requires a
  host JDK and `openssl`.
