# 🕸️ Noonly Retail Site Action-Tracking
**DISCLAIMER: Noonly is fictional. This is a local demo using a local CA and default demo credentials. Before running the project, make sure you trust your LAN — the demo ports are published on the host's network interfaces.**

---

## 📚 Table of Contents
- [Business Context](#business-context)
- [Engineering Philosophy](#engineering-philosophy)
- [Pros & Cons of Stack Choice](#pros-cons)
- [Technology Choices](#technology-choices)
- [Objectives](#objectives)
- [Architecture](#architecture)
- [Spark Streaming Pipeline](#spark-streaming-pipeline)
- [Gold Layer Pipeline](#gold-layer-pipeline)
- [Database Schema](#database-schema)
- [Project Roadmap](#project-roadmap)
- [Project Challenges & Solutions](#project-challenges)
- [Repository Structure](#repository-structure)
- [Try It Now](#try-it-now)
- [License & Contributing](#license-contributing)

---

<a id="business-context"></a>

## 💼 Business Context
- Noonly is a fictional retail website that started picking up customers faster than anticipated, creating pressure on OLTP.
- Analysts used to query OLTP directly for analytics workloads, which resulted in multiple failures.
- Teams started reading mirrors of OLTP as a separation of concerns to support both operations and analytics.
- Analytics suffered from the core design of regular RDBMS: p95 query time increased as the data kept growing, alongside replication lag, which resulted in the solution this repository illustrates.

<a id="engineering-philosophy"></a>

## 🌐 Engineering Philosophy Behind the Project
This is a chain-free project: I intentionally avoided depending on any cloud solution, and every platform used is open-source software that we administer ourselves, with all its pros and cons — technical debt included, plus the onboarding liability when a new hire does not know what each lever does.

<a id="pros-cons"></a>

## Pros & Cons of Stack Choice
| Pros | Cons |
| --- | --- |
| Everything is open source, so if the cloud bill goes up from one provider you can pivot to another and lower egress costs | Technical debt here is huge at first, but it gets cheaper over time as the whole system gets established |
| It can be more secure than proprietary software because it can be reviewed by security teams | Security can be a double-edged sword, as AI agents scan everything public trying to find a breach |
| Most of the software choices already exist in many cloud providers, which can make migration far easier | Managing the infrastructure can get hectic, especially for small companies, due to manpower |
| Most of the software used is designed for scalability and federation up to petabytes of data, such as Spark and Trino | Onboarding for fresh stakeholders will take time, since they have to manage and learn what each lever does |

<a id="technology-choices"></a>

## A Brief Overview of Why Each Technology Was Chosen
**All of the technologies below are open source, which carried a lot of weight in why I chose them.**

### Spark
- Spark has a master/worker architecture, which makes it highly scalable.
- It has a distribution in almost every cloud provider, so migration can be a little easier.
- It is well supported in Kubernetes, which I intend to run on later.
- It supports every major data source and format, such as Parquet, Avro, ORC, JSON, and CSV.
- It works well in Python and can perform better in Java, especially when using user-defined functions (not the best choice in Python due to serialization overhead).
- It supports Structured Streaming (which covers most streaming use cases) and batch processing.

### Kafka
- Kafka is well established and performs very well even when scaling to massive clusters.
- Idempotent producers and transactions reduce duplicates; end-to-end exactly-once delivery depends on the sink (see Challenge #5).
- It is highly available through partition replication and rack-aware placement.
- Decoupling consumers from producers allows either side to fail without breaking the whole pipeline, and allows replaying history as long as Kafka is configured to retain it.
- It allows multiple pipelines and other platforms or frameworks to connect to it, which eases migration from one stack to another and opens up possibilities for other infrastructure shapes.

### Apache Iceberg
- Iceberg is an open table format that provides pseudo-database behavior such as ACID transactions and optimistic concurrency; format v3 adds row lineage, deletion vectors, and variant types, but I did not enable it here because Iceberg v3 is not supported by Trino 475, the serving engine.
- It works like Apache Hudi or Databricks' Delta Lake, so migration debt is fairly low if needed.
- It supports a lot of modern query engines, including the ones I used (Spark and Trino).
- It handles massive amounts of data well enough when paired with the right catalog (we are talking petabyte-sized data).
- If the catalog supports it, a rollback moves the table's current pointer back to a previous snapshot after a bad ingest, so we do not have to clean up the whole table — we fix the issue and continue from a known-good state. The bad snapshot itself is not deleted by rollback; it is removed later by snapshot-expiry maintenance.
- It allows different write behavior depending on the use case: you can rewrite whole files in batch, or add small files during streaming and merge them on read.

### Nessie Catalog
- An open-source project that brings the most beloved feature of Git to data — the GLORIOUS "BRANCHING" — which lets two versions diverge and different users access different tables, making Work-Audit-Publish behavior a walk in the park.
- It integrates well with different query engines.
- It supports multi-table transactions with rollbacks, so it can support an OLTP-style design (take that with a huge grain of salt).

### MinIO
- Just an S3-compatible object store that makes swapping to a cloud object store easier.

### Apache Ranger
- You cannot let data out into the wild without provenance and control. That is where Ranger plugs in: it controls who can access what (it also supports a validity period, such as issuing one-day access to a table for quarterly or annual reports, so access can expire without manual revocation).
- Ranger is a role-based access control system that has been around since the Hadoop era, so it is well established (yes, it is old now, and most people rely on cloud solutions such as AWS IAM).
- It also supports row-level control, such as regional filtering: stakeholders in Europe are only served European data, which helps with GDPR compliance and government data-locality laws.
- It has security zones, which drastically minimize the blast radius when a breach occurs.
- It supports modern access-control systems such as LDAP or OAuth2, which helps connect everything together.

### Apache Solr
- Ranger uses Solr as its audit backend, which tracks activity on the data, such as who was denied access to what — and vice versa (that is a big help when tracing a breach to find its source).
- It can also be used to determine usage on a given table and its hit rate.

### Trino Query Engine
- It is a distributed query engine like Spark, with a major advantage: we can connect it to external BI tools such as Tableau, which avoids having massive clusters for each BI tool's query engine. The BI tool becomes a simple dashboard and hands the querying off to Trino, which is very efficient for open table formats and scales drastically.
- It integrates well with Apache Ranger and the Nessie catalog.
- It allows query federation: mixing multiple source types in the same query, such as an Iceberg table and a PostgreSQL database.
- It is designed to be interactive, which suits the many downstream users who tend to explore the data interactively.
- It supports multiple authentication methods, such as OAuth2 and LDAP (I opted for password authentication here for ease; in production you would use one of the others).

### Superset
- One of the few BI tools that lets you hand off the query engine to an external system.
- It supports multi-node deployment, which enables a separation of concerns.
- It supports the majority of common analytics workloads and visualizations.
- It allows no-code charts, which is great for non-technical users (this can bite us later when we have to handle a full table scan over 200M records).
- It is the only BI tool I found that supports low-refresh dashboards as fast as 5 seconds (it works well for streaming dashboards such as stocks and breach detection).
- It can also have its own RBAC controls if we want a more tightly controlled system.

---

<a id="objectives"></a>

## Objectives

1. Track user behavior on the e-commerce website.
2. Have a place to land data untampered from the website through Kafka.
3. Clean and transform as much as possible from the bronze layer to the silver layer.
4. Have a Dead Letter Queue (DLQ) where incorrect data lands, to be re-integrated into the silver layer later.
5. Add business logic to the silver layer to create a gold layer.
6. Provide sub-minute aggregate analytics that give quick insights for tuning the system, such as promos and offers served directly from the silver layer.
7. Aggregate data to provide deeper insights into business performance.

---

<a id="architecture"></a>

## Architecture

![System architecture](docs/img/noonly_architecture_v4.svg)

The diagram above shows the full layout of the architecture.

1. Producer → Kafka topic `events`
2. Spark micro-batch (30 s) reads the topic.
3. Bronze: MERGE raw payload → `nessie.streaming.events_raw`
4. Validate → Silver MERGE into `nessie.streaming.events`; bad rows → DLQ
5. Gold job every 5 minutes → fact/dim/aggregate tables
6. Serving: Superset → Trino → Ranger (RLS) → Nessie → MinIO → Iceberg

<a id="spark-streaming-pipeline"></a>

### Spark Streaming Pipeline Design
![Spark streaming flow](docs/img/spark_flowchart.svg)

This is the flowchart where I focus extensively on pipeline replayability. Streaming pipelines are fragile and flaky, so I opted for a MERGE INTO write pattern and a window large enough (in my opinion, at the moment) to merge into without going full rogue and scanning the full table every mini-batch. It is a fine balance that tends to improve the longer the pipeline stays up and is monitored.

As shown above, the DLQ table uses inserts, which improves performance but hides duplication. That is why the job that will eventually fix and merge DLQ rows into the main tables has to use a hashing function such as `xxhash64()` (available in Spark; a quick hash with a sufficiently low collision probability) to detect unique rows, apply the needed transformation, and merge them into the main table. **Running that maintenance job is currently hindered by the available RAM on the demo machine.**

---

<a id="gold-layer-pipeline"></a>

### Gold Layer Pipeline
![Gold layer pipeline](docs/img/gold_layer_builder_flowchart.svg)

The gold builder runs continuously as its own long-lived job. Every `GOLD_INTERVAL_SECONDS` (5 minutes by default), it triggers a run: it reads new rows from the silver layer, enriches them with the reference dimensions, merges the fact tables, rebuilds the aggregate tables, and records progress in `gold.gold_control`.

---

<a id="database-schema"></a>

### Database Schema
![Schema of the database](docs/img/schema_diagram.png)
![Schema of the database](docs/img/schema_ER_diagram.png)

The diagrams above illustrate how the schema is derived in this project: multiple tables for multiple purposes, dimensions for supplementary data such as customer names and addresses, fact tables that record events such as an item sold, a refund, or an order placed, and finally aggregate tables for use cases that need an overview of business performance, such as daily sales and product inventory.

---

<a id="project-roadmap"></a>

## Project Roadmap

| Feature | Description | Status |
| --- | --- | --- |
| Parsing JSON & Protection | Narrowing the difference between Spark and Python when parsing JSON as much as possible, and protecting against malicious oversized messages | ✅ Shipped |
| Medallion Data Lakehouse | Bronze/Silver/Gold layer architecture widely used in modern businesses | ✅ Shipped |
| Detecting Faulty Rows | Enforcing data practices such as filling NULLs or detecting out-of-bounds values | ✅ Shipped |
| SCD Type 2 | Keeping a full history of entity changes and retaining inactive history | 🚧 WIP |
| Maintenance Job for Small Files | Merge-on-read is great for Structured Streaming pipelines, but it creates a "small files problem" that slows down read queries over time, so compaction and rewrites are a must for the appropriate workload | ⏳ Pending |
| Hide PII Data in Bronze Layer | PII can still be extracted after JSON ingestion and must be hashed inside the lakehouse or stored in a restricted table to preserve per-customer analytics | ⏳ Pending |
| Dead Letter Queue MERGE | Fixing DLQ data as business stakeholders prefer and merging it into the silver layer | ⏳ Pending |
| Soda Quality Governance | Soda can keep values in check and notify us if anything goes sideways, such as null IDs or negative prices | ⏳ Pending |
| Secure Kafka Connection | Using Kafka's binary protocol with TLS-encrypted listeners to secure data in transit | ⏳ Pending |
| Kubernetes Deployment | Deploying the whole stack on control and worker nodes in Kubernetes | ⏳ Pending |

<a id="project-challenges"></a>

## Project Challenges & Solutions

### 1) Sub-minute Aggregates — ✅ Solved
Sub-minute reads are served directly from the silver layer, which is refreshed every 30 s, instead of waiting for the 5-minute gold job. Additional analytics run against each refresh (predicate pushdown helps a lot each time a query engine hits the catalog for data location, alongside Parquet metadata).

---

### 2) TLS in Trino & Ranger — ✅ Solved (Local Dev)
TLS encrypts traffic between Trino and Ranger; it is not the authentication or authorization mechanism itself. User authentication stays password-based in Trino, and Ranger enforces authorization. The local PKI is generated by `scripts/gen-certs.sh`, which creates a local root CA with OpenSSL and signs the Trino and Ranger Admin certificates against it. The resulting truststore is loaded on both sides so Trino and Ranger can verify each other. This is a local-dev setup only: production should use certificates from a real CA and TLS 1.3.

| Connection | Encryption | Notes |
| --- | --- | --- |
| Client → Trino | HTTPS (local CA) | `TRINO_PORT=8443` |
| Trino → Ranger Admin | TLS (local CA) | Policy lookups and audit |
| Browser → Ranger Admin | HTTPS (local CA) | `RANGER_PORT=6182` |
| Trino / Spark → Nessie | Plaintext HTTP | `http://nessie:19120/api/v2` |
| Trino / Spark → MinIO | Plaintext HTTP | `S3_ENDPOINT=http://minio:9000` |
| Producer → Kafka | Plaintext | TLS listener is still on the roadmap |
| Spark master / workers | Plaintext RPC | `7077` |
| Browser → Superset / MinIO Console / Redpanda Console / Ranger Solr | Plaintext HTTP | Demo only |

Browsers will warn on the HTTPS endpoints until `certs/rootCA.pem` is imported into the browser or OS trust store.

---

### 3) Availability in Kafka — ⏳ Not Attempted (Hardware)
In production, Kafka provides availability through a replication factor of 3 and rack-aware placement, so a physical failure (for example, a rack losing power) does not take down the cluster. The local demo runs a single broker (`replication.factor=1`), and I could not run a 3-broker setup because the machine does not have enough memory for it alongside the rest of the stack.

---

### 4) Gold Layer Builder Trigger — 🚧 Workaround
The gold builder is a continuously running job; its 5-minute timer is only the interval between runs (`GOLD_INTERVAL_SECONDS`). That is not a perfect solution for outages and failures; a workflow orchestrator such as Airflow or Kestra would handle retries and backfills far better. For now, reruns are bounded by `GOLD_OVERLAP_MINUTES`, and the `gold.gold_control` table records progress so a restart does not reprocess everything from scratch.

---

### 5) Exactly-Once Semantics — 🚧 Workaround (Effectively-Once)
Kafka's idempotent producer deduplicates retries at the broker using `(producerId, epoch, sequence)`, which prevents duplicate writes caused by retries. On the Spark side, delivery is at-least-once, so end-to-end exactly-once is not automatic. What this pipeline relies on is an idempotent sink: `MERGE INTO` against Iceberg, with a bounded lookback window for late-arriving data, makes replayed batches converge on the same table state — effectively-once rather than strictly exactly-once.

### 6) Hardcoded Ranger Secrets — 🚧 Workaround (Not Suitable for Production)
Ranger Admin's configuration (`config/ranger/ranger-admin-site.xml`) stores the database password (`ranger.jpa.jdbc.password`), the audit-store password, and the HTTPS keystore passphrase in plaintext. This is a deliberate demo shortcut so the stack stays self-contained and reproducible; it is not a pattern to carry into production, and it is not suitable for any environment that holds real data.

Why it is unacceptable outside a demo:
- The secret is committed to Git and copied into every clone and image.
- It cannot be rotated without editing and redeploying the configuration.
- It is inconsistent with `.env`: `RANGER_DB_PASSWORD` seeds the database, but Ranger Admin connects using the literal value in this XML, so changing one without the other breaks authentication against Ranger's own database.
- Anything that can read the container's filesystem or process environment (`docker inspect`, backups, crash dumps) becomes a disclosure path.

What production would do instead:
1. **Ranger's native credential provider.** Ranger already supports this: `ranger.jpa.jdbc.credential.alias` defaults to `ranger.db.password` and `ranger.credential.provider.path` defaults to `/etc/ranger/admin/rangeradmin.jceks`. The password lives in an encrypted JCEKS keystore mounted read-only, and the plaintext property is removed from the XML. No application code changes are needed.
2. **External secret manager.** Store the password in HashiCorp Vault, AWS Secrets Manager, GCP Secret Manager, or Azure Key Vault, and deliver it at runtime through the Vault Agent Injector, External Secrets Operator, or the Secrets Store CSI Driver. This adds rotation, audit trails, and access control that a committed file cannot provide.
3. **Files, not environment variables.** Mount the secret as a file (Kubernetes Secrets, Compose `secrets:`, or the external store above) and render the configuration at container start into a temporary path instead of baking it into the image. Environment variables leak through `docker inspect` and process listings.
4. **Short-lived or passwordless database credentials.** Vault's database secrets engine issues rotating database users, and managed PostgreSQL can use IAM authentication, removing the password entirely.
5. **Move human identities out of the configuration.** LDAP/AD or SSO for Ranger Admin removes the seeded local admin accounts and the passwords that go with them.

This demo stops before step 1: one plaintext file, one password, never rotated. That is fine for a laptop and unacceptable for anything that matters.

---

<a id="repository-structure"></a>

## Repository Structure

```
.
├── certs/                        # Local CA, certs and keystores (gitignored)
├── config/                       # Tailored configuration for each service
│   ├── ranger/
│   ├── spark/
│   ├── superset/
│   └── trino/
│       └── catalog/              # Nessie catalog properties
├── docs/
│   ├── img/                      # Architecture, pipeline and schema diagrams
│   └── ranger-policies.sample.json
├── producer/                     # Synthetic e-commerce event producer
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── reference/                    # Static retail reference data
│   └── retail_reference.py
├── scripts/                      # Certificate generation (gen-certs.sh)
├── streaming/                    # Spark jobs and shared validation logic
│   ├── kafka_to_iceberg.py       # Kafka -> bronze/silver/DLQ streaming job
│   ├── gold_builder.py           # Silver -> gold builder job
│   ├── payload_validation.py     # Event contract: fields, enums, limits
│   ├── schema_registry.py        # Event/DLQ schemas and Iceberg DDL
│   ├── validation_rules.py       # Reusable Spark validation predicates
│   ├── validate_payload.py       # Parsing + Spark-native validation
│   ├── test_validate_payload.py  # Parsing, validation and DDL tests
│   ├── VALIDATION_CONSOLIDATION_PLAN.md
│   └── wap_compat_check.py       # Bronze/silver compatibility check
├── docker-compose.yml            # Full local stack definition
├── Dockerfile.ranger
├── Dockerfile.spark
├── Dockerfile.superset
├── Dockerfile.trino
├── .dockerignore
├── .env.example                  # Local demo configuration template
├── .gitignore
├── LICENSE
└── README.md
```

> `certs/` and `.env` are generated locally and are not committed. Container build files and the Compose definition live at the repository root. Local caches (`.ruff_cache/`, `.zennotes/`, `.venv/`, `__pycache__/`) are gitignored and omitted.

---

<a id="try-it-now"></a>

## Try It Now

### Before You Run It

- Make sure Docker and Docker Compose are installed.
- Make sure `openssl`, `keytool`, `javac`, and `java` are available for certificate generation.
- Copy the configuration template: `cp .env.example .env`.
- Replace the placeholder secrets in `.env`: `SUPERSET_SECRET_KEY`, `TRINO_INTERNAL_SHARED_SECRET`, `CERT_CA_KEY_PASSWORD`, `CERT_KEYSTORE_PASSWORD`, and `CERT_TRUSTSTORE_PASSWORD`. Change the demo user passwords too if the machine is not isolated.
- Generate the local CA and keystores: `./scripts/gen-certs.sh`.
- Keep `RANGER_ADMIN_PASSWORD` in sync with the seeded Ranger admin account. The `admin` password is set by the Ranger image from `install.properties` when it first initializes the database, so changing only the `.env` value breaks `ranger-init.sh` authentication. Once the `ranger_db_data` volume exists, rotate the password in Ranger Admin instead.
- Keep `RANGER_DB_PASSWORD` in sync with `ranger.jpa.jdbc.password` in `config/ranger/ranger-admin-site.xml`; Ranger Admin reads the XML, not the environment variable. See Challenge #6.
- Bind published ports to loopback or firewall them, and only run this on a LAN you trust.
- Never feed real customer data through the demo producer.

| Service | URL | Username | Password |
| --- | --- | --- | --- |
| Superset | http://localhost:8088 | `admin` | `admin123` |
| Superset | http://localhost:8088 | `alice` / `bob` / `carol` | `alice123` / `bob123` / `carol123` |
| Trino | https://localhost:8443 | `admin` | `admin123` |
| Trino | https://localhost:8443 | `alice` / `bob` / `carol` | `alice123` / `bob123` / `carol123` |
| Ranger Admin | https://localhost:6182 | `admin` | `rangerR0cks!` |
| MinIO Console | http://localhost:9001 | `minio` | `minio123` |
| Redpanda Console | http://localhost:8085 | — | no authentication |

All values above come from `.env.example`; if you changed `.env`, use your values instead. These are intentionally weak demo credentials, and the ports bind to all host interfaces — only run this on a LAN you trust. `RANGER_ADMIN_PASSWORD` must match the password seeded for the Ranger admin account; it is not stored in `config/ranger/ranger-admin-site.xml`.

### Run the Validation Tests

The streaming suite covers payload parsing, Spark-native validation, duplicate handling, and the silver/DLQ DDL. It does not read Kafka or write to Nessie, MinIO, or Iceberg, so it does not need the rest of the stack to be healthy.

The `streaming/` directory is mounted read-only at `/opt/spark/bin/tests/` in the Spark containers, so the test can import the modules next to it. Run it with `spark-submit` from the `spark-kafka-to-iceberg` container:

```bash
docker compose exec spark-kafka-to-iceberg bash -lc '
  cd /opt/spark/bin/tests &&
  export PYTHONWARNINGS="ignore::ResourceWarning" &&
  /opt/spark/bin/spark-submit --master "local[1]" \
    test_validate_payload.py --verbose
'
```

Expected tail:

```text
test_valid_v2_event_and_refund (...) ... ok

----------------------------------------------------------------------
Ran 32 tests in 26.328s

OK
```

Notes:

- `--verbose` prints one line per test. Without it, `unittest` prints a single `.` per passing test.
- The whole `streaming/` directory is at `/opt/spark/bin/tests`, so `schema_registry`, `validate_payload`, and `validation_rules` are importable without extra `PYTHONPATH` setup.
- `PYTHONWARNINGS="ignore::ResourceWarning"` hides the harmless py4j `unclosed <socket.socket ...>` noise without hiding other warnings or test failures.
- Use `spark-submit`, not plain `python3 -m unittest`. Inside the Spark image, plain `python3` does not add the bundled PySpark libraries to `PYTHONPATH`, so every test is reported as `skipped` and the run looks green when nothing ran.
- The suite forces `local[1]` in `setUpClass`, so it will not appear in the Spark Master UI. That is intentional: these are unit-level behavior tests, not a cluster integration test.
- `spark-kafka-to-iceberg` must be running. If it is not, start it with `docker compose up -d spark-kafka-to-iceberg`.

---

<a id="license-contributing"></a>

## License & Contributing

Released under the [MIT License](LICENSE) © 2026 Marwan Mohamed Zidane.

Issues, ideas, and contributions are welcome. If you plan to run or extend the stack, open an issue first so the change can be scoped. This is a local demo: never commit `.env`, `certs/`, or any real customer data, and do not expose the demo ports to the internet.
