# 🕸️Noonly Retail Site Action-Tracking
**DISCLAIMER: Noonly is fictional and this is a local demo with self-signed certificates and default demo credentials**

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
- [License & Contributing](#license-contributing)

---

<a id="business-context"></a>

## 💼 Business Context:
- Noonly is a fictional retail website that started to pick up customers faster than anticipated creating pressure on OLTP
- Analysts used to query the OLTP directly for analytics workload which resulted in multiple failures
- Teams started read mirros of the OLTP as separation-of-concerns to support both operation and analytics
- Analytics suffered from the core design of regular RDBMS increasing the p95 query time as the data kept growing beside the lag of replication which resulted into a solution this repository illustrate
  
<a id="engineering-philosophy"></a>

## 🌐 Engineering philosophy behind the project
This is a chains-free project where I intended not to depend on any cloud solution and the platforms used are all open-sourced software where we are the one adminster the whole system with all its pros and cons whether the tech debt or the onboarding liability when a new hire don't know each lever do what

<a id="pros-cons"></a>

## Pros & Cons of stack choice:
| Pros                                                                                                                          | Cons                                                                                                        |
| ----------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| Everything is open source so, if the cloud bills goes up from one provider you can pivot to another one and lower egress cost | Technical debt here is huge at first but it get's cheaper by the the time the whole system gets established |
| It can be more secure than propeitary software as it can be reviewed by security teams                                        | Security can be a double-edged sword as AI agents are scanning everything public trying to find a breach    |
| Most of the software choices already exists in many cloud providers which can make migration far more easy                    | Managing the infrastructure can get hectic especially for small companies due to man power                  |
| Most of the softwares used are designed for scalability & federation upto Petabytes of data like Spark & Trino                | Onboarding for fresh stakeholders will take time here to mange to know each lever does what                 |
<!-- zen:cols=396,450 -->

<a id="technology-choices"></a>

## A Brief overview of why each software got chosen:
**All of the below technologies are open-sourced which made a big weight of why I chose them**
### Spark:
- Spark has master/worker architecture which make it highly scalable
- It has a version on almost every cloud solution so, migration can me a little bit easier
- Well supported in Kubernetes which my intention to run later on
- supports every major data source/format such as Parquet/Avro/ORC/JSON/CSV
- works well in python and can get better in JAVA especially when using user-defined function "not the best in python due to seriallization overhead"
- Supports Structured Streaming "which would work in most of streaming usecases" and Batch Processing 
### Kafka:
- Kafka is well established and can perform very well even when scalling to massive clusters
- Idempotent producer and transactions reduce duplicates; end-to-end exactly-once depends on the sink (see Challenges #5)
- Highly available through partition replication and rack-aware placement
- Decoupling consumers from producers can allow failure without breaking the whole pipeline and allows replaying history as long as kafka is configured to maintain it
- Allows connecting multiple pipelines and other platform/frameworks to it which eases down migration from one stack to another and opens up possiblities to other shapes of infrastructure

### Apache Iceberg:
- Iceberg is Open Table Format which allows psuedo-database behavior like optimistic-locking scenarios and ACID compliance especially in version 3 "which I didn't chose here since it's still not supported yet by the stack I chose"
- It works like Apache Hudi or Databricks' Delta Table so, technical debt is faily low in case of migration if needed
- Supports alot of modern query engines including the ones I used "Spark & Trino" 
- Handles massive amounts of data well enough if paired with the right catalog "We are talking Petabytes-sized data"
- If the catalog supports it, we can rollback after a wrong ingested data which can make work go smoothly "yeah we know it's late data" but we didn't corrupt the whole table and avoid the cleanup phase and just deletes the wrong snapshot of the table and start fresh after fixing the issue
- It allows different writing behavior according to the usecase, you can re-write the whole file in batching, or can add small files for streaming and collect them on read
### Nessie Catalog:
- An open-sourced project which supports the most beloved feature of git system but in data, the GLORIOUS "BRANCHING" which allows the 2 versions totally different and different users access different table, which make Work-Audit-Publish behavior a walk in the park
- It integerates well between different query engines 
- Supports Transactions on multitable with rollbacks, so it can support a OLTP design "take that with a huge grain of salt"

### Minio:
- Just a S3-compatible object store making swapping to cloud object store easierg 

### Apache Ranger:
- You can't let the data out in the wild without provinance and control, That's where Ranger plugs in to control who can access what "it has a validity period too like issueing a one-day access for table for quarter or annual reports so we can avoid revoking it manually"
- Ranger is a Role-Based Access Control System which been in existence since the Hadoop era so, it's well established "yeah it's old now and most people relies on cloud solution for this like AWS IAM"
- It can also has Row-Level Control like regional "Stakeholders in Europe only served data for Europe which can help compliance with GDPR and governmental laws of data locality"
- It has security zones which drastically minimizes blast radius when breaches occurs
- It supports modern Access control systems like LDAP or OAUTH2 which helps connecting everything together
  
### Apache Solr:
  - It's a sub-system for Ranger which allows tracking of activity on the data like who got denied from what and vice-verse "That's a big help when we trace a breach to know who was the source"
  - We can use to determine the usage on certain table and the hit rate on it

### Trino Query Engine:
- It's a distributed querying engine like spark which it has a major pro, we can connect it to external BI tools like Tableau which avoid having massive clusters for BI tools query engines, BI tool becomes a simple dashboard and hands off the querying part to Trino which is very efficient for open table formats and can scale drastically
- It integerates well with Apache Ranger and Nessie Catalog
- It allows query federation " mixing multiple sources types together in the same query like iceberg table & postgre database"
- It's designed to be interactive which alot of downstream users tends to interact with the data to explore it
- Supports multiple authentication methods like OAUTH2 and LDAP too "I opted for password authentication here for ease, in production we use either of them"

### Superset:
- One of the few BI tools that allows handing-off the query engine to be outside of it
- it supports multiple nodes existenance which can make separation of concerns exists
- Supports majority of needed analytics workloads and visuals
- It allows no-code charts which is great for non-technical users "this can bite us later when we have to handle a full table scan on 200M record"
- The only BI tool i found that supports Low-Refresh dashboard as low as 5 seconds "it works well in streaming dashboards like stocks and breach detection"
- It can have it's own RBAC control too if we want to make more tighlty controlled system

---

<a id="objectives"></a>

## Objective:
1) Track users behavior on e-commerce website
2) Have a place to land the data untampered from the website through kafka
3) Clean & transform as much as possible from bronze layer to silver layer
4) Have a Dead Letter Queue "DLQ" where incorrect data lands in to later re-integerated into the silver layer 
5) Add business logic to the silver layer to create a gold layer
6) Provide a sub-minute aggregate analytics that gives quick insights to tune the system such as promos & offers served directly from silver layer
7) Aggregate data that gives deeper insights on business performance
---

<a id="architecture"></a>

## Architecture:
![System architecture](docs/img/noonly_architecture_v4.svg)
As the clear layout of the whole architecture shows
1. Producer → Kafka topic events
2. Spark micro-batch (30 s) reads topic
3. Bronze: MERGE raw payload → nessie.streaming.events_raw
4. Validate → Silver MERGE into nessie.streaming.events, bad rows → DLQ
5. Gold job every 5 min → fact/dim/aggregate tables
6. Serving: Superset → Trino → Ranger (RLS) → Nessie → MinIO → Iceberg

<a id="spark-streaming-pipeline"></a>

### Spark Streaming pipeline design:
![Spark streaming flow](docs/img/spark_flowchart.svg)
This the flowchart where I extensivly focus on replay-ability of the pipeline since we all know how fragile and flaky streaming pipelines tends to be that's why I opted for MERGE INTO write pattern and big enough window "in my opinion at the moment" to merge into without go full rogue and scan the full table every single mini-batch, it's a fine balance that tends to be better the longer the pipeline stays up monitoring its performance
As shown above, the DLQ table is used as inserts which increases performance but hide duplication that's why the job that will run it for fixes and merges on the main tables has to use a hashing function like xxhash64() that available in spark "quick hash functiong with enough low probability of conflicts" to detect uniqueness and perform the needed transformation upon these unique rows and merge it into the main table **The RAM prices really stops me from making that job too**

---

<a id="gold-layer-pipeline"></a>

### Gold layer pipeline:
![Gold layer pipeline](docs/img/gold_layer_builder_flowchart.svg)
It works every 5 min to deliver relatively fresh data from silver layer to gold layer and it works using some sanity checks first and moves on deduplication of event from DLQ if found, add business properties to the tables and form aggregate & fact tables 

 ---
 
<a id="database-schema"></a>

### Schema of the database:
![Schema of the database](docs/img/schema_diagram.png)
![Schema of the database](docs/img/schema_ER_diagram.png)
The above diagrams illustrate how the schema is derived in that project including multiple tables for multiple usage, dimensions for deriving suplmentary data like customer names, address..etc & facts tables that state a fact like a item sold or refund happened or order has been put in and lastly, aggregate tables for our use-cases to have an overview over the business performance like daily sales, product inventory and so on

---
<a id="project-roadmap"></a>

## Project Roadmap:
| Feauture                              | Description                                                                                                                                                                                                                          | Status    |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------- |
| Parsing JSON & Protection             | Narrowing the difference between spark & python in parsing JSON format as much as possible & protection againest malicious out-of-size messages                                                                                      | ✅ Shipped |
| Medallion Data Lakehouse              | Bronze/Silver/Gold layers architecture widely used in nowadays businesses                                                                                                                                                            | ✅ Shipped |
| Dynamic Partition Pruning             | Merging data into a table doesn't scan the whole table as it grows                                                                                                                                                                   | ✅ Shipped |
| Detecting Faulty Rows                 | Enforcing data practices like filling NULLs or detecting out-of-bounds values                                                                                                                                                        | ✅ Shipped |
| SCD Type 2                            | Having a full history of any entity changes and keep non-active history                                                                                                                                                              | 🚧 WIP    |
| Maintenance Job for small files issue | Merge-on-read option is great for structured streaming pipelines but it create "small files problems" which as time passes it slows down read queries, so compression job and re-writes is a must according to the suitable workload | ⏳ Pending |
| Hide PII data in bronze layer         | After data ingestion from JSON, PII still can be extracted and has to be hashed inside the lakehouse or saved in restricted table to maintain per-customer analytics                                                                 | ⏳ Pending |
| Dead Letter Queue MERGE               | Fixing DLQ data as business stakeholders prefer and MERGE it into silver layer                                                                                                                                                       | ⏳ Pending |
| Soda Quality Governance               | Soda tool that can keep values in check and notify us if anything went sideway like null IDs or -ve prices                                                                                                                           | ⏳ Pending |
| Secure Kafka connection               | Using Kafka's binary protocol with TLS-encrypted listeners to secure data in transit                                                                                                                                                       | ⏳ Pending |
| Kubernetes Deployment                 | Deploying the whole stack on control/worker nodes in Kubernetes                                                                                                                                                                      | ⏳ Pending |
<!-- zen:cols=187,544,104 -->
<a id="project-challenges"></a>

## Project Challenges & Solutions:

### 1) Sub-minute aggregates — ✅ Solved
Sub-minute reads are served directly from the silver layer, which is refreshed every 30 s, instead of waiting for the 5-minute gold job. Additional analytics run on top of each refresh "predicate pushdown helps a lot each time a query engine hits the catalog for data location beside parquet metadata".

---

### 2) TLS in Trino & Ranger — ✅ Solved (local dev)
TLS encrypts traffic between Trino and Ranger; it is not the authentication or authorization mechanism itself. User authentication stays password-based in Trino, and Ranger enforces authorization. I used [mkcert](https://github.com/filosottile/mkcert) ("command-line tool that helps developers generate locally trusted certificates for localhost access") to issue a local development certificate, then loaded it into the Trino and Ranger Java truststores so each side can verify the other. This is a local-dev setup only: production should use certificates from a real CA and TLS 1.3.

---

### 3) Availability in Kafka — ⏳ Not attempted (hardware)
In production, Kafka provides availability through a replication factor of 3 and rack-aware placement, so a physical failure (e.g. a rack losing power) does not take down the cluster. The local demo runs a single broker (`replication.factor=1`), and I could not run a 3-broker setup because the machine does not have enough memory for it alongside the rest of the stack.

---

### 4) Gold layer builder trigger — 🚧 Workaround
The gold layer refreshes on a 5-minute timer inside the running streaming job. That is not a perfect solution for outages and failures; a workflow orchestrator such as Airflow or Kestra would handle retries and backfills far better. For now, reruns are bounded by `GOLD_OVERLAP_MINUTES`, and the `gold.gold_control` table records progress so a restart does not reprocess everything from scratch.

---

### 5) Exactly-once semantics — 🚧 Workaround (effectively-once)
Kafka's idempotent producer deduplicates retries at the broker using `(producerId, epoch, sequence)`, which prevents duplicate writes caused by retries. On the Spark side, delivery is at-least-once, so end-to-end exactly-once is not automatic. What this pipeline relies on is an idempotent sink: `MERGE INTO` against Iceberg, with a bounded lookback window for late-arriving data, makes replayed batches converge on the same table state — effectively-once rather than strictly exactly-once.

---

<a id="repository-structure"></a>

## Repository Structure:

```
.
├── assets/                       # Dockerfiles, docker-compose and MIT license
├── certs/                        # Local CA, certs and keystores (gitignored)
├── config/                       # Tailored configuration for each service
│   ├── ranger/
│   ├── spark/
│   ├── superset/
│   └── trino/
├── docs/
│   ├── img/                      # Architecture, pipeline and schema diagrams
│   └── ranger-policies.sample.json
├── producer/                     # Synthetic e-commerce event producer
├── reference/                    # Static retail reference data
├── scripts/                      # Certificate generation (gen-certs.sh)
├── streaming/                    # Spark jobs and shared validation logic
│   ├── kafka_to_iceberg.py       # Kafka -> bronze/silver/DLQ streaming job
│   ├── gold_builder.py           # Silver -> gold batch job
│   ├── payload_validation.py     # Payload classification and validation
│   ├── test_payload_validation.py
│   └── wap_compat_check.py       # Bronze/silver compatibility check
├── .env.example                  # Local demo configuration template
└── README.md
```

> `certs/` and `.env` are generated locally and are not committed. Container build files and the Compose definition live under `assets/`.

---

<a id="license-contributing"></a>

## License & Contributing:

Released under the [MIT License](assets/LICENSE) © 2026 Marwan Mohamed Zidane.

Issues, ideas and contributions are welcome. If you plan to run or extend the stack, open an issue first so the change can be scoped. This is a local demo: never commit `.env`, `certs/`, or any real customer data, and do not expose the demo ports to the internet.
