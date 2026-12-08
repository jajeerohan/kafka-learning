# Day 4: Real CDC with Debezium and Spring Boot

A small, local learning project. It extends the Day 3 example: the REST mock producer is gone. PostgreSQL changes now produce **real Debezium events**. Both Java implementations run together and use the same filtering rule. No JDBC code, repositories, DTOs or extra infrastructure are needed in Spring Boot.

## 1. What we are building

```text
SQL INSERT / UPDATE / DELETE
             |
         PostgreSQL (WAL)
             |
         Debezium inside Kafka Connect
             |
      banking.public.customer (3 partitions)
             |
     +-------+-----------------+
     |                         |
 @KafkaListener            Kafka Streams
 KafkaTemplate             filter() / to()
     |                         |
 low-balance-alerts-       low-balance-alerts-
 traditional               streams
```

Rule: forward the original key and JSON value only when `op == "u"` and numeric `after.balance < 10000`. Every matching update is an alert, not just the first time the balance crosses the threshold. Insert, snapshot, delete, tombstone and exact 10000 are ignored. Both outputs are independent; the input is read by two different consumer groups. This is not a target database synchronization solution.

## 2. Requirements and versions

- Java 21 (check `java -version`); Maven 3.9+ (`mvn -v`). IntelliJ can use its bundled Maven.
- Docker Desktop with Compose v2 (`docker compose version`); Linux Docker Engine plus Compose also works. Allocate around 4–6 GB RAM for Docker if possible.
- Internet access on your machine for Maven and container image downloads.
- Optional: Postman. No database client is needed because `psql` is inside the PostgreSQL container.
- Spring Boot 3.5.10; Spring Kafka and Kafka Streams client versions managed by Boot; Kafka broker 4.0.2 (KRaft); Debezium Connect 3.2; PostgreSQL 16. These are learning versions, not a recommendation for the latest production patches. The PostgreSQL and Debezium image tags select a major/minor release series.

All ports are bound to localhost. Passwords are deliberately simple dummy values. Do not use these settings or real customer data in production.

## 3. File guide

| File | Why it exists |
|---|---|
| `compose.yml` | Runs PostgreSQL, Kafka and Kafka Connect with Debezium installed |
| `sql/init.sql` | Creates customer table, full before images and three initial rows |
| `connector/customer-connector.json` | Tells Debezium what database and table to watch |
| `sql/test-events.sql` | Runs sample changes and a rollback |
| `pom.xml` | Java dependencies and Maven build |
| `application.yml` | Kafka connection, consumer, producer and Streams settings |
| `KafkaCdcApplication.java` | Starts Spring Boot |
| `KafkaTopicConfig.java` | Creates two output topics |
| `CdcFilter.java` | Shared JSON parsing and business rule |
| `TraditionalConsumer.java` | Reads with listener, writes with KafkaTemplate |
| `CustomerStreamsConfig.java` | Defines the Streams topology |
| `CdcExampleTest.java` | Unit tests for the filter, listener and topology (no broker required) |
| `samples/*.json` | Small example payloads for reading; not used to generate real CDC |

The Java application has five main classes. There is no HTTP controller; you will test by running SQL. No application port 8080 is needed.

## 4. Start the infrastructure (exact order)

Extract the ZIP and open a terminal in `kafka-cdc-day4` (the folder containing `pom.xml`). Stop the Day 3 Kafka container first if it uses port 9092. For example, from the Day 3 folder run `docker compose down` or stop its standalone container with `docker stop kafka` if that is its name. Do not remove unrelated containers or volumes.

```sh
docker compose config
docker compose up -d
docker compose ps
```

The first start downloads images and initializes PostgreSQL. `postgres` and `kafka` should be healthy; `connect` should be running. Connect can take extra time to start. These commands use service names, not generated container names.

```sh
docker compose logs --tail=100 connect
docker compose logs --tail=100 kafka
docker compose logs --tail=100 postgres
```

Check `GET http://localhost:8083/connectors` in Postman. On a fresh lab it should return `[]`. `GET http://localhost:8083/connector-plugins` should include `io.debezium.connector.postgresql.PostgresConnector`.

On Windows PowerShell you can also use `curl.exe http://localhost:8083/connectors`; on macOS/Linux use `curl http://localhost:8083/connectors`.

### Check the database

```sh
docker compose exec postgres psql -U postgres -d banking
```

In `psql`:

```sql
SELECT * FROM customer ORDER BY id;
SHOW wal_level;
SELECT relreplident FROM pg_class WHERE oid = 'public.customer'::regclass;
```

Expected: three rows (101, 102, 103), `logical`, and `f` (full replica identity). Exit with `\q`. The init script runs only when the PostgreSQL volume is first created. You do not need to manually create the table.

### Create the input topic before registering the connector

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic banking.public.customer --partitions 3 --replication-factor 1
```

This makes the partition count predictable. The connector also has topic creation defaults for three partitions and one replica. Spring Boot will create the two output topics when it starts.

## 5. Register Debezium

The Connect container is a worker. It does not know which table to watch until you create a connector.

In Postman:

- Method: POST
- URL: `http://localhost:8083/connectors`
- Header: `Content-Type: application/json`
- Body: raw JSON; copy the entire contents of `connector/customer-connector.json`.

Or execute a single-line command from the project directory:

macOS/Linux:

```sh
curl -i -X POST http://localhost:8083/connectors -H 'Content-Type: application/json' --data-binary @connector/customer-connector.json
```

Windows PowerShell:

```powershell
curl.exe -i -X POST http://localhost:8083/connectors -H "Content-Type: application/json" --data-binary "@connector/customer-connector.json"
```

A successful creation normally returns HTTP 201. HTTP 409 can mean a connector already exists or Connect is rebalancing; check the connector list and status before retrying. Do not repeatedly recreate a working connector.

Check `GET http://localhost:8083/connectors/customer-connector/status`. Both connector and task 0 should be `RUNNING`. A running connector alone is not enough: inspect the task status and `trace` if it fails.

### What the connector JSON means

| Setting | Meaning |
|---|---|
| `connector.class` | Selects the PostgreSQL Debezium plugin |
| `tasks.max` | Maximum tasks; PostgreSQL connector uses one |
| `database.hostname`, `port`, `dbname` | Connect uses `postgres:5432`, database `banking` |
| `database.user`, `password` | Local demo login; PostgreSQL superuser is used only for simplicity |
| `topic.prefix` | The first part of the source topic name |
| `table.include.list` | Capture only `public.customer` |
| `plugin.name=pgoutput` | PostgreSQL built-in logical decoding plugin |
| `slot.name` | Named replication slot, retains needed WAL |
| `publication.name` | PostgreSQL publication name |
| `publication.autocreate.mode=filtered` | Create a publication for included tables |
| `snapshot.mode=initial` | Read existing rows on first start, then stream new changes |
| `tombstones.on.delete=true` | Emit a keyed null value after a delete event |
| `key/value.converter` | Encode Connect data as JSON |
| `key/value.converter.schemas.enable=false` | No extra schema/payload wrapper |
| `topic.creation.default.*` | Partition and replication defaults for new data topics |

The source topic is `banking.public.customer` (prefix + schema + table). There is no SMT to unwrap the event, because the Java filter needs `op` and `after`.

## 6. Inspect the raw CDC topic

Open a second terminal and run:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic banking.public.customer
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic banking.public.customer --from-beginning --property print.key=true --property print.partition=true --property print.offset=true
```

The last command stays open. Ctrl+C stops the inspection consumer only. On a fresh setup, wait until you see three `op:"r"` snapshot events. Record order across partitions can vary. A shortened value:

```json
{"before":null,"after":{"id":101,"name":"Rahul","balance":50000},"op":"r","source":{"db":"banking","schema":"public","table":"customer"}}
```

The Kafka key is separate from the value and should look like `{"id":101}`. The real event has more metadata, including source log position and timestamps. After the snapshot, SQL changes produce `c`, `u`, `d` events. A delete also produces a separate tombstone with an actual null Kafka value, not the string `"null"`.

## 7. Run Spring Boot

Open `pom.xml` in IntelliJ and select JDK 21. Wait for dependencies to download. You can run `KafkaCdcApplication.main()` directly, or run:

```sh
mvn clean test
mvn spring-boot:run
```

The tests need no live infrastructure. They check the filter and simulate both Java processing approaches (Mockito and TopologyTestDriver). They do not test Debezium or Docker. The application itself needs the real broker and input topic. It is a non-web application. Leave it running in a terminal or IntelliJ.

### application.yml explained

- `bootstrap-servers: localhost:9092`: Spring Boot runs on your laptop, not in Docker.
- Producer StringSerializer: sends the unchanged JSON key/value as bytes. `acks: all` waits for all current in-sync replicas; idempotence protects producer retries.
- Consumer StringDeserializer: reads the JSON as text. `enable-auto-commit: false` lets Spring handle commits. `ack-mode: record` commits after each successful listener call (subject to error-handler behavior).
- `auto-offset-reset: earliest`: new groups read retained history; existing valid offsets take priority.
- `max-poll-records: 1`: deliberately small for learning; not a performance recommendation.
- `streams.application-id`: logical Streams application identity and consumer group. Do not share it with the traditional group.
- `num.stream.threads: 1`: one processing thread; multiple partitions are still readable.
- `processing.guarantee: at_least_once`: replay can produce duplicate alerts. No exactly-once claim is made.
- String SerDes are explicit in the topology and also set as defaults.

### Read the code in this order

1. `KafkaTopicConfig`: two output topics, three partitions and one replica each. The input is already created in step 4.
2. `CdcFilter`: `readTree()` parses text into a JSON tree. If the JSON has a `payload` wrapper, use that. Return true only for `op=u` and numeric balance below 10000. Null key/value and non-matching operations return false. Malformed JSON raises an exception; production recovery/DLQ is not implemented.
3. `TraditionalConsumer`: `@KafkaListener` reads one record at a time. It passes the key/value to the filter. If true, `KafkaTemplate.send(...).get()` waits for the output write acknowledgement before returning. Spring can then commit the input offset. A crash between output and input commit can cause a duplicate; the default error handler may recover/skip some failed records after retries, so this is not a guaranteed lossless error-handling setup.
4. `CustomerStreamsConfig`: `@EnableKafkaStreams` starts Streams infrastructure; `StreamsBuilder` defines the input. `Consumed.with()` sets the read SerDes; `filter()` applies the same method; `peek()` prints a diagnostic message; `to()` writes matching records using the specified SerDes. No explicit listener or template is needed. `peek` is not a delivery acknowledgement.
5. Both read the same input with independent group IDs. Both forward unchanged JSON key and value. They do not share offset progress or output topic offsets.

## 8. Generate real events

Keep the raw input consumer running if desired. In a new terminal:

```sh
docker compose exec postgres psql -U postgres -d banking
```

Run one SQL statement at a time to see the event immediately:

```sql
UPDATE customer SET balance = 5000 WHERE id = 101;
UPDATE customer SET balance = 25000 WHERE id = 101;
UPDATE customer SET balance = 10000 WHERE id = 101;
INSERT INTO customer VALUES (104, 'Neha', 5000);
UPDATE customer SET balance = 8000 WHERE id = 104;
DELETE FROM customer WHERE id = 104;
BEGIN;
UPDATE customer SET balance = 1000 WHERE id = 102;
ROLLBACK;
```

These statements are also in `sql/test-events.sql`. Run the sequence once on the fresh setup, or use `\i` only if the file is available inside the container (the test file is not mounted by default). For a single command on macOS/Linux, `docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -d banking < sql/test-events.sql`. On Windows, paste the SQL into psql as above.

Expected for the first run on a clean setup, with no failures:

| Operation | Raw CDC | Each output topic |
|---|---|---|
| Initial 3 customers | 3 snapshot `r` | None |
| Update 101 to 5000 | `u` | One alert |
| Update 101 to 25000 | `u` | None |
| Update 101 to 10000 | `u` | None |
| Insert 104 at 5000 | `c` | None |
| Update 104 to 8000 | `u` | One alert |
| Delete 104 | `d` and tombstone | None |
| Rollback update 102 | No committed row event | None |

Expected total: 2 alerts in each output topic, 10 raw records including 3 snapshots and 1 tombstone (ignoring retries/other runs). Offset numbers and ordering can differ across topics and partitions.

Inspect the two outputs in separate terminals:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic low-balance-alerts-traditional --from-beginning --property print.key=true --property print.partition=true --property print.offset=true
```

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic low-balance-alerts-streams --from-beginning --property print.key=true --property print.partition=true --property print.offset=true
```

Each should contain the same two original CDC JSON values, with the same respective keys. The Streams and traditional partitions/offsets are independent. Allow a short time for asynchronous processing. Read the payload rather than relying on log messages alone.

## 9. Recovery exercises

### Stop Debezium, keep PostgreSQL running

```sh
docker compose stop connect
docker compose exec postgres psql -U postgres -d banking -c "UPDATE customer SET balance=7000 WHERE id=102;"
docker compose start connect
```

Check the status endpoint again. With the replication slot, logs and Connect offsets intact, Debezium should catch up and both outputs should receive the update (duplicates possible after unclean failure). It should not take another initial snapshot if the completed snapshot offsets are retained.

Inspect the slot in PostgreSQL:

```sh
docker compose exec postgres psql -U postgres -d banking -c "SELECT slot_name, active, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots;"
```

A stopped connector can cause WAL retention and disk growth. Monitor this in production.

### Stop Spring Boot, keep Debezium running

Stop the Java application. Run:

```sh
docker compose exec postgres psql -U postgres -d banking -c "UPDATE customer SET balance=6000 WHERE id=103;"
```

The raw topic should receive the update while the app is stopped. Restart Spring Boot with the same group/application IDs. Both should resume using their committed Kafka offsets and process the pending update. A crash can replay uncommitted work.

### View consumer lag

```sh
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --list
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group customer-cdc-traditional
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group customer-cdc-streams
```

`CURRENT-OFFSET` = committed next position, `LOG-END-OFFSET` = end, `LAG` = difference. Streams commits are periodic so reported lag may not immediately be zero. A new group or application ID can replay retained input; changing a Streams ID also changes its state namespace. Only experiment in this local lab.

## 10. Docker Compose and networking

| Property | What it does |
|---|---|
| `wal_level=logical` | Enables logical decoding in PostgreSQL |
| `volumes` | Keep PostgreSQL data, replication slot and Kafka logs across normal stops/restarts |
| `KAFKA_PROCESS_ROLES` | One node is both broker and controller (KRaft) |
| `KAFKA_LISTENERS` | Where Kafka binds sockets |
| `KAFKA_ADVERTISED_LISTENERS` | Addresses Kafka tells its clients to use |
| `KAFKA_CONTROLLER_*` | Controller communication and quorum membership |
| `KAFKA_*REPLICATION_FACTOR: 1` | Allow internal topics on one broker |
| `BOOTSTRAP_SERVERS` | Connect uses the internal listener `kafka:19092` |
| `GROUP_ID` | Connect worker group, NOT a Spring consumer group |
| `CONFIG_STORAGE_TOPIC` | Stores connector configuration |
| `OFFSET_STORAGE_TOPIC` | Stores source log progress |
| `STATUS_STORAGE_TOPIC` | Stores connector/task status |
| `CONNECT_*_REPLICATION_FACTOR` | Allow Connect internal topics with one broker |
| `OFFSET_FLUSH_INTERVAL_MS` | Periodic source offset flush interval (5 seconds here) |
| `healthcheck` / `depends_on` | Wait for Kafka and PostgreSQL readiness before starting Connect |

On your laptop: `localhost:9092` (Kafka), `localhost:5432` (database), `localhost:8083` (Connect REST). Inside Docker: `kafka:19092`, `postgres:5432`. `localhost` inside a container means that container itself. The controller port is not used by Spring Boot or Debezium.

## 11. Connect REST API cheat sheet

Base: `http://localhost:8083`.

| Method | Endpoint | Use |
|---|---|---|
| GET | `/connector-plugins` | Installed plugins |
| GET | `/connectors` | Connector names |
| POST | `/connectors` | Register using name + config JSON |
| GET | `/connectors/customer-connector/status` | Connector and task health |
| GET | `/connectors/customer-connector/config` | View config (can contain secrets) |
| PUT | `/connectors/customer-connector/pause` | Pause |
| PUT | `/connectors/customer-connector/resume` | Resume |
| POST | `/connectors/customer-connector/restart?includeTasks=true&onlyFailed=true` | Restart failed connector/tasks |
| DELETE | `/connectors/customer-connector` | Remove connector configuration; does not wipe all data/offsets/slot |

Use Postman for each command. Do not change real office connector configurations without authorization.

## 12. Troubleshooting

| Symptom | Check / fix |
|---|---|
| Port already allocated | Stop the old Day 3 Kafka stack or other process using 9092, 5432 or 8083. |
| Connect REST unavailable | `docker compose ps`, `docker compose logs connect`; wait until worker ready. |
| Connect internal topic replication error | Verify all three Connect replication factors are 1; check broker readiness. |
| Connector task FAILED | Read `trace` from status and Connect logs; check DB credentials, WAL level, publication, table name. |
| No snapshot records | Check topic name, task state, table contents and existing saved offsets. Initial snapshot does not repeat on every restart. |
| No `before` fields | Verify `REPLICA IDENTITY FULL` on the monitored table. |
| Kafka client cannot connect | Host app uses localhost:9092; Connect uses kafka:19092. Inspect advertised listeners. |
| Raw event exists but no output | Check op, numeric balance, threshold, group lag and app logs. A snapshot/insert is intentionally filtered. |
| Streams missing source topic | Create the input topic first and verify it exists. |
| Duplicate output | At-least-once processing; inspect restart history and distinguish Kafka retry duplicates from repeated SQL updates. |
| Maven dependency error | Check JDK 21, Maven settings, network and dependency resolution. Avoid overriding Kafka versions at random. |

## 13. Stop or reset the lab

Stop Java with Ctrl+C or IntelliJ Stop. Preserve data:

```sh
docker compose stop
```

Restart later: `docker compose start` or `docker compose up -d`. Named volumes retain DB and Kafka data. If containers are removed using `docker compose down`, volumes are still retained by default.

For a complete **destructive local reset only**, stop Java, then:

```sh
docker compose down -v
docker compose up -d
```

This deletes the lab's database, Kafka topics and offsets. If changing the topology later, local Streams state may also need cleanup while stopped; this stateless topology has no application state store. Repeat steps 4–8, including input creation and connector registration. Never use volume deletion as a production recovery technique.

## 14. What we intentionally did not add

No real bank data, Schema Registry, custom retry/DLT code, state stores, database sink or distributed transactions. We will add those concepts as separate lessons. This is an alert pipeline, not full data synchronization. Both paths use at-least-once-style processing under normal conditions; failure handling is deliberately basic and different between a listener and Streams.

Validation performed during package creation: source files and configuration inspected, JSON/YAML/XML parsed, ZIP integrity checked. Java 21 is available in the authoring environment, but Maven, Docker and access to Maven Central are not. Compilation, unit test execution and end-to-end container testing were not performed. Use the steps above to validate on your laptop.

## 15. Official references

- Kafka 4.0 Docker quickstart: https://kafka.apache.org/40/getting-started/quickstart/
- Kafka design: https://kafka.apache.org/40/design/design/
- Debezium 3.2 tutorial: https://debezium.io/documentation/reference/3.2/tutorial.html
- PostgreSQL connector: https://debezium.io/documentation/reference/3.2/connectors/postgresql.html
- Spring Kafka Streams: https://docs.spring.io/spring-kafka/reference/streams.html
- Spring Kafka 3.3 documentation: https://docs.spring.io/spring-kafka/reference/3.3/index.html
