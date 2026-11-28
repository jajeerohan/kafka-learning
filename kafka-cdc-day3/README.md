# Day 3: KafkaTemplate + KafkaListener vs Kafka Streams

A small Spring Boot project for learning CDC processing. Both approaches receive
exactly the same mock Debezium JSON events and apply the same rule: forward only
updates (`op=u`) whose new numeric balance is strictly below 10000. Both forward
the original key and JSON unchanged. This is not a threshold-crossing detector.

```
POST /cdc/customer/101 (mock Debezium)
             |
        KafkaTemplate
             |
        customer-cdc (3 partitions)
             |
       +-----+----------------------+
       |                            |
  @KafkaListener                Kafka Streams
  group: customer-cdc-          application-id: customer-
  traditional                   cdc-streams
       |                            |
  same CdcFilter rule           same CdcFilter rule
       |                            |
  KafkaTemplate.send()          KStream.to()
       |                            |
  low-balance-alerts-           low-balance-alerts-
  traditional                   streams
```

## 1. Prerequisites

- Java 21
- Maven 3.6.3 or newer (or IntelliJ's bundled Maven)
- Docker Desktop / Docker Engine with Compose
- Ports 8080 and 9092 free

The project pins Spring Boot 3.5.10 and Apache Kafka broker 4.0.2 for a local
learning lab. Spring Boot manages the Kafka client and Streams library versions.
The broker is a single local KRaft node, not a production cluster.

## 2. Start Kafka

From this directory:

```bash
docker compose up -d
docker compose logs -f kafka
```

Press Ctrl+C to stop following logs (Kafka remains running). Confirm readiness:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

If you already have the Day 2 Kafka container listening on port 9092, you can
reuse it and skip Compose. Do not start a second Kafka on the same port. Old
records may be replayed by the new group IDs. Compose commands below assume
this project's Compose broker; use `docker exec <container-name>` instead
if reusing an existing container.

## 3. Start Spring Boot

Open `pom.xml` in IntelliJ as a Maven project and run `KafkaCdcApplication.java`,
or run:

```bash
mvn spring-boot:run
```

Wait until the application has started. Spring creates three topics (three
partitions, one replica each). Both processing implementations start in the same
application with separate consumption identities, so neither steals the other's
partition assignments.

## 4. Open two terminals to inspect the outputs

Traditional:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic low-balance-alerts-traditional --from-beginning --property print.key=true
```

Kafka Streams:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic low-balance-alerts-streams --from-beginning --property print.key=true
```

These display retained output, including any previous test runs. Compare newly
arriving records in the two terminals; ordering across partitions is not global.

## 5. Publish test events

In Postman, use POST `http://localhost:8080/cdc/customer/101`, choose Body > raw >
JSON, and paste `samples/update-low.json`. Or use a terminal from the project root:

```bash
curl -X POST http://localhost:8080/cdc/customer/101 -H "Content-Type: application/json" --data-binary "@samples/update-low.json"
```

On Windows PowerShell use `curl.exe` instead of `curl` (same arguments).
The HTTP response reports the Kafka input partition and offset once the publish
is acknowledged; it does not mean either processor has finished.

Both output topics should receive the same key (`101`) and original JSON:

```json
{
  "before": {"id": 101, "name": "Rahul", "balance": 50000},
  "after": {"id": 101, "name": "Rahul", "balance": 5000},
  "op": "u",
  "source": {"db": "banking", "table": "customer"},
  "ts_ms": 1795500000000
}
```

Repeat the request with the other files. These are independent test cases, not
an ordered history of a real database row.

| File / operation | Both outputs |
| --- | --- |
| `insert.json` | No record |
| `update-low.json` | One record each |
| `update-normal.json` | No record |
| `update-boundary.json` | No record (10000 exactly) |
| `delete.json` | No record |
| `snapshot.json` | No record |
| Tombstone (endpoint below) | No record |

To send a real Kafka tombstone (not the string "null"):

```bash
curl -X POST http://localhost:8080/cdc/customer/101/tombstone
```

## 6. Which files should I read?

All six main Java classes are in `src/main/java/com/learning/kafkacdc/`.

1. `CdcController.java`: REST endpoint that acts as mock Debezium, publishing raw JSON.
2. `CdcFilter.java`: shared business logic, parses with Jackson JsonNode; supports
   schema-less and schema/payload JSON envelopes with a numeric balance.
3. `TraditionalConsumer.java`: `@KafkaListener` reads a record, checks the shared
   rule, then calls `KafkaTemplate.send()` and waits for broker acknowledgement.
4. `CustomerStreamsConfig.java`: `StreamsBuilder.stream()` reads records;
   `filter()` applies the rule; `to()` writes matching records automatically.
   `Consumed.with()` and `Produced.with()` specify String SerDes; `peek()` just
   logs a diagnostic message and does not change the event.
5. `KafkaTopicConfig.java`: creates the input and output topics.
6. `KafkaCdcApplication.java`: starts the application.

`application.yml` configures the connection, producer, consumer and Streams.
No DTOs, repositories, interfaces, custom serializers, databases or additional
microservices are needed for this exercise.

## 7. Compare the two approaches

| Traditional | Kafka Streams |
| --- | --- |
| `@KafkaListener` | `builder.stream()` |
| `if (cdcFilter...)` | `.filter(cdcFilter::isLowBalanceUpdate)` |
| `KafkaTemplate.send()` | `.to()` |
| Kafka consumer group ID | Streams application ID |
| Spring listener manages commits | Kafka Streams manages its own commits |
| Serializer / deserializer settings | `Serdes.String()` |

The REST producer is common to the two implementations. In a real CDC project,
Debezium/Kafka Connect replaces that mock producer. This lab uses a plain String
key (`101`) to match Day 2's endpoint. Real Debezium keys often contain JSON
primary-key fields and may include a schema wrapper. Both processors treat the
key as an opaque String and preserve it, but real connector settings must be checked.

## 8. Run the tests (no Kafka broker required)

```bash
mvn test
```

One test class checks the shared filter, the traditional consumer with a mocked
KafkaTemplate, and the actual Streams topology with TopologyTestDriver. This is
not a live-broker integration test.

## 9. Inspect offsets and replay

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group customer-cdc-traditional
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group customer-cdc-streams
```

The two groups track independent offsets. Restarting with the same IDs resumes
from their valid committed offsets; `earliest` only applies when those are missing
or invalid. On a disposable local lab, changing the listener group ID and Streams
application ID will let the new identities read retained input from the beginning.
That will write more output records. Do not reset offsets in production casually.

## 10. Stop the lab

Stop Spring Boot and the console consumers (Ctrl+C), then:

```bash
docker compose down
```

Do not assume data survives container removal. This Compose file deliberately
uses the image defaults without a named persistent data volume.

## Deliberate learning-lab limitations

- No actual database or Debezium connector yet; this is the Day 3 mock CDC setup.
- Both implementations use ordinary at-least-once processing for successful
  records, not end-to-end exactly-once semantics. A crash after writing an output
  but before committing input progress can produce duplicate output.
- The traditional consumer waits for the send result before returning, and uses
  RECORD ack mode. One record per poll keeps the demo's blocking send simpler.
  No custom retry or dead-letter configuration is included. Default Spring Kafka
  error recovery can eventually skip failed records; Streams can stop on processing
  exceptions, depending on configuration. The examples target valid CDC JSON.
- Integer/numeric balances only; connector-specific decimal encodings, SMTs and
  production security are intentionally excluded. All example data is fictional.
- Validation in the creation environment: source/configuration and ZIP structure
  reviewed, but Maven compilation, unit tests and live Kafka execution could not
  be performed (Maven/Docker unavailable and Maven Central unreachable).

References: https://kafka.apache.org/40/getting-started/docker/ and
https://docs.spring.io/spring-boot/reference/messaging/kafka.html
