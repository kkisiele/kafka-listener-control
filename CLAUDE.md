# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

Spring Boot 4.2 / Java 25 / Maven. There is no `mvn` on PATH and no wrapper; use IntelliJ's bundled Maven (invoke via `sh`, running it directly gives "permission denied"):

```
MVN='/Applications/IntelliJ IDEA.app/Contents/plugins/maven/lib/maven3/bin/mvn'
sh "$MVN" -q -o test                                   # all tests (offline)
sh "$MVN" -q -o test -Dtest=ListenerControlConsumerTest            # one class
sh "$MVN" -q -o test -Dtest=ListenerControlConsumerTest#methodName # one method
sh "$MVN" spring-boot:run                              # run the app on :8080
```

Tests use `@EmbeddedKafka`, so no external broker is needed. `docker-compose.yml` is an optional external Kafka (the comment there refers to an `EmbeddedKafkaConfig.java` that you would remove). `ControlTopicSeed` is demo-only: it seeds the control topic right after the embedded broker starts.

macOS note: BSD `sed` needs `-i ''` and has no `\b`; use perl for word-boundary replacements.

## Architecture

The app demonstrates controlling Kafka listener containers (start/stop) at runtime through a **compacted control topic** (`demo.listener-control.topic`, default `listener-control`). Everything lives in `com.example.kafkademo.control`.

- `ListenerControlConsumer` (`SmartLifecycle`) reads the control topic. It has no consumer group and no committed offsets, so every app instance reads the whole topic.
  - `start()` first **replays** the topic synchronously up to the end offsets (30s timeout) and keeps the latest status per listener. It then starts a daemon thread, `listener-control-live`, that follows new records.
  - Its phase is `KafkaListenerEndpointRegistry.getPhase() - 1`, so the replay finishes before the listener containers start. The registry is looked up through `ObjectProvider`, because Spring starts a lifecycle bean's dependencies first regardless of phase.
  - `stop()` calls `consumer.wakeup()`, joins with a timeout (default 15s), then interrupts. Invalid messages are skipped and never kill the live loop.
- `ListenerControlService.setState(id, status)` handles both startup and live mode. It sets `container.setAutoStartup(...)`, and it starts or stops the container only if `registry.isRunning()`. Before that point it just records state, which is why the consumer can safely call it during replay.
- `ControlMessageParser` validates control records (format below). `ListenerStatus` and `ListenerCommand` are the value types.
- `ListenerControlController` exposes `GET /listeners` and `POST /listeners/{id}/{status}`. The POST publishes to the control topic rather than touching containers directly.
- `ListenerControlConfiguration` wires the dedicated `controlTopicConsumer` bean, the consumer bean and the `NewTopic` (created when `demo.listener-control.create-topic=true`).

`DemoProducer`, `DemoConsumer` and `MessageController` (`POST /send`) are the demo workload being controlled.

## Controlling listeners

```
curl localhost:8080/listeners                                  # get status of all listeners
curl -X POST localhost:8080/listeners/demo-listener-b/STARTED  # change status (STARTED or STOPPED)
```

The POST returns 202 once the command is published to the control topic. The listener changes state asynchronously, so call GET again to see it. An unknown id returns 404. The Kafka record key is `<spring.application.name>:listener:<listenerId>` and the value is `{"status":"STARTED"}`.

## Control record format

Key: `<spring.application.name>:<type>:<name>`. Only `type = listener` is supported now, for example `kafka-demo:listener:demo-listener-a`. The type segment leaves room for other resources later, for example `<app>:cache:<cache-name>`. Names may contain colons. The value is JSON: `{"status":"STARTED"}` or `{"status":"STOPPED"}`.

- Records whose key prefix is a different app name are ignored, so several apps can share one topic.
- Records of another type (for example `cache`) are ignored (DEBUG log).
- A null key, a key without the `app:type:name` form, a null value (tombstones are not supported), invalid JSON, a missing or non-string `status`, or an unknown status is logged at WARN and skipped.
- The topic is compacted, so the latest record per key wins on replay.

## Tests

`ListenerControlConsumerTest` is a unit test with a mocked `Consumer`. `ListenerControlLiveTest` and `ListenerControlStartupTest` are integration tests on the embedded broker.
