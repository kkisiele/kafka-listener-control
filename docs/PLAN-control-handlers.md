# Plan: route control records to handlers by key type

Status: proposal, nothing implemented yet.

## Goal

Today the control topic only carries listener commands, and the whole pipeline is listener specific
(`ControlMessageParser` returns a `ListenerCommand`, `ListenerControlConsumer` calls `ListenerControlService`).

We want the consumer to be generic. It reads a record, takes the **type** (the second segment of the key
`<app>:<type>:<name>`), and runs the handler registered for that type:

```
foo-app:listener:stocks  ->  ListenerControlHandler   (type "listener")
foo-app:cache:users      ->  CacheControlHandler      (type "cache", later)
```

The handler is told whether the record comes from the **startup replay** or from the **live** loop.

## Target design

```
ControlTopicConsumer  (SmartLifecycle, phase = registry phase - 1)   <- today's ListenerControlConsumer
   |  replay()  -> latest record per key  -> dispatcher.dispatch(record, REPLAY), then onReplayComplete()
   |  follow()  -> every record            -> dispatcher.dispatch(record, LIVE)
   v
ControlDispatcher
   |  ControlKey.parse(record.key())  -> app / type / name        (other app -> ignore, malformed -> WARN skip)
   |  handlers.get(type)              -> unknown type -> DEBUG ignore
   v
ControlHandler  (one Spring bean per type)
   |  handle(name, value, mode)
   v
ListenerControlHandler -> parses {"status":"..."} -> ListenerControlService.setState(name, status)
```

### New types (package `com.example.kafkademo.control`)

| Type | Role |
|---|---|
| `ControlKey` (record `app`, `type`, `name`) | `parse(String)` returns `Optional<ControlKey>` for a valid key and `format(app, type, name)` builds one. It replaces the key logic in `ControlMessageParser`, and the controller and `ControlTopicSeed` use `format` too. The name may contain `:`. |
| `ControlMode` (enum `REPLAY`, `LIVE`) | Tells the handler where the record comes from. |
| `ControlHandler` (interface) | `String type()`<br>`void handle(String name, String value, ControlMode mode)`<br>`default void onReplayComplete() {}` |
| `ControlDispatcher` (`@Component`) | Takes `List<ControlHandler>` and builds `Map<type, handler>`. A duplicate type fails startup. `dispatch(ConsumerRecord, ControlMode)` does the app filter, the type lookup and the handler call. A handler exception is caught and logged, and never kills the loop. |
| `ListenerControlHandler` (`@Component`) | `type()` is `"listener"`. It owns the value parsing that `ControlMessageParser` does today (`{"status":"STARTED"\|"STOPPED"}`) and then calls `ListenerControlService.setState`. |

### Replay vs live

- **Replay** keeps today's behaviour: read up to the end offsets (30s timeout) and keep the **latest record per full
  key** (`app:type:name`). Then dispatch those with `REPLAY` in offset order, then call `onReplayComplete()` once on
  every handler. This replaces the `TreeMap<String, ListenerStatus>` dedupe, which is listener specific today.
- **Live** dispatches every record as it arrives with `LIVE`.
- `ListenerControlHandler` passes the work to `setState` either way. **Keep the `registry.isRunning()` check in
  `ListenerControlService`.** The live thread starts before the registry starts the containers. A `LIVE` record can
  therefore arrive while the registry is not running yet, and it must only record state and not start anything.
  `mode` is information for handlers, not a replacement for that check. A cache handler could use it to skip
  invalidations during replay, or to warm the cache once in `onReplayComplete()`.
- Tombstones (null value) go to the handler unchanged. `ListenerControlHandler` keeps skipping them with a WARN, as
  now. Other handlers can decide differently, for example a cache handler could treat one as "clear".

### Startup ordering

Unchanged. The consumer stays at phase `registry.getPhase() - 1` and is still wired through `ObjectProvider`. A new
handler whose effect must happen before another lifecycle bean needs to be reasoned about separately. Replay is
synchronous inside `start()`, so handlers see all replayed records before the phase after it starts.

### Naming

Once the consumer is generic, `ListenerControlConsumer` is misleading. Proposed: rename it to
`ControlTopicConsumer` and keep the `listener-control` topic name and the `demo.listener-control.*` properties
as they are (changing config is a separate concern).

## Steps

Each step compiles and passes the tests on its own, so each can be its own commit.

1. **Introduce `ControlKey`.** It holds the parse and format logic. `ControlMessageParser` uses it internally.
   Add `ControlKeyTest`, moving the key cases out of `ControlMessageParserTest`. No behaviour change.
2. **Add `ControlMode`, `ControlHandler` and `ControlDispatcher`** with unit tests: routing by type, unknown type,
   other app, malformed key, duplicate handler type, handler exception swallowed.
3. **Add `ListenerControlHandler`.** Move the value parsing and its cases from `ControlMessageParserTest` into
   `ListenerControlHandlerTest`. `ListenerCommand` and `ControlMessageParser` are now unused, so delete them.
4. **Switch the consumer to the dispatcher.** Replace the `parser` and `service` constructor arguments with the
   dispatcher. Replace `getListenerStatuses()` with a generic "latest record per key" replay followed by
   `onReplayComplete()`. Rename the class to `ControlTopicConsumer` and update `ListenerControlConfiguration` and
   the javadoc references. In `ListenerControlConsumerTest` (renamed accordingly) use a recording fake handler
   and assert `REPLAY` vs `LIVE` and the order of calls.
5. **Controller and seed.** `ListenerControlController` and `ControlTopicSeed` build keys through
   `ControlKey.format`. The key format on the wire does not change.
6. **Docs.** Update `CLAUDE.md` (architecture section and "Control record format": handler per type, how to add
   one, replay vs live). Remove or update this plan once it is done.

## Tests to keep green (unchanged behaviour)

- `ListenerControlStartupTest`: a listener stopped on the topic does not start with the app.
- `ListenerControlLiveTest`: live start and stop through the topic and through REST, and the phase assertion.
- The live-loop robustness cases (a bad message and an unexpected runtime exception do not kill the loop; `stop()`
  does not let a stuck live thread apply further commands).

## Open questions

1. Should a handler get the raw `ConsumerRecord` (offset, timestamp, headers) instead of `(name, value, mode)`?
   Proposal: start with the small signature and widen it only when a handler needs more.
2. Replay dedupe is per full key. Is that right for future types, or should a handler be able to ask to see every
   replayed record (for example an event-style type)? Proposal: per full key, since the topic is compacted anyway.
3. Rename `ListenerControlConsumer` to `ControlTopicConsumer` as part of this change, or in a separate commit?
4. Should an unknown type be logged at DEBUG (proposed, because other apps and future types share the topic) or at
   WARN?
