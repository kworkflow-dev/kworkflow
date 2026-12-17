# Order approval from a JetStream stream or a Kafka topic

A large order published to the `ORDERS` stream asks finance for approval, with no agent.
The server acks a message once the run has durably started and redelivers it after a
failure. It sends a message it can't handle to `dead.orders` with a `Kw-Error` header.
`kafka.yaml` does the same for the `orders.created` Kafka topic. There the server commits
the offset instead of acking, and dead-letters to `orders.dead`.

## Files

1. `workflow.yaml`. The `nats` `EventSource`, the `Workflow` and the `WorkflowTrigger`.
2. `kafka.yaml`. Optional. A `kafka` `EventSource` and a second `WorkflowTrigger` that
   starts the same `Workflow` from a Kafka topic. Apply it after `workflow.yaml`.

## Fill in

- In `workflow.yaml`, the NATS URL, the `finance` users, and `credentialsRef` if the
  server needs credentials.
- In `kafka.yaml`, the brokers, and `credentialsRef` and `tls` if the brokers need them.
- A `credentialsRef` Secret needs the annotation `kworkflow.dev/event-sources` listing the
  source: `orders` for NATS, `orders-kafka` for Kafka.
- The server must watch the `kagent` namespace (`server.namespaces` in the chart).

## Try it

Both streams must exist. With the `nats` CLI:

```sh
nats stream add ORDERS --subjects 'orders.>' --storage file --defaults
nats stream add DEAD --subjects 'dead.>' --storage file --defaults
nats pub orders.created '{"id":"o-42","total":2500}'
```

For Kafka, both topics must exist, or the brokers must create them. With the Kafka console
tools:

```sh
kafka-topics.sh --bootstrap-server kafka.kafka.svc:9092 --create --topic orders.created
kafka-topics.sh --bootstrap-server kafka.kafka.svc:9092 --create --topic orders.dead
echo '{"id":"o-43","total":2500}' | kafka-console-producer.sh --bootstrap-server kafka.kafka.svc:9092 --topic orders.created
```
