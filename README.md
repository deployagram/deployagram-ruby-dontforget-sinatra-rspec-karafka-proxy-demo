# Deployagram Ruby Don't Forget demo (Sinatra, RSpec, Karafka, HTTP Proxy)

The Ruby port of the Don't Forget demo, with Karafka as the Kafka client. The consumer reads suggestions from
`ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`, which holds Avro messages with their schemas in
the Confluent Schema Registry. For each suggestion it emails the Emailer over HTTP, through the Deployagram HTTP
Proxy. The other Don't Forget demos use the same topic and the same Emailer contract.

| Part | Choice |
|---|---|
| Kafka client | Karafka 2.6 (the consumer runs in its own process, as in production) |
| HTTP | Sinatra, served by Puma, for the health endpoint `GET /health` |
| Test runner | RSpec |
| HTTP Proxy routing | `Deployagram::RSpec.install` (the Deployagram Ruby packages in `LANGUAGES/ruby/deployagram-ruby/packages`) |
| Kafka recording | `Deployagram::Karafka.record_consumed`, subscribed to Karafka's `consumer.consumed` event |

## Layout

| Path | Purpose |
|---|---|
| `karafka.rb` | The Karafka application: the broker, the group and the topic route |
| `lib/dont_forget/suggestion_consumer.rb` | The consumer: decodes each message and calls the Emailer |
| `lib/dont_forget/server.rb` | Runs Puma (the health endpoint) and the Karafka server |
| `server.rb` | Starts the process for production-like runs |
| `spec/support/karafka_under_test.rb` | The process the tests start: the same server, with the Collector recorder subscribed |
| `spec/support/suggestion_support.rb` | The Kafka stack, the Emailer double, and starting and stopping the consumer process |

The application has no instrumentation. The recorder is subscribed only in the process the tests start.

## Run the application

```bash
bundle install
KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 EMAILER_BASE_URL=http://localhost:8080 \
  bundle exec ruby server.rb
```

## Run the tests

```bash
bundle install
bundle exec rspec
```

Docker must be running. `.env` holds the Deployagram licence key and cloud credentials, and `.deployagram` holds the
licence file. Both are copied from the other Ruby demos and are kept out of git.

The run finds or starts the Collector and the Proxy once, in `before(:suite)`, along with a KRaft Kafka broker and a
Schema Registry on the `deployagram` network. Each example:

1. starts the Karafka process, and waits until its health endpoint answers;
2. publishes an Avro suggestion to the topic;
3. waits up to 60 seconds for the Emailer double to receive the email, through the Proxy;
4. stops the Karafka process, so the record of the consumed message is made under this example's marker;
5. ends its sequence diagram in `after(:each)`.

## Notes on the Collector

- The Collector ignores a consumed-record placeholder whose topic, partition and offset it has already seen in the
  current test run. Each run starts a new broker, so offsets begin at 0 again. Until the run is flushed, a second
  local run of this demo therefore records no new consumed entry for the same coordinates. The CI pipeline flushes the
  run when the tests pass.
- The Collector reads the record's bytes from the broker in the background. The broker is stopped at the end of the
  suite, so a record that the Collector has not read by then keeps its placeholder without the decoded body.

## Status

- [x] Application: `karafka.rb`, `lib/dont_forget/` (consumer, Sinatra health endpoint, process runner, email client).
- [x] Service tests: `spec/suggestion_processing_spec.rb`. `bundle exec rspec` passes 1 of 1, and the Proxy records
  the Emailer call under the example's marker.
- [x] The consumed record is recorded under the example's marker, checked with a fresh topic name for the run.
- [ ] Pipeline (`.github/workflows`), following the Node Don't Forget pipeline.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
