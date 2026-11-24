# Don't Forget demo (Sinatra, RSpec, Karafka)

A Karafka consumer that reads suggestions from a Kafka topic and emails each one to the Emailer over HTTP. The Avro
messages carry their schema in the Confluent Schema Registry. Sinatra serves a health endpoint beside the consumer.

## Run the tests

The tests start a Kafka broker and a Schema Registry in Docker, so Docker must be running.

```bash
bundle install
bundle exec rspec
```
