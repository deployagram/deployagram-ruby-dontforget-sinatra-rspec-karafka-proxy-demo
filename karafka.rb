require "karafka"
require_relative "lib/dont_forget/suggestion_consumer"

# The Karafka application. Its consumer reads suggestions from the topic and emails each one to the Emailer. The
# broker comes from KAFKA_BROKERS, read when this file loads.
class KarafkaApp < Karafka::App
  setup do |config|
    config.kafka = { "bootstrap.servers": ENV.fetch("KAFKA_BROKERS") }
    config.client_id = "dont-forget-#{Process.pid}"
  end

  routes.draw do
    consumer_group DontForget::SuggestionConsumer::GROUP_ID do
      topic DontForget::SuggestionConsumer::TOPIC do
        consumer DontForget::SuggestionConsumer
        initial_offset "earliest"
      end
    end
  end
end
