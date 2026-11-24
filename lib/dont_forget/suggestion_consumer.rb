require "avro_turf/messaging"
require "karafka"
require "logger"
require_relative "emailer_client"
require_relative "suggestion_email"

module DontForget
  # Consumes the suggestions topic with Karafka. Each message is Avro, with its schema in the Confluent Schema
  # Registry. The consumer has no instrumentation: the test subscribes a recorder to Karafka's events.
  class SuggestionConsumer < Karafka::BaseConsumer
    TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic".freeze
    GROUP_ID = "dont-forget-karafka".freeze
    SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze

    def consume
      messages.each { |message| process(message) }
    end

    private

    def process(message)
      suggestion = messaging.decode(message.raw_payload)
      emailer.send_email(SuggestionEmail.for(suggestion))
    end

    def emailer
      @emailer ||= EmailerClient.new(ENV.fetch("EMAILER_BASE_URL"))
    end

    def messaging
      @messaging ||= AvroTurf::Messaging.new(registry_url: ENV.fetch("SCHEMA_REGISTRY_URL"),
                                             schemas_path: SCHEMAS_PATH, logger: Logger.new(nil))
    end
  end
end
