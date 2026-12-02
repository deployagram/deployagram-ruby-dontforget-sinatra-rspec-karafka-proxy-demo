require "deployagram/karafka"
require "deployagram/logger_client"
require_relative "../../karafka"
require_relative "../../lib/dont_forget/server"

# The process the service tests start: the same application as server.rb, with a recorder subscribed to Karafka's
# events. The recorder writes each consumed message to the Collector, so the application itself is not changed.
Deployagram::Karafka.record_consumed(
  Deployagram::LoggerClient.new(base_url: ENV.fetch("DEPLOYAGRAM_LOGGER_URL")),
  consuming_app: "DontForget",
  monitor: Karafka.monitor,
)

DontForget::Server.run
