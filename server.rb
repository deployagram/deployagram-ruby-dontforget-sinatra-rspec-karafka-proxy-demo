require "dotenv"
require_relative "karafka"
require_relative "lib/dont_forget/server"

# Run with: bundle exec ruby server.rb. The variables in .env (or the environment) must include KAFKA_BROKERS,
# SCHEMA_REGISTRY_URL and EMAILER_BASE_URL.
Dotenv.load(File.expand_path(".env", __dir__))

DontForget::Server.run
