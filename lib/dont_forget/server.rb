require "puma"
require "karafka"
require_relative "app"

module DontForget
  # Runs the process: the Sinatra health endpoint, served by Puma in a background thread, and the Karafka server in
  # the foreground. Karafka's server returns when the process is stopped, for example with SIGTERM.
  module Server
    DEFAULT_HEALTH_PORT = 8083

    module_function

    def run(health_port: Integer(ENV.fetch("HEALTH_PORT", DEFAULT_HEALTH_PORT)))
      puma = Puma::Server.new(App, Puma::Events.new, { min_threads: 1, max_threads: 2 })
      puma.add_tcp_listener("0.0.0.0", health_port)
      puma.run
      Karafka::Server.run
    ensure
      puma&.stop(true)
    end
  end
end
