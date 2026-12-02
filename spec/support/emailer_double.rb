require "puma"
require "json"
require "thread"

# A stand-in for the Emailer, served on port 9050 on all interfaces, so the Deployagram Proxy's container can
# forward to it through host.docker.internal. It accepts POST /Emailer/email with 204, and keeps each body it
# receives, so the test can check what was sent.
class EmailerDouble
  PORT = 9050

  attr_reader :received

  def initialize
    @received = Queue.new
    @server = nil
  end

  def start
    double = self
    app = lambda do |env|
      if env["PATH_INFO"] == "/Emailer/email" && env["REQUEST_METHOD"] == "POST"
        double.received << JSON.parse(env["rack.input"].read)
        [204, { "content-type" => "application/json" }, []]
      else
        [404, {}, []]
      end
    end
    @server = Puma::Server.new(app, Puma::Events.new, { min_threads: 1, max_threads: 4 })
    @server.add_tcp_listener("0.0.0.0", PORT)
    @server.run
    self
  end

  def stop
    @server&.stop(true)
    @server = nil
  end

  # Waits up to timeout seconds for the next email, and returns it, or nil.
  def next_email(timeout:)
    Timeout.timeout(timeout) { @received.pop }
  rescue Timeout::Error
    nil
  end
end
