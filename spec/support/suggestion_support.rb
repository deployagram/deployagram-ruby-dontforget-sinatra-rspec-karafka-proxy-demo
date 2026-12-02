require "avro_turf/messaging"
require "fileutils"
require "logger"
require "net/http"
require "rbconfig"
require "rdkafka"
require "timeout"
require "uri"
require_relative "emailer_double"
require_relative "../../lib/dont_forget/suggestion_consumer"

# The Kafka stack, the Emailer double and the Karafka process for the Don't Forget service tests. The stack and the
# process start once per suite, from spec_helper. The Collector is pointed at the stack's broker and registry.
module SuggestionSupport
  ROOT = File.expand_path("../..", __dir__).freeze
  SCHEMAS_PATH = File.join(ROOT, "schemas").freeze
  KARAFKA_RUNNER = File.join(ROOT, "spec", "support", "karafka_under_test.rb").freeze
  LOG_PATH = File.join(ROOT, "tmp", "karafka-under-test.log").freeze
  HEALTH_PORT = 8083
  TOPIC = DontForget::SuggestionConsumer::TOPIC

  # The Proxy settings that route DontForget -> Emailer through the Proxy. The names match the other Don't Forget demos.
  PROXY_CONFIG = {
    "proxy.namesOfSourceApps.Emailer/email" => "DontForget",
    "proxy.proxiedAppNames.Emailer/email" => "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer",
    "proxy.proxiedApps.Emailer/email" => "http://host.docker.internal:#{EmailerDouble::PORT}/Emailer/email",
  }.freeze


  class << self
    attr_reader :stack, :double

    def start
      return if @stack

      Rdkafka::Config.logger = Logger.new(nil)
      @stack = Deployagram::Kafka::Stack.start_for(Deployagram::RSpec.suite.environment.logger_client)
      create_topic
      @double = EmailerDouble.new.start
    end

    def stop
      stop_consumer
      @double&.stop
      @stack&.stop
      @stack = nil
      @double = nil
    end

    def brokers
      stack.bootstrap_servers
    end

    # Writes a suggestion to the topic, encoded with its Avro schema, as the other demos' producers do.
    def publish_suggestion(message)
      encoder = AvroTurf::Messaging.new(registry_url: stack.schema_registry_url, schemas_path: SCHEMAS_PATH,
                                        logger: Logger.new(nil))
      value = encoder.encode(message, schema_name: "DontForgetMessage",
                             namespace: "com.deployagram.demo.quarkus.avro",
                             subject: "#{TOPIC}-value")
      producer = Rdkafka::Config.new("bootstrap.servers" => brokers).producer
      producer.produce(topic: TOPIC, payload: value).wait
    ensure
      producer&.close
    end

    private

    # The topic exists before the consumer subscribes, so the consumer does not wait on metadata for it.
    def create_topic
      admin = Rdkafka::Config.new("bootstrap.servers" => brokers).admin
      admin.create_topic(TOPIC, 1, 1).wait
    rescue Rdkafka::RdkafkaError => e
      raise unless e.code == :topic_already_exists
    ensure
      admin&.close
    end

    public

    # Runs the Karafka server in its own process, as it runs in production, with the recorder subscribed. Each
    # example starts it, and stops it before the example ends, so the record of the consumed message is made
    # under that example's marker.
    def start_consumer
      FileUtils.mkdir_p(File.dirname(LOG_PATH))
      @consumer_pid = Process.spawn(consumer_env, RbConfig.ruby, KARAFKA_RUNNER,
                                    chdir: ROOT, out: LOG_PATH, err: [:child, :out])
      wait_until_healthy
    end

    private

    def consumer_env
      environment = Deployagram::RSpec.suite.environment
      {
        "KAFKA_BROKERS" => brokers,
        "SCHEMA_REGISTRY_URL" => stack.schema_registry_url,
        # The consumer calls the Emailer through the Proxy, which forwards to the double.
        "EMAILER_BASE_URL" => environment.proxy.url,
        "DEPLOYAGRAM_LOGGER_URL" => environment.logger.url,
        "HEALTH_PORT" => HEALTH_PORT.to_s,
      }
    end

    # The health endpoint answers once the process has started its Sinatra server, before Karafka starts consuming.
    def wait_until_healthy(timeout: 60)
      deadline = Time.now + timeout
      loop do
        return if healthy?
        raise_consumer_failure("The consumer process stopped before it answered on /health") unless consumer_running?
        raise_consumer_failure("The consumer did not answer on /health within #{timeout}s") if Time.now > deadline

        sleep 0.5
      end
    end

    def healthy?
      Net::HTTP.get_response(URI("http://localhost:#{HEALTH_PORT}/health")).is_a?(Net::HTTPSuccess)
    rescue SystemCallError, SocketError, IOError, Timeout::Error
      false
    end

    def raise_consumer_failure(message)
      tail = File.exist?(LOG_PATH) ? File.readlines(LOG_PATH).last(30).join : ""
      raise "#{message}. Last output from #{LOG_PATH}:\n#{tail}"
    end

    def consumer_running?
      Process.waitpid(@consumer_pid, Process::WNOHANG).nil?
    rescue Errno::ECHILD
      false
    end

    public

    # Asks the consumer to stop, as a deployment does, and kills it if it has not stopped in 30 seconds.
    def stop_consumer
      return unless @consumer_pid

      Process.kill("TERM", @consumer_pid) if consumer_running?
      deadline = Time.now + 30
      sleep 0.2 while consumer_running? && Time.now < deadline
      Process.kill("KILL", @consumer_pid) if consumer_running?
      @consumer_pid = nil
    rescue Errno::ESRCH
      @consumer_pid = nil
    end
  end
end
