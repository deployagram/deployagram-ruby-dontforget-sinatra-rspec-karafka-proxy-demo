require "net/http"
require "open3"
require "socket"
require "uri"

# A Kafka broker (KRaft, no ZooKeeper) and a Confluent Schema Registry, started with the Docker CLI for the service
# tests. The test reaches the broker on localhost. The registry reaches the broker by its name on a Docker network.
module KafkaStack
  KAFKA_IMAGE = "confluentinc/cp-kafka:7.6.1".freeze
  REGISTRY_IMAGE = "confluentinc/cp-schema-registry:7.6.1".freeze
  NETWORK = "dont-forget-karafka-service-tests".freeze
  KAFKA_ALIAS = "kafka".freeze
  REGISTRY_ALIAS = "schema-registry".freeze
  INTERNAL_KAFKA_PORT = 29092
  REGISTRY_PORT = 8081
  # A fixed KRaft cluster id, 22 base64 characters.
  CLUSTER_ID = "4L6g3nShT-eMCtK--X86sw".freeze
  READY_TIMEOUT_SECONDS = 90

  class Stack
    attr_reader :bootstrap_servers, :schema_registry_url

    def self.start
      new.tap(&:start)
    end

    def initialize
      @kafka_port = free_port
      @registry_port = free_port
      @containers = []
    end

    # Starts the broker, then the registry, and waits for each. A failed start removes what it began.
    def start
      ensure_network
      @containers << run_detached(KAFKA_IMAGE, kafka_env, KAFKA_ALIAS, ["#{@kafka_port}:9092"])
      wait_for_log(@containers.last, /Kafka Server started/)
      @containers << run_detached(REGISTRY_IMAGE, registry_env, REGISTRY_ALIAS, ["#{@registry_port}:#{REGISTRY_PORT}"])
      wait_for_registry
      @bootstrap_servers = "localhost:#{@kafka_port}"
      @schema_registry_url = "http://localhost:#{@registry_port}"
      self
    rescue StandardError
      stop
      raise
    end

    def stop
      @containers.reverse_each { |id| docker("rm", "-f", id) }
      @containers.clear
    end

    private

    def kafka_env
      {
        "CLUSTER_ID" => CLUSTER_ID,
        "KAFKA_NODE_ID" => "1",
        "KAFKA_PROCESS_ROLES" => "broker,controller",
        "KAFKA_LISTENERS" => "INTERNAL://0.0.0.0:#{INTERNAL_KAFKA_PORT},EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
        "KAFKA_ADVERTISED_LISTENERS" => "INTERNAL://#{KAFKA_ALIAS}:#{INTERNAL_KAFKA_PORT},EXTERNAL://localhost:#{@kafka_port}",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP" => "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
        "KAFKA_CONTROLLER_LISTENER_NAMES" => "CONTROLLER",
        "KAFKA_CONTROLLER_QUORUM_VOTERS" => "1@#{KAFKA_ALIAS}:9093",
        "KAFKA_INTER_BROKER_LISTENER_NAME" => "INTERNAL",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR" => "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR" => "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR" => "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS" => "0",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE" => "true",
      }
    end

    def registry_env
      {
        "SCHEMA_REGISTRY_HOST_NAME" => REGISTRY_ALIAS,
        "SCHEMA_REGISTRY_LISTENERS" => "http://0.0.0.0:#{REGISTRY_PORT}",
        "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS" => "PLAINTEXT://#{KAFKA_ALIAS}:#{INTERNAL_KAFKA_PORT}",
      }
    end

    def ensure_network
      docker("network", "inspect", NETWORK)
    rescue RuntimeError
      docker("network", "create", NETWORK)
    end

    def run_detached(image, env, network_alias, publish)
      args = ["run", "-d", "--name", "dont-forget-#{network_alias}-#{rand(1_000_000)}", "--network", NETWORK,
              "--network-alias", network_alias]
      env.each { |name, value| args += ["-e", "#{name}=#{value}"] }
      publish.each { |mapping| args += ["-p", mapping] }
      docker(*args, image).strip
    end

    def wait_for_log(container_id, pattern)
      deadline = Time.now + READY_TIMEOUT_SECONDS
      until Time.now > deadline
        return if docker("logs", container_id).match?(pattern)

        sleep 1
      end
      raise "#{container_id[0, 12]} was not ready within #{READY_TIMEOUT_SECONDS}s"
    end

    def wait_for_registry
      uri = URI("http://localhost:#{@registry_port}/subjects")
      deadline = Time.now + READY_TIMEOUT_SECONDS
      until Time.now > deadline
        begin
          return if Net::HTTP.get_response(uri).is_a?(Net::HTTPSuccess)
        rescue SystemCallError, SocketError, IOError, Timeout::Error
          nil
        end
        sleep 1
      end
      raise "The schema registry did not answer within #{READY_TIMEOUT_SECONDS}s"
    end

    def docker(*args)
      output, status = Open3.capture2e("docker", *args)
      raise "docker #{args.first} failed: #{output}" unless status.success?

      output
    end

    def free_port
      server = TCPServer.new("127.0.0.1", 0)
      port = server.addr[1]
      server.close
      port
    end
  end
end
