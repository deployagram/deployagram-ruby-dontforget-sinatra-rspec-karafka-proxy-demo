require "json"
require "net/http"
require "uri"

module DontForget
  # POSTs an email, as JSON, to the Emailer at POST /Emailer/email.
  class EmailerClient
    class Error < StandardError; end

    EMAIL_PATH = "/Emailer/email".freeze

    def initialize(base_url)
      @base_url = base_url.sub(%r{/+\z}, "")
    end

    def send_email(email)
      uri = URI(@base_url + EMAIL_PATH)
      request = Net::HTTP::Post.new(uri, "Content-Type" => "application/json", "Accept" => "application/json")
      request.body = JSON.generate(email)
      response = Net::HTTP.start(uri.host, uri.port) { |http| http.request(request) }
      raise Error, "Emailer responded with HTTP #{response.code}" unless response.is_a?(Net::HTTPSuccess)
    end
  end
end
