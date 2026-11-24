require "sinatra/base"

module DontForget
  # The Sinatra application that runs beside the consumer. GET /health answers 200 while the process is up, and
  # the service tests wait for it before they publish.
  class App < Sinatra::Base
    set :logging, false

    get "/health" do
      content_type "text/plain"
      "ok"
    end
  end
end
