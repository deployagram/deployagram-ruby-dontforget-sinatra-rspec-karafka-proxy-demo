require "rspec"
require_relative "support/suggestion_support"

RSpec.configure do |config|
  config.before(:suite) { SuggestionSupport.start }
  config.after(:suite) { SuggestionSupport.stop }
  # A failed example must not leave its consumer running into the next one, which would share its group.
  config.after(:each) { SuggestionSupport.stop_consumer }
end
