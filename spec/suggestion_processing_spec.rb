RSpec.describe "SuggestionProcessingTest" do
  let(:suggestion_message) do
    {
      "email" => "rspec@ruby.com",
      "suggestion" => {
        "name" => "Refactoring",
        "edition" => "1st",
        "format" => "paperback",
        "authors" => ["Fowler Martin", "Beck Kent"],
      },
    }
  end

  let(:expected_email) do
    {
      "email" => "rspec@ruby.com",
      "subject" => "Don't forget to check this out!",
      "body" => "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!",
    }
  end

  it "sendsAnEmailForEachSuggestion" do
    given_the_consumer_is_running
    given_a_suggestion_is_on_the_topic
    then_the_email_is_sent_to_the_emailer
  end

  def given_the_consumer_is_running
    SuggestionSupport.start_consumer
  end

  def given_a_suggestion_is_on_the_topic
    SuggestionSupport.publish_suggestion(suggestion_message)
  end

  def then_the_email_is_sent_to_the_emailer
    email = SuggestionSupport.double.next_email(timeout: 60)
    SuggestionSupport.stop_consumer
    expect(email).to eq(expected_email)
  end
end
