module DontForget
  # Builds the email for a suggestion read from the topic. Mirrors the Node and Java Don't Forget demos.
  module SuggestionEmail
    SUBJECT = "Don't forget to check this out!".freeze

    module_function

    def for(message)
      suggestion = message.fetch("suggestion")
      body = "We think you've recently considered #{suggestion.fetch("name")} (#{surnames(suggestion.fetch("authors"))}). " \
             "The #{suggestion.fetch("edition")} edition is available in #{suggestion.fetch("format")}!"
      { "email" => message.fetch("email"), "subject" => SUBJECT, "body" => body }
    end

    # The first word of each author's name, joined with commas: "Fowler Martin" becomes "Fowler".
    def surnames(authors)
      authors.map { |author| author.strip.split(/\s+/).first.to_s }.join(", ")
    end
  end
end
