# Callweave

Callweave is a Clojure proof of concept for an AI phone assistant. It connects inbound Telnyx calls to speech recognition and a streaming language model, speaks responses to callers, keeps in-memory conversation notes, and can transfer a call to a human operator.

The application uses Telnyx Call Control, Google Cloud Speech-to-Text, and either OpenAI or Anthropic for responses. The main code lives under `src/telephony_ai_assistant/`.

## Setup

Install Java and Leiningen, then supply configuration through environment variables or a local `profiles.clj` file. Keep credentials and caller data out of Git. The repository ignores local profiles, `.env` files, credential files, logs, and runtime artifacts.

| Variable | Purpose |
| --- | --- |
| `TELNYX_API_KEY` | Telnyx API access |
| `TELNYX_APP_ID` | Telnyx Call Control application |
| `TELNYX_CONNECTION_ID` | Telnyx connection |
| `GOOGLE_CREDENTIALS_JSON` | Google service account JSON for Speech-to-Text |
| `GOOGLE_PROJECT_ID` | Google Cloud project |
| `AI_API_KEY` | OpenAI or Anthropic API access |
| `AI_PROVIDER` | `openai` or `anthropic` |
| `SECRET_CODE` | Optional caller phrase for human transfer; transfers are disabled when unset |
| `PERSONAL_PHONE_NUMBER` | Optional transfer destination |

Run `lein run` to start the application, or `lein test` to run the tests.

## Security status

This is a prototype and should not be exposed to untrusted traffic as-is. Telnyx webhook signature verification is not implemented, and the call-notes endpoint has no authentication. Add those protections before deployment. Runtime logs may include caller data; keep them private and do not commit them.

The repository is a fresh export of the project source, with no history from the original development repository.

## License

See [LICENSE](LICENSE).
