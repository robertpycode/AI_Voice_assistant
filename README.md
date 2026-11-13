# Voice Assistant

A phone receptionist. Callers dial a Twilio number, the server relays audio to the
OpenAI Realtime API, and after the call it extracts the caller's details and sends
them, with the transcript, to a webhook (for example a Google Sheet).

## Setup

1. `npm install dotenv twilio ws`
2. Copy `.env.example` to `.env` and fill in the values.
3. Start a public tunnel to port 5050 (for example `ngrok http --url=YOUR-DOMAIN 5050`).
4. In Twilio, set the number's "A call comes in" webhook to
   `https://YOUR-DOMAIN/incoming-call` (HTTP POST).
5. `node server.js`

## Security

- `/incoming-call` only accepts requests signed by Twilio.
- The audio stream must present `STREAM_TOKEN`; an OpenAI session opens only after that check.
- Calls are capped at `MAX_CALL_SECONDS` (default 600).
- Keep `.env` private. If a secret leaks, rotate it.
