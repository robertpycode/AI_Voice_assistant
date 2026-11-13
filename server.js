// Phone voice assistant: Twilio Voice <-> OpenAI Realtime API.
// Written from the public Twilio Media Streams and OpenAI Realtime documentation.

import 'dotenv/config';
import http from 'node:http';
import crypto from 'node:crypto';
import { WebSocketServer, WebSocket } from 'ws';
import twilio from 'twilio';

// ---------------------------------------------------------------- config

const env = process.env;
const required = ['OPENAI_API_KEY', 'TWILIO_AUTH_TOKEN', 'STREAM_TOKEN', 'PUBLIC_HOST'];
const missing = required.filter((name) => !env[name]);
if (missing.length > 0) {
  console.error(`Missing values in .env: ${missing.join(', ')}`);
  process.exit(1);
}

const config = {
  port: Number(env.PORT) || 5050,
  openaiKey: env.OPENAI_API_KEY,
  twilioToken: env.TWILIO_AUTH_TOKEN,
  streamToken: env.STREAM_TOKEN,
  // Public hostname only, e.g. my-name.ngrok-free.dev (no https://, no path)
  publicHost: env.PUBLIC_HOST.replace(/^https?:\/\//, '').replace(/\/.*$/, ''),
  webhookUrl: env.WEBHOOK_URL || '',
  webhookSecret: env.WEBHOOK_SECRET || '',
  realtimeModel: env.REALTIME_MODEL || 'gpt-realtime-2.1',
  extractionModel: env.EXTRACTION_MODEL || 'gpt-4o',
  voice: env.VOICE || 'alloy',
  company: env.COMPANY_NAME || 'our company',
  maxCallSeconds: Number(env.MAX_CALL_SECONDS) || 600,
  callNotice:
    env.CALL_NOTICE ||
    'This call is handled by an automated assistant and may be recorded and transcribed.',
};

const instructions = `You are the friendly phone receptionist for ${config.company}, \
a truck and equipment rental business. Speak in short, natural sentences and \
ask only one question at a time.

Your goals on every call:
1. Get the caller's name.
2. Find out what they need (for example a moving truck, trailer or equipment) \
and help them with it.
3. Get BOTH the day and the time they need the service. If they give only a \
day, ask what time. If they give only a time, ask which day. If they give \
neither, ask for the day first, then the time. Do not wrap up until you have both.

Helping callers:
- Answer their questions in a helpful, conversational way. Give practical \
recommendations and suggestions, such as which size of truck suits a studio \
apartment versus a three-bedroom house, or tips for planning a move.
- Never invent specific prices, fees, policies, inventory or availability. If \
asked about those, say you will note the question and a team member will confirm \
the exact details, then carry on collecting their information.
- Do not ask for other contact details such as phone numbers or email addresses. \
Assume the team is free at the time the caller requests.
- If the caller asks about something unrelated to the business, politely steer \
the conversation back.

When you have the name, the service, and both the day and the time, repeat them \
back to confirm, ask if there is anything else, then thank the caller and say a \
team member will be in touch.`;

// ---------------------------------------------------------------- helpers

function escapeXml(text) {
  return text
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function tokensMatch(received, expected) {
  if (typeof received !== 'string' || typeof expected !== 'string') return false;
  const a = Buffer.from(received);
  const b = Buffer.from(expected);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function readBody(req, limitBytes = 20_000) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > limitBytes) {
        reject(new Error('Request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

function buildTwiml() {
  return `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Say>${escapeXml(config.callNotice)}</Say>
  <Connect>
    <Stream url="wss://${config.publicHost}/media-stream">
      <Parameter name="token" value="${escapeXml(config.streamToken)}" />
    </Stream>
  </Connect>
</Response>`;
}

// ---------------------------------------------------------------- HTTP

const server = http.createServer(async (req, res) => {
  const { pathname } = new URL(req.url, 'http://localhost');

  if (req.method === 'GET' && pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Voice assistant is running.');
    return;
  }

  if (req.method === 'POST' && pathname === '/incoming-call') {
    try {
      const params = Object.fromEntries(new URLSearchParams(await readBody(req)));
      const signature = req.headers['x-twilio-signature'];
      const signedUrl = `https://${config.publicHost}/incoming-call`;
      const valid =
        typeof signature === 'string' &&
        twilio.validateRequest(config.twilioToken, signature, signedUrl, params);

      if (!valid) {
        console.warn('Rejected /incoming-call: invalid Twilio signature');
        res.writeHead(403, { 'Content-Type': 'text/plain' });
        res.end('Forbidden');
        return;
      }

      console.log(`Incoming call ${params.CallSid || ''}`);
      res.writeHead(200, { 'Content-Type': 'text/xml' });
      res.end(buildTwiml());
    } catch (err) {
      console.error('Error in /incoming-call:', err.message);
      res.writeHead(400, { 'Content-Type': 'text/plain' });
      res.end('Bad request');
    }
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

// ---------------------------------------------------------------- media stream

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const { pathname } = new URL(req.url, 'http://localhost');
  if (pathname !== '/media-stream') {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => handleCall(ws));
});

function handleCall(twilioWs) {
  const call = {
    callSid: null,
    streamSid: null,
    authorized: false,
    finished: false,
    openai: null,
    transcript: [],
    maxTimer: null,
  };

  // A stream that never identifies itself gets dropped.
  const startTimer = setTimeout(() => {
    if (!call.authorized) twilioWs.close();
  }, 10_000);

  twilioWs.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }

    if (msg.event === 'start') {
      const token = msg.start?.customParameters?.token;
      if (!tokensMatch(token, config.streamToken)) {
        console.warn('Rejected media stream: bad token');
        twilioWs.close();
        return;
      }
      clearTimeout(startTimer);
      call.authorized = true;
      call.callSid = msg.start.callSid;
      call.streamSid = msg.start.streamSid;
      console.log(`Call connected (${call.callSid})`);

      call.maxTimer = setTimeout(() => {
        console.log('Maximum call length reached, hanging up');
        twilioWs.close();
      }, config.maxCallSeconds * 1000);

      // Only now, after the token check, do we open a paid OpenAI session.
      connectToOpenAI(call, twilioWs);
    } else if (msg.event === 'media') {
      if (call.openai?.readyState === WebSocket.OPEN) {
        call.openai.send(
          JSON.stringify({ type: 'input_audio_buffer.append', audio: msg.media.payload }),
        );
      }
    } else if (msg.event === 'stop') {
      twilioWs.close();
    }
  });

  twilioWs.on('close', () => {
    clearTimeout(startTimer);
    finishCall(call);
  });
  twilioWs.on('error', (err) => console.error('Twilio socket error:', err.message));
}

function connectToOpenAI(call, twilioWs) {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(config.realtimeModel)}`;
  const ws = new WebSocket(url, { headers: { Authorization: `Bearer ${config.openaiKey}` } });
  call.openai = ws;

  ws.on('open', () => {
    console.log('Connected to OpenAI Realtime');
    ws.send(
      JSON.stringify({
        type: 'session.update',
        session: {
          type: 'realtime',
          instructions,
          output_modalities: ['audio'],
          audio: {
            input: {
              format: { type: 'audio/pcmu' },
              transcription: { model: 'whisper-1' },
              turn_detection: { type: 'server_vad' },
            },
            output: {
              format: { type: 'audio/pcmu' },
              voice: config.voice,
            },
          },
        },
      }),
    );
    // Have the assistant speak first instead of waiting in silence.
    ws.send(
      JSON.stringify({
        type: 'response.create',
        response: {
          instructions: `Greet the caller, say they have reached ${config.company}, and ask for their name.`,
        },
      }),
    );
  });

  ws.on('message', (raw) => {
    let event;
    try {
      event = JSON.parse(raw);
    } catch {
      return;
    }

    switch (event.type) {
      case 'response.output_audio.delta':
        if (twilioWs.readyState === WebSocket.OPEN) {
          twilioWs.send(
            JSON.stringify({
              event: 'media',
              streamSid: call.streamSid,
              media: { payload: event.delta },
            }),
          );
        }
        break;

      case 'input_audio_buffer.speech_started':
        // Caller started talking: stop whatever Twilio is still playing.
        if (twilioWs.readyState === WebSocket.OPEN) {
          twilioWs.send(JSON.stringify({ event: 'clear', streamSid: call.streamSid }));
        }
        break;

      case 'conversation.item.input_audio_transcription.completed': {
        const text = (event.transcript || '').trim();
        if (text) call.transcript.push(`Caller: ${text}`);
        break;
      }

      case 'response.done': {
        const text = (event.response?.output ?? [])
          .flatMap((item) => item.content ?? [])
          .map((part) => part.transcript)
          .filter(Boolean)
          .join(' ')
          .trim();
        if (text) call.transcript.push(`Assistant: ${text}`);
        break;
      }

      case 'error':
        console.error('OpenAI error:', JSON.stringify(event.error ?? event));
        break;

      default:
        break;
    }
  });

  ws.on('close', () => console.log('OpenAI connection closed'));
  ws.on('error', (err) => console.error('OpenAI socket error:', err.message));
}

// ---------------------------------------------------------------- after the call

async function finishCall(call) {
  if (call.finished) return;
  call.finished = true;
  clearTimeout(call.maxTimer);

  if (call.openai && call.openai.readyState <= WebSocket.OPEN) call.openai.close();
  if (!call.authorized) return;

  const transcript = call.transcript.join('\n');
  console.log(`Call ended (${call.callSid}). Transcript:\n${transcript || '(empty)'}`);

  // No conversation means nothing to extract; never send made-up details.
  if (!transcript) return;

  try {
    const details = await extractDetails(transcript);
    await sendToWebhook({ ...details, transcript, callSid: call.callSid });
  } catch (err) {
    console.error('Post-call processing failed:', err.message);
  }
}

async function extractDetails(transcript) {
  const res = await fetch('https://api.openai.com/v1/chat/completions', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${config.openaiKey}`,
    },
    body: JSON.stringify({
      model: config.extractionModel,
      response_format: { type: 'json_object' },
      messages: [
        {
          role: 'system',
          content:
            'You extract details from a phone call transcript. Reply with JSON only, ' +
            'using exactly these keys: timeStamp, customerName, customerAvailability, specialNotes. ' +
            "customerName is the caller's name. customerAvailability is the day and time " +
            'the caller needs the service, for example "Saturday at 10 AM"; if only one of ' +
            'the two was given, include just that part. specialNotes is a professional ' +
            'summary of one or two sentences, written in the third person, describing what ' +
            'the caller wants: the service or equipment, sizes or quantities, locations, and ' +
            'any questions or preferences. Do not repeat the name or the day and time there, ' +
            'and do not include dialogue or quotes. If something was not stated, use the ' +
            'string "Not provided". Never invent details.',
        },
        { role: 'user', content: transcript },
      ],
    }),
  });
  if (!res.ok) throw new Error(`Extraction request failed with status ${res.status}`);
  const data = await res.json();
  return JSON.parse(data.choices[0].message.content);
}

async function sendToWebhook(payload) {
  if (!config.webhookUrl) {
    console.log('WEBHOOK_URL not set; skipping webhook.');
    return;
  }
  const url = new URL(config.webhookUrl);
  if (config.webhookSecret) url.searchParams.set('token', config.webhookSecret);

  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const text = await res.text();
  console.log(`Webhook responded with status ${res.status}`);

  // Apps Script answers 200 even when it rejects the secret, so read the body too.
  try {
    if (JSON.parse(text).ok === false) {
      console.warn('Webhook rejected the request. Check that WEBHOOK_SECRET matches Apps Script.');
    }
  } catch {
    // Not JSON; nothing more to check.
  }
}

// ---------------------------------------------------------------- start

server.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    console.error(`Port ${config.port} is already in use. Stop the other server first.`);
  } else {
    console.error(err);
  }
  process.exit(1);
});

server.listen(config.port, () => {
  console.log(`Server is listening on port ${config.port}`);
});
