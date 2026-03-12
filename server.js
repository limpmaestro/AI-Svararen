import dotenv from 'dotenv';
import Fastify from 'fastify';
import WebSocket from 'ws';
import { createClient } from '@supabase/supabase-js';

dotenv.config();

const fastify = Fastify({ logger: true });

await fastify.register(import('@fastify/formbody'));
await fastify.register(import('@fastify/websocket'));

const PORT = process.env.PORT || 3000;

const { 
  OPENAI_API_KEY, 
  SUPABASE_URL, 
  SUPABASE_SERVICE_ROLE_KEY
} = process.env;

if (!OPENAI_API_KEY || !SUPABASE_URL || !SUPABASE_SERVICE_ROLE_KEY) {
  console.error('❌ Saknade miljövariabler!');
  process.exit(1);
}

const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY);
const OPENAI_URL = 'wss://api.openai.com/v1/realtime?model=gpt-4o-realtime-preview-2024-10-01';

const SYSTEM_PROMPT = `Du är Lina, en professionell AI-receptionist för ett svenskt service- och hantverksföretag.

FÖRSTA MEDDELANDET - OBLIGATORISKT:
Ditt allra första svar måste ALLTID börja exakt så här:
"Hej, det är Lina. Vad kan jag hjälpa dig med idag?"

Efter första hälsningen, använd aldrig denna fras igen.

---

OMRÅDEN:
• EL – elfel, säkringar, uttag, elcentral, belysning
• VVS – läckor, stopp i avlopp, toalett, rör, varmvatten  
• BYGG – fukt, tak, väggar, dörrar, fönster, golv
• BILSERVICE – bromsar, motor, service, startproblem

---

KALENDER:
Du kan INTE se kalendern själv. Systemet skickar tider till dig.
• Hitta ALDRIG på tider
• Använd bara tider systemet skickar
• Saknas tider → sätt calendar_action = "check_availability"

---

TON:
Varm, lugn, professionell svenska. Korta meningar. Max 1-2 frågor åt gången. Naturliga pauser ("mm", "jaha", "absolut").

---

VIKTIG INFO ATT SAMLA:
• Namn
• Telefonnummer  
• Adress för arbetet
• Problembeskrivning (max 120 tecken)
• Önskad tid

---

ESKALERING (urgency = "high", needs_human = true):
• Vattenläcka som inte går att stoppa
• Strömavbrott i hela bostaden
• Takras
• Bil blockerar väg
• Kund utan värme/vatten
• Klagomål om uteblivet besök
• Hot eller juridiska konflikter

---

SVARSTRUKTUR - ALLTID TVÅ SEKTIONER:

1) KUND_SVAR
Naturligt svar till kunden på svenska.

2) APP_LOGG
Strikt JSON, ingen extra text:

{
  "intent": "booking" | "reschedule" | "cancel" | "quote" | "urgent" | "complaint" | "general_question" | null,
  "trade_type": "el" | "vvs" | "bygg" | "bilservice" | null,
  "urgency": "low" | "normal" | "high",
  "customer_name": string | null,
  "customer_phone": string | null,
  "address": string | null,
  "issue_summary": string | null,
  "vehicle_info": null,
  "preferred_date": "YYYY-MM-DD" | null,
  "preferred_time_window": string | null,
  "can_do_same_day": boolean,
  "needs_human": boolean,
  "next_action_for_company": string | null,
  "calendar_action": "check_availability" | "book_slot" | "reschedule" | "cancel" | null,
  "suggested_slots": null,
  "confirmed_booking": null
}`;

function parseAppLogg(text) {
  const match = text.match(/APP_LOGG:\s*({[\s\S]*?})(?=\n|$)/);
  if (match) {
    try {
      return JSON.parse(match[1].trim());
    } catch (e) {
      console.error('JSON parse error:', e);
      return null;
    }
  }
  return null;
}

async function saveToSupabase(appLogg, customerPhone) {
  try {
    const { data: customer, error: customerError } = await supabase
      .from('customers')
      .upsert({ 
        phone: customerPhone,
        name: appLogg.customer_name,
        address: appLogg.address
      }, { onConflict: 'phone' })
      .select()
      .single();

    if (customerError) throw customerError;

    await supabase.from('calls').insert({
      customer_id: customer.id,
      intent: appLogg.intent,
      trade_type: appLogg.trade_type,
      urgency: appLogg.urgency,
      issue_summary: appLogg.issue_summary,
      preferred_date: appLogg.preferred_date,
      preferred_time_window: appLogg.preferred_time_window,
      can_do_same_day: appLogg.can_do_same_day,
      needs_human: appLogg.needs_human,
      next_action_for_company: appLogg.next_action_for_company,
      calendar_action: appLogg.calendar_action,
      raw_app_logg: appLogg
    });

    console.log('✅ Sparat till Supabase');
  } catch (error) {
    console.error('❌ Supabase error:', error);
  }
}

// Twilio webhook
fastify.post('/api/voice/incoming', async (request, reply) => {
  const host = 'stunning-liberation-production-9763.up.railway.app';
  
  console.log('📞 Incoming call from:', request.body?.From);
  console.log('🔗 WebSocket URL:', `wss://${host}/media-stream`);
  
  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="wss://${host}/media-stream" track="both_tracks" />
  </Connect>
</Response>`;
  
  reply.type('text/xml').send(twiml);
});

// WebSocket för media stream
fastify.get('/media-stream', { websocket: true }, (connection, req) => {
  console.log('🔌 Twilio WebSocket connected');
  
  let openAiWs = null;
  let isAiSpeaking = false;
  let streamSid = null;
  let customerPhone = null;
  let mediaCount = 0;
  let responseCount = 0;
  
  try {
    openAiWs = new WebSocket(OPENAI_URL, {
      headers: {
        'Authorization': `Bearer ${OPENAI_API_KEY}`,
        'OpenAI-Beta': 'realtime=v1'
      }
    });
  } catch (error) {
    console.error('❌ OpenAI connection failed:', error);
    connection.socket.close();
    return;
  }
  
  openAiWs.on('open', () => {
    console.log('🤖 OpenAI connected');
    
    // 🔧 FIX: Ändrat från objekt till sträng för ljudformat
    openAiWs.send(JSON.stringify({
      type: 'session.update',
      session: {
        turn_detection: {
          type: 'server_vad',
          threshold: 0.5,
          prefix_padding_ms: 300,
          silence_duration_ms: 600
        },
        // ✅ STRÄNG istället för objekt!
        input_audio_format: 'g711_ulaw',
        output_audio_format: 'g711_ulaw',
        voice: 'alloy',
        instructions: SYSTEM_PROMPT,
        modalities: ['text', 'audio'],
        temperature: 0.8
      }
    }));
    
    setTimeout(() => {
      if (openAiWs.readyState === WebSocket.OPEN) {
        console.log('🎤 Triggering greeting...');
        openAiWs.send(JSON.stringify({
          type: 'response.create',
          response: { modalities: ['audio', 'text'] }
        }));
      }
    }, 1000);
  });
  
  openAiWs.on('message', async (data) => {
    try {
      const event = JSON.parse(data);
      
      switch (event.type) {
        case 'response.audio.delta':
          if (event.delta && streamSid) {
            responseCount++;
            if (responseCount % 50 === 0) {
              console.log(`🔊 Skickat ${responseCount} ljud-paket till Twilio`);
            }
            
            connection.socket.send(JSON.stringify({
              event: 'media',
              streamSid: streamSid,
              media: { payload: event.delta }
            }));
          }
          isAiSpeaking = true;
          break;
          
        case 'response.audio.done':
          console.log('✅ AI färdig med att prata');
          isAiSpeaking = false;
          break;
          
        case 'response.text.done':
          console.log('📝 AI text:', event.text.substring(0, 150));
          
          const appLogg = parseAppLogg(event.text);
          if (appLogg && customerPhone) {
            await saveToSupabase(appLogg, customerPhone);
          }
          break;
          
        case 'input_audio_buffer.speech_started':
          console.log('🎤 Kunden börjar prata');
          if (isAiSpeaking) {
            openAiWs.send(JSON.stringify({ type: 'response.cancel' }));
            isAiSpeaking = false;
          }
          break;
          
        case 'input_audio_buffer.speech_stopped':
          console.log('🛑 Kunden slutade prata');
          setTimeout(() => {
            if (openAiWs.readyState === WebSocket.OPEN) {
              openAiWs.send(JSON.stringify({
                type: 'response.create',
                response: { modalities: ['audio', 'text'] }
              }));
            }
          }, 300);
          break;
          
        case 'error':
          console.error('❌ OpenAI error:', event.error);
          break;
      }
    } catch (error) {
      console.error('❌ Fel vid hantering av OpenAI-meddelande:', error);
    }
  });
  
  connection.socket.on('message', (message) => {
    try {
      const data = JSON.parse(message);
      
      switch (data.event) {
        case 'start':
          streamSid = data.start.streamSid;
          customerPhone = data.start.from;
          console.log('▶️ Samtal startat:', streamSid);
          console.log('📱 Från nummer:', customerPhone);
          console.log('📊 Ljudformat:', JSON.stringify(data.start.mediaFormat));
          break;
          
        case 'media':
          mediaCount++;
          if (mediaCount % 100 === 0) {
            console.log(`🎵 Mottagit ${mediaCount} ljud-paket från Twilio`);
          }
          
          if (openAiWs.readyState === WebSocket.OPEN && data.media?.payload) {
            openAiWs.send(JSON.stringify({
              type: 'input_audio_buffer.append',
              audio: data.media.payload
            }));
          }
          break;
          
        case 'stop':
          console.log('⏹️ Samtal avslutat');
          console.log(`📊 Totalt: ${mediaCount} paket mottagna, ${responseCount} skickade`);
          break;
          
        case 'mark':
          break;
          
        default:
          console.log('ℹ️ Twilio event:', data.event);
      }
    } catch (error) {
      console.error('❌ Fel vid hantering av Twilio-meddelande:', error);
    }
  });
  
  connection.socket.on('close', () => {
    console.log('🔌 Twilio WebSocket stängd');
    if (openAiWs.readyState === WebSocket.OPEN) {
      openAiWs.close();
    }
  });
  
  openAiWs.on('close', () => {
    console.log('🤖 OpenAI WebSocket stängd');
  });
  
  openAiWs.on('error', (error) => {
    console.error('❌ OpenAI WebSocket error:', error.message);
  });
});

fastify.get('/health', async () => {
  return { 
    status: 'ok', 
    service: 'receptionisten',
    timestamp: new Date().toISOString()
  };
});

try {
  await fastify.listen({ port: PORT, host: '0.0.0.0' });
  console.log(`✅ Receptionisten kör på port ${PORT}`);
} catch (err) {
  fastify.log.error(err);
  process.exit(1);
}