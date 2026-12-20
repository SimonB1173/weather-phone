const express = require("express");
const axios = require("axios");
const twilio = require("twilio");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const textToSpeech = require("@google-cloud/text-to-speech");
const { Storage } = require("@google-cloud/storage");

const app = express();
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

const VoiceResponse = twilio.twiml.VoiceResponse;

const SAY_OPTIONS = {
  voice: "Polly.Matthew",
  language: "en-US"
};

const ttsClient = new textToSpeech.TextToSpeechClient();
const storageClient = new Storage();

const GCS_BUCKET_NAME = process.env.GCS_BUCKET_NAME || "";
const PUBLIC_AUDIO_BASE_URL =
  process.env.PUBLIC_AUDIO_BASE_URL ||
  (GCS_BUCKET_NAME ? `https://storage.googleapis.com/${GCS_BUCKET_NAME}` : "");

const GOOGLE_TTS_VOICE = process.env.GOOGLE_TTS_VOICE || "en-US-Neural2-J";
const WARMUP_SECRET = process.env.WARMUP_SECRET || "";

const CANADA_AUDIO_CACHE_FILE = path.join(
  __dirname,
  process.env.CANADA_AUDIO_CACHE_FILE || "canada-audio-cache.json"
);

const canadaAudioJobsInFlight = new Map();

const forecastCache = new Map();
const inFlightForecasts = new Map();
const canadaAlertCache = new Map();
const ecCityPageCache = new Map();
const exchangeRateCache = new Map();
const borderWaitCache = new Map();

const temporaryLocationsByCall = new Map();
const pendingLocationChoiceByCall = new Map();
const lastPlaybackByCall = new Map();
const menuStateByCall = new Map();
const menuHistoryByCall = new Map();
const unitPreferenceByCall = new Map();
const exchangeSelectionByCall = new Map();
const borderDirectionByCall = new Map();
const introAdPlayedByCall = new Map();
const noInputCountByCall = new Map();


const FORECAST_CACHE_MS = 15 * 60 * 1000;
const STALE_FORECAST_MS = 2 * 60 * 1000;
const ALERT_CACHE_MS = 10 * 60 * 1000;
const EC_CITYPAGE_CACHE_MS = 20 * 60 * 1000;
const EXCHANGE_CACHE_MS = 10 * 60 * 1000;
const BORDER_CACHE_MS = 30 * 1000;
const LIVE_TRAFFIC_CACHE_MS = 30 * 1000;
const CURRENT_WEATHER_CACHE_MS = 2 * 60 * 1000;

// Environment Canada's API often takes 7-60 s; 5 s made the warm-ups fail.
const EC_API_TIMEOUT_MS = Number(process.env.EC_API_TIMEOUT_MS || 20000);
const EC_ALERT_TIMEOUT_MS = 5000;
const OPEN_METEO_TIMEOUT_MS = 15000;
const BORDER_API_TIMEOUT_MS = 15000;

const VOICEMAILS_FILE = path.join(__dirname, "voicemails.json");

const GLOBAL_AUDIO_LOCATION = {
  id: "global",
  name: "Global menus",
  label: "Global",
  country: "CA",
  timezone: "America/Toronto",
  latitude: 45.5,
  longitude: -73.6
};

const PRESET_LOCATIONS = {
  "1": {
    id: "montreal",
    name: "Montreal, Quebec, Canada",
    latitude: 45.5239,
    longitude: -73.5997,
    timezone: "America/Toronto",
    label: "Montreal",
    country: "CA",
    postalCode: "H2V 4B7",
    alertFeedUrl: "https://weather.gc.ca/rss/alerts/45.5017_-73.5673_e.xml",
    ecCityPageId: ""
  },
  "2": {
    id: "tosh",
    name: "Boisbriand, Quebec, Canada",
    latitude: 45.6192,
    longitude: -73.8396,
    timezone: "America/Toronto",
    label: "Tosh",
    country: "CA",
    postalCode: "J7E 4H4",
    ecCityPageId: ""
  },
  "3": {
    id: "laurentians",
    name: "Laurentians, Quebec, Canada",
    latitude: 46.0168,
    longitude: -74.2239,
    timezone: "America/Toronto",
    label: "Laurentians",
    country: "CA",
    postalCode: "J0T 2B0",
    ecCityPageId: ""
  },
  "4": {
    id: "brooklyn",
    name: "Brooklyn, New York, USA",
    latitude: 40.7143,
    longitude: -73.9533,
    timezone: "America/New_York",
    label: "Brooklyn",
    country: "US"
  },
  "5": {
    id: "monsey",
    name: "Spring Valley, New York, USA",
    latitude: 41.1134,
    longitude: -74.0435,
    timezone: "America/New_York",
    label: "Monsey",
    country: "US"
  },
  "6": {
    id: "monroe",
    name: "Monroe, New York, USA",
    latitude: 41.3326,
    longitude: -74.186,
    timezone: "America/New_York",
    label: "Monroe",
    country: "US"
  },
  "7": {
    id: "lakewood",
    name: "Lakewood, New Jersey, USA",
    latitude: 40.0821,
    longitude: -74.2097,
    timezone: "America/New_York",
    label: "Lakewood",
    country: "US",
    postalCode: "08701"
  },
  "8": {
    id: "toms-river",
    name: "Toms River, New Jersey, USA",
    latitude: 40.0145,
    longitude: -74.2309,
    timezone: "America/New_York",
    label: "Toms River",
    country: "US",
    postalCode: "08755"
  },
  "9": {
    id: "monticello",
    name: "Monticello, New York, USA",
    latitude: 41.6556,
    longitude: -74.6893,
    timezone: "America/New_York",
    label: "Monticello",
    country: "US",
    postalCode: "12701"
  },
  "10": {
    id: "fallsburg",
    name: "South Fallsburg, New York, USA",
    latitude: 41.7206,
    longitude: -74.6343,
    timezone: "America/New_York",
    label: "Fallsburg",
    country: "US",
    postalCode: "12779"
  },
  "11": {
    id: "white-lake",
    name: "White Lake, New York, USA",
    latitude: 41.6726,
    longitude: -74.8285,
    timezone: "America/New_York",
    label: "White Lake",
    country: "US",
    postalCode: "12786"
  },
  "12": {
    id: "woodbourne",
    name: "Woodbourne, New York, USA",
    latitude: 41.7604,
    longitude: -74.5915,
    timezone: "America/New_York",
    label: "Woodbourne",
    country: "US",
    postalCode: "12788"
  }
};

const US_LOCATIONS = {
  "1": PRESET_LOCATIONS["4"],
  "2": PRESET_LOCATIONS["6"],
  "3": PRESET_LOCATIONS["5"],
  "4": PRESET_LOCATIONS["7"],
  "5": PRESET_LOCATIONS["8"]
};

const CATSKILLS_LOCATIONS = {
  "1": PRESET_LOCATIONS["9"],
  "2": PRESET_LOCATIONS["10"],
  "3": PRESET_LOCATIONS["11"],
  "4": PRESET_LOCATIONS["12"]
};

const CHAMPLAIN_LACOLLE = {
  cbsaOfficeName: "St-Bernard-de-Lacolle",
  cbpPortNumber: "04071201",
  cbpPortName: "Champlain",
  spokenNameCanada: "Champlain border, entering Canada",
  spokenNameUs: "Champlain border, entering the United States"
};

function gatherOptions(action, timeout = 8, numDigits = 1) {
  return {
    input: "dtmf",
    action,
    method: "POST",
    timeout,
    numDigits,
    finishOnKey: ""
  };
}

function xmlEscape(text) {
  return String(text || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

function say(twiml, text) {
  const cleaned = String(text || "")
    .replace(/\s+/g, " ")
    .replace(/\s+([,.!?;:])/g, "$1")
    .trim();

  if (!cleaned) return;

  twiml.say(
    {
      ...SAY_OPTIONS
    },
    cleaned
  );
}

function playbackWithStarTwiml(text, options = {}) {
  const cleaned = String(text || "")
    .replace(/\s+/g, " ")
    .replace(/\s+([,.!?;:])/g, "$1")
    .trim();

  const rate = options.rate || "100%";
  const voice = xmlEscape(SAY_OPTIONS.voice);
  const language = xmlEscape(SAY_OPTIONS.language);

  const body = cleaned
    .split(/([.:]\s+)/)
    .map((part) => {
      if (/^\.\s+$/.test(part)) return '.<break time="120ms"/> ';
      if (/^:\s+$/.test(part)) return ':<break time="90ms"/> ';
      return xmlEscape(part);
    })
    .join("");

  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Gather input="dtmf" action="/during-playback" method="POST" timeout="1" numDigits="1" finishOnKey="">
    <Say voice="${voice}" language="${language}">
      <prosody rate="${rate}">${body}</prosody>
    </Say>
  </Gather>
  <Redirect method="POST">/after-prompt</Redirect>
</Response>`;

  return twiml;
}

function playbackAudioWithStarTwiml(audioUrl) {
  console.log("PLAYBACK AUDIO URL SENT TO TWILIO:", audioUrl);

  const safeUrl = xmlEscape(audioUrl);

  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Gather input="dtmf" action="/during-playback" method="POST" timeout="1" numDigits="1" finishOnKey="">
    <Play>${safeUrl}</Play>
  </Gather>
  <Redirect method="POST">/after-prompt</Redirect>
</Response>`;

  return twiml;
}

function getCallKey(req) {
  return String(req.body.CallSid || "unknown").trim();
}

function getDigits(req) {
  return String(req.body.Digits || "").trim();
}

function resetNoInputCount(req) {
  noInputCountByCall.delete(getCallKey(req));
}

function noInputHangupTwiml() {
  const twiml = new VoiceResponse();
  sayOrPlayGlobalAudio(
    twiml,
    "no-input-goodbye",
    "No input received. Goodbye."
  );
  twiml.hangup();
  return twiml;
}

function trackNoInputOrContinue(req, state, maxNoInputs = 3) {
  const key = getCallKey(req);
  const current = noInputCountByCall.get(key) || 0;
  const next = current + 1;
  noInputCountByCall.set(key, next);

  console.log("NO-INPUT count:", next, "state:", state, "CallSid:", key);

  if (next >= maxNoInputs) {
    clearCallState(req);
    return noInputHangupTwiml();
  }

  return null;
}

function placeLabel(location) {
  return location?.label || location?.name || "your area";
}

function loadJsonFile(filePath, fallback) {
  try {
    if (!fs.existsSync(filePath)) return fallback;
    const raw = fs.readFileSync(filePath, "utf8");
    return JSON.parse(raw || JSON.stringify(fallback));
  } catch (error) {
    console.error(`Failed to read ${filePath}:`, error.message);
    return fallback;
  }
}

function saveJsonFile(filePath, value) {
  try {
    fs.writeFileSync(filePath, JSON.stringify(value, null, 2), "utf8");
  } catch (error) {
    console.error(`Failed to write ${filePath}:`, error.message);
  }
}

function cleanForFilename(text) {
  return String(text || "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 80);
}

function sha256(text) {
  return crypto
    .createHash("sha256")
    .update(String(text || ""), "utf8")
    .digest("hex");
}

function normalizeSpeechForHash(text) {
  return String(text || "")
    .replace(/\s+/g, " ")
    .replace(/\s+([,.!?;:])/g, "$1")
    .trim();
}

function canadaAudioObjectName(location, audioKey) {
  const locationId = cleanForFilename(
    location?.id || location?.label || cacheKeyForLocation(location)
  );

  const safeKey = cleanForFilename(audioKey || "weather");

  return `canada-weather/${locationId}/${safeKey}.wav`;
}

function publicAudioUrlForObject(objectName) {
  return `${PUBLIC_AUDIO_BASE_URL.replace(/\/+$/, "")}/${objectName}`;
}

function audioUrlWithVersion(url, version) {
  if (!url) return url;

  const cleanVersion = String(version || "").trim().slice(0, 16);
  if (!cleanVersion) return url;

  // Remove old query string so we never stack ?v= over ?v=
  const baseUrl = String(url).split("?")[0];

  return `${baseUrl}?v=${encodeURIComponent(cleanVersion)}`;
}

async function generateAndUploadSpeechAudio({
  objectName,
  speech,
  speechHash,
  audioKey,
  location
}) {
  if (!GCS_BUCKET_NAME || !PUBLIC_AUDIO_BASE_URL) {
    throw new Error("Google Cloud audio storage is not configured");
  }

  const request = {
    input: { text: speech },
    voice: {
      languageCode: "en-US",
      name: GOOGLE_TTS_VOICE
    },
    audioConfig: {
      audioEncoding: "LINEAR16",
      sampleRateHertz: 8000
    }
  };

  const [response] = await ttsClient.synthesizeSpeech(request);

  if (!response.audioContent) {
    throw new Error("Google TTS returned empty audio content");
  }

  await storageClient
    .bucket(GCS_BUCKET_NAME)
    .file(objectName)
    .save(response.audioContent, {
      resumable: false,
      contentType: "audio/wav",
      metadata: {
        cacheControl: "public, max-age=86400",
        metadata: {
          speechHash,
          voice: GOOGLE_TTS_VOICE,
          audioKey: String(audioKey || ""),
          location: location?.label || location?.name || "",
          updatedAt: new Date().toISOString()
        }
      }
    });

  return publicAudioUrlForObject(objectName);
}

async function getExistingGcsAudioIfHashMatches(objectName, speechHash) {
  if (!GCS_BUCKET_NAME || !PUBLIC_AUDIO_BASE_URL) {
    return null;
  }

  try {
    const file = storageClient.bucket(GCS_BUCKET_NAME).file(objectName);
    const [exists] = await file.exists();

    if (!exists) {
      return null;
    }

    const [metadata] = await file.getMetadata();
    const existingHash = metadata?.metadata?.speechHash || "";
    const existingVoice = metadata?.metadata?.voice || "";

    if (existingHash === speechHash && existingVoice === GOOGLE_TTS_VOICE) {
      const plainUrl = publicAudioUrlForObject(objectName);

      return {
        url: audioUrlWithVersion(plainUrl, speechHash),
        hash: existingHash,
        voice: existingVoice
      };
    }

    console.log("GCS audio exists but hash does not match:", {
      objectName,
      existingHash,
      newHash: speechHash,
      existingVoice,
      voice: GOOGLE_TTS_VOICE
    });

    return null;
  } catch (error) {
    console.error("GCS metadata check failed:", {
      objectName,
      message: error.message
    });
    return null;
  }
}

function refreshCanadaAudioInBackground({ objectName, speech, speechHash, location, audioKey }) {
  if (!GCS_BUCKET_NAME || !PUBLIC_AUDIO_BASE_URL) {
    console.log("Canada audio cache skipped: Google Cloud storage is not configured");
    return;
  }

  if (canadaAudioJobsInFlight.has(objectName)) {
    console.log("Canada audio generation already in flight:", objectName);
    return;
  }

  const job = (async () => {
    const gcsHit = await getExistingGcsAudioIfHashMatches(objectName, speechHash);

    if (gcsHit?.url) {
      const updatedCache = loadJsonFile(CANADA_AUDIO_CACHE_FILE, {});

      updatedCache[objectName] = {
        hash: speechHash,
        url: gcsHit.url,
        updatedAt: new Date().toISOString(),
        location: location?.label || location?.name || "",
        audioKey,
        voice: GOOGLE_TTS_VOICE,
        source: "gcs-metadata"
      };

      saveJsonFile(CANADA_AUDIO_CACHE_FILE, updatedCache);

      console.log("TTS SKIPPED, GCS audio already matches:", objectName);
      return;
    }

    console.log("TTS WILL RUN:", {
      objectName,
      audioKey,
      voice: GOOGLE_TTS_VOICE,
      newHash: speechHash,
      source: "background-refresh",
      speechPreview: speech.slice(0, 160)
    });

    const uploadedUrl = await generateAndUploadSpeechAudio({
      objectName,
      speech,
      speechHash,
      audioKey,
      location
    });

    const versionedUploadedUrl = audioUrlWithVersion(uploadedUrl, speechHash);

    const updatedCache = loadJsonFile(CANADA_AUDIO_CACHE_FILE, {});

    updatedCache[objectName] = {
      hash: speechHash,
      url: versionedUploadedUrl,
      updatedAt: new Date().toISOString(),
      location: location?.label || location?.name || "",
      audioKey,
      voice: GOOGLE_TTS_VOICE,
      source: "generated"
    };

    saveJsonFile(CANADA_AUDIO_CACHE_FILE, updatedCache);

    console.log("Canada audio updated:", objectName);
  })()
    .catch((error) => {
      console.error("Canada audio background update failed:", error.message);
    })
    .finally(() => {
      canadaAudioJobsInFlight.delete(objectName);
    });

  canadaAudioJobsInFlight.set(objectName, job);
}

async function updateCanadaAudioNow({ location, audioKey, text }) {
  const cleanedSpeech = normalizeSpeechForHash(text);

  if (!cleanedSpeech) {
    return {
      status: "empty",
      audioKey
    };
  }

  if (!GCS_BUCKET_NAME || !PUBLIC_AUDIO_BASE_URL) {
    throw new Error("Google Cloud audio storage is not configured");
  }

  const objectName = canadaAudioObjectName(location, audioKey);
  const speechHash = sha256(`${GOOGLE_TTS_VOICE}||${cleanedSpeech}`);

  const cache = loadJsonFile(CANADA_AUDIO_CACHE_FILE, {});
  const existing = cache[objectName];

  if (existing?.hash === speechHash && existing?.url) {
    const versionedExistingUrl = audioUrlWithVersion(existing.url, speechHash);

    return {
      status: "unchanged",
      objectName,
      url: versionedExistingUrl,
      audioKey
    };
  }

  const gcsHit = await getExistingGcsAudioIfHashMatches(objectName, speechHash);

  if (gcsHit?.url) {
    const updatedCache = loadJsonFile(CANADA_AUDIO_CACHE_FILE, {});

    updatedCache[objectName] = {
      hash: speechHash,
      url: gcsHit.url,
      updatedAt: new Date().toISOString(),
      location: location?.label || location?.name || "",
      audioKey,
      voice: GOOGLE_TTS_VOICE,
      source: "gcs-metadata"
    };

    saveJsonFile(CANADA_AUDIO_CACHE_FILE, updatedCache);

    console.log("TTS SKIPPED, GCS audio already matches:", objectName);

    return {
      status: "unchanged-gcs",
      objectName,
      url: gcsHit.url,
      audioKey
    };
  }

  if (canadaAudioJobsInFlight.has(objectName)) {
    console.log("Warm-up waiting for existing Canada audio job:", objectName);
    await canadaAudioJobsInFlight.get(objectName).catch(() => null);

    const refreshedCache = loadJsonFile(CANADA_AUDIO_CACHE_FILE, {});
    const refreshed = refreshedCache[objectName];

    if (refreshed?.hash === speechHash && refreshed?.url) {
      return {
        status: "already-updated-by-existing-job",
        objectName,
        url: refreshed.url,
        audioKey
      };
    }
  }

  console.log("TTS WILL RUN:", {
    objectName,
    audioKey,
    voice: GOOGLE_TTS_VOICE,
    newHash: speechHash,
    existingHash: existing?.hash || "",
    existingUrl: existing?.url || "",
    sameHash: existing?.hash === speechHash,
    source: "warmup-now",
    speechPreview: cleanedSpeech.slice(0, 160)
  });

  const uploadedUrl = await generateAndUploadSpeechAudio({
    objectName,
    speech: cleanedSpeech,
    speechHash,
    audioKey,
    location
  });

  const versionedUploadedUrl = audioUrlWithVersion(uploadedUrl, speechHash);

  const updatedCache = loadJsonFile(CANADA_AUDIO_CACHE_FILE, {});

  updatedCache[objectName] = {
    hash: speechHash,
    url: versionedUploadedUrl,
    updatedAt: new Date().toISOString(),
    location: location?.label || location?.name || "",
    audioKey,
    voice: GOOGLE_TTS_VOICE
  };

  saveJsonFile(CANADA_AUDIO_CACHE_FILE, updatedCache);

  console.log("Canada audio warm-up updated:", objectName);

  return {
    status: "updated",
    objectName,
    url: versionedUploadedUrl,
    audioKey
  };
  }
  
function getCanadaAudioDecision(location, audioKey, text) {
  const cleanedSpeech = normalizeSpeechForHash(text);

  if (!cleanedSpeech) {
    return {
      mode: "say",
      speech: ""
    };
  }

  const objectName = canadaAudioObjectName(location, audioKey);
  const pendingAudioUrl = publicAudioUrlForObject(objectName);
  const speechHash = sha256(`${GOOGLE_TTS_VOICE}||${cleanedSpeech}`);

  const cache = loadJsonFile(CANADA_AUDIO_CACHE_FILE, {});
  const existing = cache[objectName];

  // Case 1:
  // Exact same script as the saved audio.
  // Play the current Google audio.
  if (existing?.hash === speechHash && existing?.url) {
    return {
      mode: "play",
      url: audioUrlWithVersion(existing.url, speechHash),
      reason: "exact-cache-hit"
    };
  }

  // Script is new or changed, so start creating the updated Google audio.
  refreshCanadaAudioInBackground({
    objectName,
    speech: cleanedSpeech,
    speechHash,
    location,
    audioKey
  });

  // Case 2:
  // Script changed, but an older Google audio file exists.
  // Play old Google audio now, and the next caller will get the updated file.
  if (existing?.url) {
    return {
      mode: "play",
      url: audioUrlWithVersion(existing.url, existing.hash || "stale"),
      pendingAudioUrl: audioUrlWithVersion(pendingAudioUrl, speechHash),
      reason: "stale-cache-played-while-refreshing"
    };
  }

  // Case 3:
  // No Google audio exists yet.
  // Use Twilio Say once so the caller hears something,
  // while Google audio is generated in the background.
  return {
    mode: "say",
    speech: cleanedSpeech,
    pendingAudioUrl,
    reason: "no-audio-yet"
  };
}

function sayOrPlayCanadaAudio(twimlNode, location, audioKey, text) {
  const decision = getCanadaAudioDecision(location, audioKey, text);

  if (decision.mode === "play" && decision.url) {
    console.log("MENU AUDIO URL SENT TO TWILIO:", {
      location: location?.id || location?.label || "",
      audioKey,
      reason: decision.reason || "",
      url: decision.url
    });

    twimlNode.play(decision.url);
    return;
  }

  say(twimlNode, decision.speech || text);
}

function getTemporaryLocation(req) {
  return temporaryLocationsByCall.get(getCallKey(req)) || null;
}

function saveTemporaryLocationForCall(req, location) {
  temporaryLocationsByCall.set(getCallKey(req), location);
}

function clearPendingLocationChoice(req) {
  pendingLocationChoiceByCall.delete(getCallKey(req));
}

function getActiveLocation(req) {
  return getTemporaryLocation(req);
}

function setLastPlayback(req, payload) {
  lastPlaybackByCall.set(getCallKey(req), payload);
}

function getLastPlayback(req) {
  return lastPlaybackByCall.get(getCallKey(req)) || null;
}

function setMenuState(req, state) {
  menuStateByCall.set(getCallKey(req), state);
}

function getMenuState(req) {
  return menuStateByCall.get(getCallKey(req)) || "";
}

function getMenuHistory(req) {
  return menuHistoryByCall.get(getCallKey(req)) || [];
}

function getBorderDirection(req) {
  return borderDirectionByCall.get(getCallKey(req)) || null;
}

function setBorderDirection(req, direction) {
  borderDirectionByCall.set(getCallKey(req), direction);
}

function shouldTrackHistoryState(state) {
  return [
    "root-menu",
    "location-menu",
    "us-location-menu",
    "catskills-menu",
    "main-menu",
    "forecast-menu",
    "exchange-menu",
    "exchange-currency-menu",
    "metals-menu",
    "gas-menu"
  ].includes(state);
}

function pushMenuHistory(req, state) {
  if (!shouldTrackHistoryState(state)) return;
  const key = getCallKey(req);
  const history = menuHistoryByCall.get(key) || [];
  if (history[history.length - 1] !== state) history.push(state);
  menuHistoryByCall.set(key, history);
}

function popMenuHistory(req) {
  const key = getCallKey(req);
  const history = menuHistoryByCall.get(key) || [];
  if (history.length > 0) history.pop();
  menuHistoryByCall.set(key, history);
  return history;
}

function getUnitPreference(req) {
  return unitPreferenceByCall.get(getCallKey(req)) || "C";
}

function setUnitPreference(req, unit) {
  unitPreferenceByCall.set(getCallKey(req), unit === "F" ? "F" : "C");
}

function toggleUnitPreference(req) {
  const next = getUnitPreference(req) === "F" ? "C" : "F";
  setUnitPreference(req, next);
  return next;
}

function getExchangeSelection(req) {
  return exchangeSelectionByCall.get(getCallKey(req)) || null;
}

function setExchangeSelection(req, selection) {
  exchangeSelectionByCall.set(getCallKey(req), selection);
}

function clearCallState(req) {
  const key = getCallKey(req);
  temporaryLocationsByCall.delete(key);
  pendingLocationChoiceByCall.delete(key);
  lastPlaybackByCall.delete(key);
  menuStateByCall.delete(key);
  menuHistoryByCall.delete(key);
  unitPreferenceByCall.delete(key);
  exchangeSelectionByCall.delete(key);
  exchangeCurrencyByCall.delete(key);
  borderDirectionByCall.delete(key);
  introAdPlayedByCall.delete(key);
  noInputCountByCall.delete(key);
}

function appendVoicemailRecord(record) {
  const current = loadJsonFile(VOICEMAILS_FILE, []);
  current.push(record);
  saveJsonFile(VOICEMAILS_FILE, current);
}

function updateVoicemailRecord(callSid, updates) {
  const current = loadJsonFile(VOICEMAILS_FILE, []);
  let found = false;
  for (let i = current.length - 1; i >= 0; i--) {
    if (current[i].callSid === callSid) {
      current[i] = { ...current[i], ...updates };
      found = true;
      break;
    }
  }
  if (!found) current.push({ callSid, ...updates });
  saveJsonFile(filePath = VOICEMAILS_FILE, value = current);
}

function normalizePlaceName(name) {
  return String(name || "")
    .toUpperCase()
    .replace(/,\s*CANADA/g, "")
    .replace(/,\s*USA/g, "")
    .replace(/[^A-Z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
}

function cacheKeyForLocation(location) {
  const place = normalizePlaceName(location.name);
  return place || `${Number(location.latitude).toFixed(2)},${Number(location.longitude).toFixed(2)}`;
}

function pruneForecastCache() {
  const now = Date.now();
  for (const [key, value] of forecastCache.entries()) {
    if (!value || now - value.timestamp > STALE_FORECAST_MS) forecastCache.delete(key);
  }
}

function getCachedForecast(location, { allowStale = false } = {}) {
  const key = cacheKeyForLocation(location);
  const cached = forecastCache.get(key);
  if (!cached) return null;
  const age = Date.now() - cached.timestamp;
  if (age <= FORECAST_CACHE_MS) return { data: cached.data, isStale: false, key, age };
  if (allowStale && age <= STALE_FORECAST_MS) return { data: cached.data, isStale: true, key, age };
  return null;
}

function setCachedForecast(location, data) {
  const key = cacheKeyForLocation(location);
  forecastCache.set(key, { data, timestamp: Date.now() });
  return key;
}

function parsePlainDate(isoDate) {
  const text = String(isoDate || "").slice(0, 10);
  const [year, month, day] = text.split("-").map(Number);
  if (!year || !month || !day) return new Date(isoDate);
  return new Date(year, month - 1, day, 12, 0, 0);
}

function fullDateLabel(iso, tz) {
  return parsePlainDate(iso).toLocaleDateString("en-US", {
    weekday: "long",
    month: "long",
    day: "numeric",
    timeZone: tz || "UTC"
  });
}

function getDatePartFromLocalIso(iso) {
  return String(iso || "").slice(0, 10);
}

function getHourFromLocalIso(iso) {
  const match = String(iso || "").match(/T(\d{1,2}):(\d{2})/);
  return match ? Number(match[1]) : 12;
}

function getMinuteFromLocalIso(iso) {
  const match = String(iso || "").match(/T(\d{1,2}):(\d{2})/);
  return match ? Number(match[2]) : 0;
}

function formatLocalIsoTimeLabel(iso) {
  const hour24 = getHourFromLocalIso(iso);
  const minute = getMinuteFromLocalIso(iso);
  const suffix = hour24 >= 12 ? "PM" : "AM";
  let hour12 = hour24 % 12;
  if (hour12 === 0) hour12 = 12;
  return `${hour12}:${String(minute).padStart(2, "0")} ${suffix}`;
}

function addHoursToLocalIso(iso, hoursToAdd) {
  const datePart = getDatePartFromLocalIso(iso);
  const [year, month, day] = datePart.split("-").map(Number);
  const hour = getHourFromLocalIso(iso);
  const minute = getMinuteFromLocalIso(iso);
  if (!year || !month || !day) return iso;
  const dt = new Date(Date.UTC(year, month - 1, day, hour, minute, 0));
  dt.setUTCHours(dt.getUTCHours() + Number(hoursToAdd || 0));
  return `${dt.getUTCFullYear()}-${String(dt.getUTCMonth() + 1).padStart(2, "0")}-${String(dt.getUTCDate()).padStart(2, "0")}T${String(dt.getUTCHours()).padStart(2, "0")}:${String(dt.getUTCMinutes()).padStart(2, "0")}`;
}

function addDaysToDateText(dateText, daysToAdd) {
  const [year, month, day] = String(dateText || "").split("-").map(Number);
  if (!year || !month || !day) return dateText;
  const dt = new Date(Date.UTC(year, month - 1, day, 12, 0, 0));
  dt.setUTCDate(dt.getUTCDate() + Number(daysToAdd || 0));
  return `${dt.getUTCFullYear()}-${String(dt.getUTCMonth() + 1).padStart(2, "0")}-${String(dt.getUTCDate()).padStart(2, "0")}`;
}

function issuedDateLabelToday(tz) {
  return new Date().toLocaleDateString("en-US", {
    month: "long",
    day: "numeric",
    year: "numeric",
    timeZone: tz || "UTC"
  });
}

function issuedMonthDayLabel(rawTimestamp, timezone) {
  const text = String(rawTimestamp || "").trim();
  if (!text) {
    return new Date().toLocaleDateString("en-US", {
      month: "long",
      day: "numeric",
      timeZone: timezone || "America/Toronto"
    });
  }

  const parsed = new Date(text);
  if (!Number.isNaN(parsed.getTime())) {
    return parsed.toLocaleDateString("en-US", {
      month: "long",
      day: "numeric",
      timeZone: timezone || "America/Toronto"
    });
  }

  const iso = formatEcLocalIso(text, timezone || "America/Toronto");
  if (iso) {
    const dateText = getDatePartFromLocalIso(iso);
    return parsePlainDate(dateText).toLocaleDateString("en-US", {
      month: "long",
      day: "numeric",
      timeZone: timezone || "America/Toronto"
    });
  }

  return new Date().toLocaleDateString("en-US", {
    month: "long",
    day: "numeric",
    timeZone: timezone || "America/Toronto"
  });
}

function retrievedTimeLabelNow(tz) {
  return new Date().toLocaleTimeString("en-US", {
    hour: "numeric",
    minute: "2-digit",
    hour12: true,
    timeZone: tz || "UTC"
  });
}

function getHourInTz(iso) {
  return getHourFromLocalIso(iso);
}

function getNowHourInTz(timezone) {
  const parts = new Intl.DateTimeFormat("en-US", {
    hour: "numeric",
    hour12: false,
    timeZone: timezone || "UTC"
  }).formatToParts(new Date());
  return Number(parts.find((p) => p.type === "hour")?.value || 12);
}

function getCurrentLocalDateParts(timezone) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: timezone || "UTC",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false
  }).formatToParts(new Date());
  const get = (type) => parts.find((p) => p.type === type)?.value;
  return {
    date: `${get("year")}-${get("month")}-${get("day")}`,
    hour: Number(get("hour") || 0),
    minute: Number(get("minute") || 0)
  };
}

function getHourlyForecastStartLocalIso(timezone) {
  const nowLocal = getCurrentLocalDateParts(timezone || "UTC");
  let dateText = nowLocal.date;
  let hour = nowLocal.hour;

  /*
    Hourly forecast window rule:
    - From :00 through :30, include the current hour.
      Example: 3:00-3:30 starts from 3:00.
    - From :31 through :59, start from the next hour.
      Example: 3:31-3:59 starts from 4:00.
  */
  if (nowLocal.minute >= 31) {
    hour += 1;
  }

  if (hour >= 24) {
    hour = 0;
    dateText = addDaysToDateText(dateText, 1);
  }

  return `${dateText}T${String(hour).padStart(2, "0")}:00`;
}

function monthDayLabel(dateText, tz) {
  return parsePlainDate(dateText).toLocaleDateString("en-US", {
    month: "long",
    day: "numeric",
    timeZone: tz || "UTC"
  });
}

function weekdayMonthDayLabel(dateText, tz) {
  return parsePlainDate(dateText).toLocaleDateString("en-US", {
    weekday: "long",
    month: "long",
    day: "numeric",
    timeZone: tz || "UTC"
  });
}

function relativeMenuDayLabel(dateText, tz) {
  const today = getCurrentLocalDateParts(tz || "UTC").date;
  const tomorrow = addDaysToDateText(today, 1);

  if (dateText === today) return `Today, ${monthDayLabel(dateText, tz)}`;
  if (dateText === tomorrow) return `Tomorrow, ${monthDayLabel(dateText, tz)}`;
  return weekdayMonthDayLabel(dateText, tz);
}

function getGreetingForTime(timezone = "America/Toronto") {
  const nowLocal = getCurrentLocalDateParts(timezone);
  const hour = nowLocal.hour;

  // 5:00 AM - 11:59 AM
  if (hour >= 5 && hour < 12) {
    return "Good morning";
  }

  // 12:00 PM - 4:59 PM
  if (hour >= 12 && hour < 17) {
    return "Good afternoon";
  }

  // 5:00 PM - 4:59 AM
  return "Good evening";
}

function isBackKey(req) {
  return getDigits(req) === "*";
}

function parseRootMenuChoice(req) {
  return getDigits(req);
}

function parseMainMenuChoice(req) {
  return getDigits(req);
}

function parseAfterChoice(req) {
  return getDigits(req);
}

function parseForecastDayChoice(req) {
  const digit = getDigits(req);
  if (digit === "0") return "all";
  if (/^[1-9]$/.test(digit)) return parseInt(digit, 10) - 1;
  return -1;
}

function parseLocationChoice(req) {
  const digit = getDigits(req);
  if (/^[1-4]$/.test(digit)) return digit;
  if (digit === "9") return "9";
  return "";
}

function parseUSLocationChoice(req) {
  const digit = getDigits(req);
  if (/^[1-6]$/.test(digit)) return digit;
  return "";
}

function parseCatskillsLocationChoice(req) {
  const digit = getDigits(req);
  if (/^[1-4]$/.test(digit)) return digit;
  return "";
}

function parseExchangeChoice(req) {
  const digit = getDigits(req);
  if (digit === "1") return { from: "USD", to: "CAD" };
  if (digit === "2") return { from: "CAD", to: "USD" };
  return null;
}

function parseBorderDirectionChoice(req) {
  const digit = getDigits(req);
  if (digit === "1") return "canada";
  if (digit === "2") return "us";
  return "";
}

function parseBorderTypeChoice(req) {
  const digit = getDigits(req);
  if (digit === "1") return "official";
  if (digit === "2") return "live";
  return "";
}

function parseAmountDigits(req) {
  return String(req.body.Digits || "").replace(/[^\d]/g, "").trim();
}

function cToF(value) {
  return (Number(value || 0) * 9) / 5 + 32;
}

function kmhToMph(value) {
  return Number(value || 0) * 0.621371;
}

function tempValueForUnit(value, unit) {
  return unit === "F" ? cToF(value) : Number(value || 0);
}

function speedValueForUnit(value, unit) {
  return unit === "F" ? kmhToMph(value) : Number(value || 0);
}

function speedUnitLabel(unit) {
  return unit === "F" ? "miles per hour" : "kilometres per hour";
}

function formatSignedTemp(value, unit = "C") {
  const n = Math.round(tempValueForUnit(value, unit));
  if (n < 0) return `minus ${Math.abs(n)}`;
  if (n > 0) return `${n}`;
  return "zero";
}

function formatForecastTempValue(value, unit = "C") {
  const n = Math.round(tempValueForUnit(value, unit));
  if (n < 0) return `minus ${Math.abs(n)}`;
  if (n > 0) return `plus ${n}`;
  return "zero";
}

function formatMoneyAmount(value) {
  const n = Number(value || 0);
  if (!Number.isFinite(n)) return "0.00";
  return n.toFixed(2);
}

function currencySpeech(code) {
  if (code === "USD") return "U S dollars";
  if (code === "CAD") return "Canadian dollars";
  return String(code || "");
}

function exchangeAsOfTime(timezone = "America/Toronto") {
  return new Date().toLocaleTimeString("en-US", {
    hour: "numeric",
    minute: "2-digit",
    hour12: true,
    timeZone: timezone
  });
}

function greetingAudioKey(greeting) {
  return `greeting-${cleanForFilename(greeting)}`;
}

function buildRootMenuIntroText() {
  return "Welcome to the Weather and Info Line.";
}

function buildRootMenuChoicesText() {
  if (!featureOn("FEATURE_METALS") && !featureOn("FEATURE_GAS")) {
    return "Press 1 for weather. Press 2 for exchange rate. Press 4 for border wait time. To advertise, or to leave comments and feedback, press 9.";
  }
  const metals = featureOn("FEATURE_METALS");
  const gas = featureOn("FEATURE_GAS");
  const pricesLabel = metals && gas
    ? "gold, silver, Bitcoin, gas prices and stocks"
    : metals
      ? "gold, silver, Bitcoin and stocks"
      : "gas prices and stocks";
  return [
    "Press 1 for weather.",
    "Press 2 for exchange rate.",
    `Press 3 for ${pricesLabel}.`,
    "Press 4 for border wait time.",
    "To advertise, or to leave comments and feedback, press 9."
  ].join(" ");
}

function buildRootMenuText() {
  return `${buildRootMenuIntroText()} ${buildRootMenuChoicesText()}`;
}

function buildLocationMenuText({ allowBack = false, allowVoicemail = false } = {}) {
  const parts = [
    "Press 1 for Montreal.",
    "Press 2 for Tosh.",
    "Press 3 for Laurentians.",
    "Press 4 for United States."
  ];

  if (allowVoicemail) {
    parts.push("Press 9 to leave a comment or suggestion.");
  }

  if (allowBack) {
    parts.push("Press star for the previous menu.");
  }

  return parts.join(" ");
}

function buildUSLocationMenuText() {
  return "For United States, press 1 for Brooklyn. Press 2 for Monroe. Press 3 for Monsey. Press 4 for Lakewood. Press 5 for Toms River. Press 6 for Catskills. Press star for the previous menu.";
}

function buildCatskillsMenuText() {
  return "For Catskills, press 1 for Monticello. Press 2 for Fallsburg. Press 3 for White Lake. Press 4 for Woodbourne. Press star for the previous menu.";
}

function isGoogleAudioLocation(location) {
  return location?.country === "CA" || location?.country === "US";
}

function buildBorderMenuText() {
  return "Champlain border wait time. Press 1 for entering Canada. Press 2 for entering the United States. Press star for the previous menu.";
}

function buildBorderSubmenuText(direction) {
  if (direction === "canada") {
    return "Entering Canada. Press 1 for official border wait time. Press 2 for live traffic. Press star for the previous menu.";
  }

  return "Entering the United States. Press 1 for official border wait time. Press 2 for live traffic. Press star for the previous menu.";
}

function borderOfficialAudioKey(choice) {
  if (choice === "official_into_canada") return "border-official-into-canada";
  if (choice === "official_into_us") return "border-official-into-us";
  return "border-official";
}

function buildCanadaAfterForecastInstructionsText(unit = "C") {
  const unitText =
    unit === "F"
      ? "Press 7 to switch back to Celsius."
      : "Press 7 to hear it in Fahrenheit.";

  return `Press star to go back. Press pound to repeat. Press 5 for the main menu. ${unitText}`;
}

function canadaAfterForecastInstructionsAudioKey(unit = "C") {
  return `canada-after-forecast-instructions-${unit === "F" ? "f" : "c"}`;
}

function buildVoicemailPromptText() {
  return "To advertise, leave a comment, or send feedback, please leave your message after the beep. When you are finished, just hang up.";
}

function buildVoicemailNoRecordingText() {
  return "I did not receive a recording.";
}

function buildVoicemailSavedText() {
  return "Thank you. Your message has been saved.";
}

function buildVoicemailNoMessageText() {
  return "I did not receive a message.";
}

function sayOrPlayGlobalAudio(twimlNode, audioKey, text) {
  return sayOrPlayCanadaAudio(
    twimlNode,
    GLOBAL_AUDIO_LOCATION,
    audioKey,
    text
  );
}

function playIntroAdIfNeeded(twiml, req = null) {
  const introAdEnabled = String(process.env.INTRO_AD_ENABLED || "0").trim() === "1";
  const introAdUrl = String(process.env.INTRO_AD_AUDIO_URL || "").trim();
  const oncePerCall = String(process.env.INTRO_AD_ONCE_PER_CALL || "1").trim() !== "0";

  if (!introAdEnabled || !introAdUrl) {
    return;
  }

  if (!req || !oncePerCall) {
    twiml.play(introAdUrl);
    return;
  }

  const key = getCallKey(req);

  if (introAdPlayedByCall.get(key)) {
    return;
  }

  twiml.play(introAdUrl);
  introAdPlayedByCall.set(key, true);
}

function buildRootMenuInto(twiml, req = null) {
  const gather = twiml.gather(gatherOptions("/root-menu", 8, 1));

  sayOrPlayGlobalAudio(
    gather,
    "root-menu-intro",
    buildRootMenuIntroText()
  );

  playIntroAdIfNeeded(gather, req);

  sayOrPlayGlobalAudio(
    gather,
    "root-menu-choices",
    buildRootMenuChoicesText()
  );

  twiml.redirect({ method: "POST" }, "/root-menu-prompt");
}

function buildMainMenuText(activeLocationName) {
  return `${activeLocationName}. Press 1 for daily forecast. Press 2 for hourly forecast. Press 3 for current weather. Press star for the previous menu.`;
}

function buildMainMenuInto(twiml, activeLocationName, location = null) {
  const gather = twiml.gather(gatherOptions("/menu", 8, 1));

  if (isGoogleAudioLocation(location)) {
    sayOrPlayCanadaAudio(
      gather,
      location,
      "main-menu",
      buildMainMenuText(activeLocationName)
    );
  } else {
    say(gather, buildMainMenuText(activeLocationName));
  }

  twiml.redirect({ method: "POST" }, "/main-menu");
}

function buildCanadaMainMenuInto(twiml, location) {
  const gather = twiml.gather(gatherOptions("/menu", 8, 1));
  sayOrPlayCanadaAudio(
    gather,
    location,
    "main-menu",
    buildMainMenuText(placeLabel(location))
  );
  twiml.redirect({ method: "POST" }, "/main-menu");
}

function buildBorderMenuInto(twiml) {
  const gather = twiml.gather(gatherOptions("/border-menu", 8, 1));

  sayOrPlayGlobalAudio(
    gather,
    "border-menu",
    buildBorderMenuText()
  );

  twiml.redirect({ method: "POST" }, "/border-menu-prompt");
}

function buildBorderSubmenuInto(twiml, direction) {
  const gather = twiml.gather(gatherOptions("/border-submenu", 8, 1));

  sayOrPlayGlobalAudio(
    gather,
    direction === "canada" ? "border-submenu-canada" : "border-submenu-us",
    buildBorderSubmenuText(direction)
  );

  twiml.redirect({ method: "POST" }, "/border-submenu-prompt");
}

function rootMenuTwiml(req = null) {
  const twiml = new VoiceResponse();
  buildRootMenuInto(twiml, req);
  return twiml;
}

function locationMenuTwiml({ allowBack = false, allowVoicemail = false } = {}) {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/set-location-choice", 7, 1));

  const audioKeyParts = ["location-menu"];

  if (allowBack) {
    audioKeyParts.push("back");
  }

  if (allowVoicemail) {
    audioKeyParts.push("voicemail");
  }

  sayOrPlayGlobalAudio(
    gather,
    audioKeyParts.join("-"),
    buildLocationMenuText({ allowBack, allowVoicemail })
  );

  twiml.redirect({ method: "POST" }, "/location-menu-prompt");
  return twiml;
}

function usLocationMenuTwiml() {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/set-us-location-choice", 7, 1));

  sayOrPlayGlobalAudio(
    gather,
    "us-location-menu",
    buildUSLocationMenuText()
  );

  twiml.redirect({ method: "POST" }, "/us-location-menu-prompt");
  return twiml;
}

function catskillsMenuTwiml() {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/set-catskills-location-choice", 7, 1));

  sayOrPlayGlobalAudio(
    gather,
    "catskills-menu",
    buildCatskillsMenuText()
  );

  twiml.redirect({ method: "POST" }, "/catskills-menu-prompt");
  return twiml;
}

function exchangeMenuTwiml() {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/set-exchange-choice", 7, 1));

  say(
    gather,
    "Press 1 to convert U S dollars to Canadian dollars. Press 2 to convert Canadian dollars to U S dollars. Press star for the previous menu."
  );

  twiml.redirect({ method: "POST" }, "/exchange-menu-prompt");
  return twiml;
}

function borderMenuTwiml() {
  const twiml = new VoiceResponse();
  buildBorderMenuInto(twiml);
  return twiml;
}

function exchangeAmountPromptTwiml(req, selection) {
  const twiml = new VoiceResponse();

  const gather = twiml.gather({
    input: "dtmf",
    action: "/exchange-amount",
    method: "POST",
    timeout: 8,
    finishOnKey: "#"
  });

  const directionText =
    selection.from === "USD" ? "U S to Canadian" : "Canadian to U S";

  say(
    gather,
    `${directionText} exchange rate as of ${selection.asOfTime} is ${Number(selection.rate).toFixed(4)}. Enter amount of ${currencySpeech(selection.from)} you want to exchange then press pound. Press star to go back.`
  );

  twiml.redirect({ method: "POST" }, "/exchange-amount-prompt");
  return twiml;
}

function afterActionTwiml(req) {
  const twiml = new VoiceResponse();

  const gather = twiml.gather({
    input: "dtmf",
    action: "/after",
    method: "POST",
    timeout: 6,
    numDigits: 1,
    finishOnKey: ""
  });

  const playback = getLastPlayback(req);

  if (isSimpleSpeechPlayback(playback)) {
    say(gather, "Press star to go back. Press pound to repeat. Press 5 for the main menu.");
  } else {
    const unit = getUnitPreference(req);
    const activeLocation = getActiveLocation(req);

    if (isGoogleAudioLocation(activeLocation) && playback?.type) {
      sayOrPlayGlobalAudio(
        gather,
        canadaAfterForecastInstructionsAudioKey(unit),
        buildCanadaAfterForecastInstructionsText(unit)
      );
    } else {
      const unitText =
        unit === "F"
          ? "Press 7 to switch back to Celsius."
          : "Press 7 to hear it in Fahrenheit.";

      say(
        gather,
        `Press star to go back. Press pound to repeat. Press 5 for the main menu. ${unitText}`
      );
    }
  }

  twiml.hangup();
  return twiml;
}

function voicemailPromptTwiml() {
  const twiml = new VoiceResponse();

  sayOrPlayGlobalAudio(
    twiml,
    "voicemail-prompt",
    buildVoicemailPromptText()
  );

  twiml.record({
    action: "/handle-recording",
    method: "POST",
    maxLength: 180,
    finishOnKey: "",
    playBeep: true,
    trim: "trim-silence",
    recordingStatusCallback: "/recording-status",
    recordingStatusCallbackMethod: "POST",
    recordingStatusCallbackEvent: ["completed"]
  });

  sayOrPlayGlobalAudio(
    twiml,
    "voicemail-no-recording",
    buildVoicemailNoRecordingText()
  );

  twiml.redirect({ method: "POST" }, "/after-prompt");
  return twiml;
}

function weatherCodeToText(code, isNight = false) {
  const n = Number(code);
  if (n === 0) return isNight ? "clear" : "sunny";
  if (n === 1) return isNight ? "mostly clear" : "mostly sunny";
  if (n === 2) return isNight ? "partly cloudy" : "a mix of sun and cloud";
  if (n === 3) return "cloudy";
  const map = {
    45: "foggy",
    48: "freezing fog",
    51: "light drizzle",
    53: "drizzle",
    55: "heavy drizzle",
    56: "light freezing drizzle",
    57: "heavy freezing drizzle",
    61: "light rain",
    63: "rain",
    65: "heavy rain",
    66: "light freezing rain",
    67: "heavy freezing rain",
    71: "light snow",
    73: "snow",
    75: "heavy snow",
    77: "ice pellets",
    80: "light showers",
    81: "showers",
    82: "heavy showers",
    85: "light snow showers",
    86: "heavy snow showers",
    95: "thunderstorms",
    96: "thunderstorms with hail",
    99: "severe thunderstorms with hail"
  };
  return map[n] || "mixed weather";
}

function isNightHourFromIso(iso) {
  const hour = getHourInTz(iso);
  return hour < 6 || hour >= 18;
}

function degreesToCompass(deg) {
  const directions = ["north", "northeast", "east", "southeast", "south", "southwest", "west", "northwest"];
  const normalized = ((Number(deg || 0) % 360) + 360) % 360;
  return directions[Math.round(normalized / 45) % 8];
}

function compassLettersToWords(text) {
  const value = String(text || "").trim().toUpperCase();
  const map = {
    N: "north",
    NNE: "north northeast",
    NE: "northeast",
    ENE: "east northeast",
    E: "east",
    ESE: "east southeast",
    SE: "southeast",
    SSE: "south southeast",
    S: "south",
    SSW: "south southwest",
    SW: "southwest",
    WSW: "west southwest",
    W: "west",
    WNW: "west northwest",
    NW: "northwest",
    NNW: "north northwest"
  };
  return map[value] || value.toLowerCase();
}

function firstNonNull(values) {
  for (const value of values) {
    if (value !== undefined && value !== null && Number.isFinite(Number(value))) return Number(value);
  }
  return null;
}

function classifyHourlyBucket(item, tz = "UTC") {
  const code = Number(item.code);
  const rainAmount = Number(item.rain || 0) + Number(item.showers || 0);
  const snowAmount = Number(item.snow || 0);
  const wind = Number(item.wind || 0);
  const precipChance = Number(item.rainChance || 0);
  const isNight = isNightHourFromIso(item.time, tz);
  let condition = weatherCodeToText(code, isNight);

  if (snowAmount > 0) condition = snowAmount >= 1.0 ? "snow" : "light snow";
  else if (rainAmount > 0) {
    condition = [80, 81, 82].includes(code)
      ? (rainAmount >= 1.5 ? "showers" : "light showers")
      : (rainAmount >= 1.5 ? "rain" : "light rain");
  }

  let precipTag = "dry";
  if ([95, 96, 99].includes(code)) precipTag = "storm";
  else if (snowAmount > 0.02 || [71, 73, 75, 77, 85, 86].includes(code)) precipTag = snowAmount >= 1.0 ? "snow" : "light-snow";
  else if (rainAmount > 0.05 || precipChance >= 35 || [51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 80, 81, 82].includes(code)) precipTag = rainAmount >= 1.5 ? "rain" : "light-rain";

  let windTag = "calm";
  if (wind >= 28) windTag = "windy";
  else if (wind >= 18) windTag = "breezy";

  const tempBand = Math.round(Number(item.temp || 0) / 2);
  // Environment Canada rows carry EC's own wording ("chance of flurries",
  // "periods of light snow"). A change in that wording starts a new block,
  // so two different conditions are never spoken as one.
  const ecCondition = String(item.condition || "").trim().toLowerCase();
  if (ecCondition) return `${ecCondition}|${windTag}|${tempBand}`;
  return `${condition}|${precipTag}|${windTag}|${tempBand}`;
}

function summarizeHourlyBlock(block, tz, unit = "C") {
  const first = block.items[0];
  const start = formatLocalIsoTimeLabel(block.start);
  const end = formatLocalIsoTimeLabel(addHoursToLocalIso(block.end, 1));
  const avgTempC = block.items.reduce((sum, x) => sum + Number(x.temp || 0), 0) / block.items.length;
  const avgAppTempC = block.items.reduce((sum, x) => sum + Number(x.apparentTemp ?? x.temp ?? 0), 0) / block.items.length;
  const avgTemp = Math.round(tempValueForUnit(avgTempC, unit));
  const avgAppTemp = Math.round(tempValueForUnit(avgAppTempC, unit));
  const maxRainChance = Math.max(...block.items.map((x) => Number(x.rainChance || 0)));
  const maxWind = Math.max(...block.items.map((x) => speedValueForUnit(x.wind || 0, unit)));
  const maxGust = Math.max(...block.items.map((x) => speedValueForUnit(x.gusts || 0, unit)));
  const totalRain = block.items.reduce((sum, x) => sum + Number(x.rain || 0) + Number(x.showers || 0), 0);
  const totalSnow = block.items.reduce((sum, x) => sum + Number(x.snow || 0), 0);
  const isNight = isNightHourFromIso(first.time, tz);
  const rawCondition = String(first.condition || "").trim();

  const spokenCondition = rawCondition
    ? rawCondition
        .replace(/\.\s*/g, ". ")
        .replace(/\s+/g, " ")
        .trim()
        .toLowerCase()
    : weatherCodeToText(first.code, isNight);

  // Environment Canada: put EC's likelihood right into the condition, once:
  // "chance of flurries" -> "60 percent chance of flurries";
  // "periods of light snow" -> "periods of light snow, 80 percent chance".
  let conditionText = spokenCondition;
  const mentionsPrecip = /snow|flurr|rain|shower|drizzle|pellet|hail|thunder|sleet|precip/.test(spokenCondition);
  if (rawCondition && maxRainChance > 0 && mentionsPrecip) {
    const pct = Math.round(maxRainChance);
    conditionText = /^chance of /.test(spokenCondition)
      ? `${pct} percent ${spokenCondition}`
      : `${spokenCondition}, ${pct} percent chance`;
  }

  const parts = [`From ${start} until ${end}, ${conditionText}. Around ${avgTemp} degrees.`];

  if (Math.abs(avgAppTemp - avgTemp) >= 3) {
    parts.push(`Feels like ${formatSignedTemp(avgAppTempC, unit)}.`);
  }
  if (rawCondition) {
    // Environment Canada: the likelihood is already in the condition above;
    // no guessed "snow at times" / "light rain" lines.
  } else {
    if (maxRainChance >= 45 && totalRain <= 0.05 && totalSnow <= 0.02) {
      parts.push(`${Math.round(maxRainChance)} percent chance of precipitation.`);
    }
    if (totalRain > 0.05) {
      parts.push(totalRain >= 3 ? "Rain at times." : "Light rain or a few showers.");
    }
    if (totalSnow > 0.02) {
      parts.push(totalSnow >= 2 ? "Snow at times." : "Light snow or flurries.");
    }
  }
  if (maxWind >= (unit === "F" ? 22 : 35) || maxGust >= (unit === "F" ? 34 : 55)) {
    parts.push("Windy.");
  } else if (maxWind >= (unit === "F" ? 11 : 18)) {
    parts.push("A light breeze.");
  }

  return parts.join(" ");
}

function buildSmartHourlyBlocks(items, tz = "UTC") {
  if (!items.length) return [];
  const blocks = [];
  let current = {
    key: classifyHourlyBucket(items[0], tz),
    start: items[0].time,
    end: items[0].time,
    items: [items[0]]
  };

  for (let i = 1; i < items.length; i++) {
    const key = classifyHourlyBucket(items[i], tz);
    if (key === current.key) {
      current.end = items[i].time;
      current.items.push(items[i]);
    } else {
      blocks.push(current);
      current = {
        key,
        start: items[i].time,
        end: items[i].time,
        items: [items[i]]
      };
    }
  }

  blocks.push(current);
  return blocks;
}

function stripXmlTags(text) {
  return String(text || "")
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, "$1")
    .replace(/<[^>]+>/g, " ")
    .replace(/&amp;/g, "&")
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/\s+/g, " ")
    .trim();
}

function firstMatch(text, regex) {
  const match = String(text || "").match(regex);
  return match ? stripXmlTags(match[1]) : "";
}

function summarizeAlertText(text, maxLength = 260) {
  const clean = stripXmlTags(text);
  if (!clean) return "";
  if (clean.length <= maxLength) return clean;
  const shortened = clean.slice(0, maxLength);
  const cut = shortened.lastIndexOf(". ");
  return cut > 80 ? shortened.slice(0, cut + 1).trim() : `${shortened.trim()}...`;
}

async function fetchCanadianAlert(location) {
  if (!location || location.country !== "CA" || !location.alertFeedUrl) return null;
  const cacheKey = location.alertFeedUrl;
  const cached = canadaAlertCache.get(cacheKey);
  const now = Date.now();
  if (cached && now - cached.timestamp < ALERT_CACHE_MS) return cached.value;

  try {
    const response = await axios.get(location.alertFeedUrl, {
      timeout: EC_ALERT_TIMEOUT_MS,
      headers: { "User-Agent": "weather-line-canada/1.0" }
    });
    const xml = String(response.data || "");
    const items = xml.match(/<item\b[\s\S]*?<\/item>/gi) || [];
    let alertValue = null;

    if (items.length > 0) {
      const firstItem = items[0];
      const title = firstMatch(firstItem, /<title[^>]*>([\s\S]*?)<\/title>/i);
      const description = firstMatch(firstItem, /<description[^>]*>([\s\S]*?)<\/description>/i);
      const combined = `${title} ${description}`.toLowerCase();
      const noAlert =
        combined.includes("no watches or warnings in effect") ||
        combined.includes("no alerts in effect") ||
        combined.includes("no warning or watch in effect");
      if (!noAlert) {
        alertValue = {
          title: summarizeAlertText(title, 120),
          description: summarizeAlertText(description, 260)
        };
      }
    }

    canadaAlertCache.set(cacheKey, { value: alertValue, timestamp: now });
    return alertValue;
  } catch (error) {
    console.error("Canada alert fetch failed:", error.message);
    return null;
  }
}

function buildCanadianAlertSpeech(location, alert) {
  if (!location || !alert) return "";
  const parts = [`Environment Canada alert for ${placeLabel(location)}.`];
  if (alert.title) parts.push(alert.title);
  if (alert.description) parts.push(alert.description);
  return parts.join(" ");
}

function cacheGet(map, key, ttl) {
  const hit = map.get(key);
  if (!hit) return null;
  if (Date.now() - hit.timestamp > ttl) {
    map.delete(key);
    return null;
  }
  return hit.value;
}

function cacheSet(map, key, value) {
  map.set(key, { timestamp: Date.now(), value });
  return value;
}

function safeArray(value) {
  return Array.isArray(value) ? value : [];
}

function safeNumber(value) {
  if (value === null || value === undefined || value === "") return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function formatDateToLocalIso(date, timezone) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: timezone || "America/Toronto",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false
  }).formatToParts(date);

  const get = (type) => parts.find((p) => p.type === type)?.value;
  return `${get("year")}-${get("month")}-${get("day")}T${get("hour")}:${get("minute")}`;
}

function formatEcLocalIso(raw, timezone = "America/Toronto") {
  const text = String(raw || "").trim();
  if (!text) return "";

  if (/[zZ]$|[+\-]\d{2}:\d{2}$/.test(text)) {
    const parsed = new Date(text);
    if (!Number.isNaN(parsed.getTime())) {
      return formatDateToLocalIso(parsed, timezone);
    }
  }

  const normalized = text.replace(" ", "T");
  return normalized.length >= 16 ? normalized.slice(0, 16) : normalized;
}

function buildEcBbox(lat, lon, km = 60) {
  const latDelta = km / 111;
  const lonDelta = km / (111 * Math.cos((Number(lat) * Math.PI) / 180));
  return [lon - lonDelta, lat - latDelta, lon + lonDelta, lat + latDelta].join(",");
}

function haversineKm(lat1, lon1, lat2, lon2) {
  const toRad = (n) => (Number(n) * Math.PI) / 180;
  const R = 6371;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return R * c;
}

async function ecApiGet(url, params = {}) {
  const started = Date.now();
  let lastError;

  // One retry: a slow EC answer is usually fast on the second try.
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      const response = await axios.get(url, {
        params,
        timeout: EC_API_TIMEOUT_MS,
        headers: {
          "User-Agent": "weather-line-ec/3.0",
          Accept: "application/json"
        }
      });
      console.log("EC API OK", url, "attempt=", attempt, "ms=", Date.now() - started);
      return response.data;
    } catch (error) {
      lastError = error;
      console.error("EC API attempt failed", url, "attempt=", attempt, error.message);
    }
  }

  throw lastError;
}

async function findNearestEcCityPagePoint(location) {
  const bbox = buildEcBbox(location.latitude, location.longitude, 120);
  const data = await ecApiGet(
    "https://api.weather.gc.ca/collections/citypageweather-realtime/items",
    { f: "json", lang: "en", bbox, limit: 250 }
  );

  const features = safeArray(data?.features)
    .map((f) => {
      const coords = safeArray(f?.geometry?.coordinates);
      const lon = Number(coords[0]);
      const lat = Number(coords[1]);
      return {
        feature: f,
        distanceKm: haversineKm(location.latitude, location.longitude, lat, lon)
      };
    })
    .sort((a, b) => a.distanceKm - b.distanceKm);

  if (!features.length) throw new Error(`No Environment Canada city page point found for ${placeLabel(location)}`);
  const chosen = features[0].feature;
  return { id: String(chosen.id || ""), distanceKm: features[0].distanceKm };
}

// ---------------------------------------------------------------------------
// Environment Canada source switch.
// EC_SOURCE=datamart (default): read the city page XML file from
//   https://dd.weather.gc.ca (EC's file server, same bulletin, ~0.1 s).
// EC_SOURCE=api: the old way, https://api.weather.gc.ca (slow since Dec 2026).
// To go back to the old way, set EC_SOURCE=api in Render > Environment.
// ---------------------------------------------------------------------------
const EC_SOURCE = String(process.env.EC_SOURCE || "datamart").trim().toLowerCase();
const EC_DATAMART_BASE = "https://dd.weather.gc.ca";
const EC_DATAMART_TIMEOUT_MS = Number(process.env.EC_DATAMART_TIMEOUT_MS || 10000);

// Datamart station code for each Canada preset (nearest EC city page).
const EC_DATAMART_SITES = {
  montreal: { province: "QC", site: "s0000635" },    // Montréal
  tosh: { province: "QC", site: "s0000604" },        // Boisbriand
  laurentians: { province: "QC", site: "s0000214" }  // Sainte-Agathe-des-Monts
};

async function datamartGetText(url) {
  const response = await axios.get(url, {
    timeout: EC_DATAMART_TIMEOUT_MS,
    responseType: "text",
    headers: { "User-Agent": "weather-line-ec/3.0" }
  });
  return String(response.data || "");
}

// Newest city page file for a site: look in this UTC hour's folder, then up to
// 3 hours back (crossing midnight into yesterday's dated folder if needed).
async function findLatestDatamartCityPageUrl(province, site) {
  const now = new Date();
  for (let back = 0; back <= 3; back++) {
    const t = new Date(now.getTime() - back * 3600 * 1000);
    const ymd = t.toISOString().slice(0, 10).replace(/-/g, "");
    const hh = String(t.getUTCHours()).padStart(2, "0");
    const folder = `${EC_DATAMART_BASE}/${ymd}/WXO-DD/citypage_weather/${province}/${hh}/`;

    let listing;
    try {
      listing = await datamartGetText(folder);
    } catch (error) {
      if (error.response && error.response.status === 404) continue;
      throw error;
    }

    const re = new RegExp(`href="([^"]*_${site}_en\\.xml)"`, "g");
    const files = [...listing.matchAll(re)].map((m) => m[1]).sort();
    if (files.length) return folder + files[files.length - 1];
  }
  throw new Error(`No Environment Canada city page file found for ${site} in the last 4 hours`);
}

function ecXmlTimestampToIso(raw) {
  const s = String(raw || "").trim();
  if (!/^\d{12,14}$/.test(s)) return "";
  const sec = s.length >= 14 ? s.slice(12, 14) : "00";
  return `${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}T${s.slice(8, 10)}:${s.slice(10, 12)}:${sec}Z`;
}

// Turns EC's city page XML into the same shape the API returns
// ({ properties: { currentConditions, forecastGroup, hourlyForecastGroup } }),
// so every speech function downstream works exactly as before.
function ecXmlToApiItem(xml) {
  const cheerio = require("cheerio");
  const $ = cheerio.load(xml, { xmlMode: true });
  const en = (v) => ({ en: v, fr: v });
  const num = (text) => {
    const s = String(text ?? "").trim();
    if (s === "") return undefined;
    const n = Number(s);
    return Number.isFinite(n) ? n : undefined;
  };
  const valueObj = (el) => {
    const n = num($(el).first().text());
    return n === undefined ? undefined : { value: en(n) };
  };
  const utcStamp = (scope, name) =>
    ecXmlTimestampToIso(scope.children(`dateTime[name="${name}"][zone="UTC"]`).first().children("timeStamp").text());

  const cc = $("siteData > currentConditions").first();
  const currentConditions = {};
  if (cc.length) {
    const ts = utcStamp(cc, "observation");
    if (ts) currentConditions.timestamp = en(ts);
    const station = cc.children("station").first();
    if (station.text().trim()) currentConditions.station = { code: en(station.attr("code") || ""), value: en(station.text().trim()) };
    const condition = cc.children("condition").first().text().trim();
    if (condition) currentConditions.condition = en(condition);
    for (const tag of ["temperature", "windChill", "humidex"]) {
      const v = valueObj(cc.children(tag));
      if (v) currentConditions[tag] = v;
    }
    const w = cc.children("wind").first();
    if (w.length) {
      const wind = {};
      const speed = valueObj(w.children("speed"));
      const gust = valueObj(w.children("gust"));
      const bearing = valueObj(w.children("bearing"));
      const dir = w.children("direction").first().text().trim();
      if (speed) wind.speed = speed;
      if (gust) wind.gust = gust;
      if (bearing) wind.bearing = bearing;
      if (dir) wind.direction = { value: en(dir) };
      currentConditions.wind = wind;
    }
  }

  const fg = $("siteData > forecastGroup").first();
  const forecastGroup = { forecasts: [] };
  const fgTs = utcStamp(fg, "forecastIssue");
  if (fgTs) forecastGroup.timestamp = en(fgTs);
  fg.children("forecast").each((_, el) => {
    const f = $(el);
    const text = (sel) => f.find(sel).first().text().trim();
    const period = f.children("period").first();
    const out = {
      period: { textForecastName: en(period.attr("textForecastName") || ""), value: en(period.text().trim()) },
      textSummary: en(f.children("textSummary").first().text().trim()),
      abbreviatedForecast: { textSummary: en(text("abbreviatedForecast > textSummary")) },
      temperatures: {
        textSummary: en(text("temperatures > textSummary")),
        temperature: f.find("temperatures > temperature").map((__, t) => ({
          class: en($(t).attr("class") || ""),
          value: en(num($(t).text()))
        })).get()
      },
      winds: { textSummary: en(text("winds > textSummary")) }
    };
    const precip = text("precipitation > textSummary");
    if (precip) out.precipitation = { textSummary: en(precip) };
    const uv = text("uv > textSummary");
    if (uv) out.uv = { textSummary: en(uv) };
    forecastGroup.forecasts.push(out);
  });

  const hourlyForecasts = [];
  $("siteData > hourlyForecastGroup > hourlyForecast").each((_, el) => {
    const h = $(el);
    const row = { timestamp: ecXmlTimestampToIso(h.attr("dateTimeUTC")) };
    const condition = h.children("condition").first().text().trim();
    if (condition) row.condition = en(condition);
    const temp = valueObj(h.children("temperature"));
    if (temp) row.temperature = temp;
    const lop = valueObj(h.children("lop"));
    if (lop) row.lop = lop;
    // Hourly wind and UV are left out on purpose: the API rows never gave the
    // speech hourly wind (always 0), so adding them could change what callers hear.
    hourlyForecasts.push(row);
  });

  return {
    type: "Feature",
    properties: {
      currentConditions,
      forecastGroup,
      hourlyForecastGroup: { hourlyForecasts }
    }
  };
}

async function fetchEnvironmentCanadaCityPageFromDatamart(location) {
  const entry = EC_DATAMART_SITES[location.id];
  if (!entry) return null; // unknown location: caller falls back to the API
  const started = Date.now();
  const url = await findLatestDatamartCityPageUrl(entry.province, entry.site);
  const xml = await datamartGetText(url);
  const item = ecXmlToApiItem(xml);
  console.log("EC DATAMART OK", url, "ms=", Date.now() - started);
  return item;
}

async function fetchEnvironmentCanadaCityPage(location) {
  if (!location || location.country !== "CA") return null;

  const cacheKey = `ec-citypage:${location.ecCityPageId || cacheKeyForLocation(location)}`;
  const cached = cacheGet(ecCityPageCache, cacheKey, EC_CITYPAGE_CACHE_MS);
  if (cached) return cached;

  if (EC_SOURCE !== "api") {
    const fromDatamart = await fetchEnvironmentCanadaCityPageFromDatamart(location);
    if (fromDatamart) return cacheSet(ecCityPageCache, cacheKey, fromDatamart);
  }

  let pointId = location.ecCityPageId || "";

  if (!pointId) {
    const nearest = await findNearestEcCityPagePoint(location);
    pointId = nearest.id;
    location.ecCityPageId = pointId;
    console.log("Resolved EC city page point:", location.label, "=>", pointId, "distanceKm=", nearest.distanceKm);
  }

  const item = await ecApiGet(
    `https://api.weather.gc.ca/collections/citypageweather-realtime/items/${encodeURIComponent(pointId)}`,
    { f: "json", lang: "en" }
  );

  return cacheSet(ecCityPageCache, cacheKey, item);
}

function mapEcConditionToCode(text) {
  const s = String(text || "").toLowerCase();
  if (!s) return 2;
  if (/thunder/.test(s)) return 95;
  if (/freezing rain/.test(s)) return 66;
  if (/ice pellets/.test(s)) return 77;
  if (/snow showers/.test(s)) return 85;
  if (/snow|flurr|blowing snow/.test(s)) return 73;
  if (/showers/.test(s)) return 81;
  if (/drizzle/.test(s)) return 53;
  if (/rain/.test(s)) return 63;
  if (/fog/.test(s)) return 45;
  if (/mostly sunny|mostly clear/.test(s)) return 1;
  if (/partly cloudy|mix of sun and cloud/.test(s)) return 2;
  if (/cloudy|overcast|mainly cloudy|mostly cloudy/.test(s)) return 3;
  if (/clear|sunny/.test(s)) return 0;
  return 2;
}

function formatIssuedTime(rawTimestamp, timezone) {
  const text = String(rawTimestamp || "").trim();
  if (!text) return "";
  const parsed = new Date(text);
  if (!Number.isNaN(parsed.getTime())) {
    return parsed.toLocaleTimeString("en-US", {
      hour: "numeric",
      minute: "2-digit",
      hour12: true,
      timeZone: timezone || "America/Toronto"
    });
  }
  const iso = formatEcLocalIso(text, timezone || "America/Toronto");
  if (iso) return formatLocalIsoTimeLabel(iso);
  return text;
}

function ecIssuedSpeechLine(label, rawTimestamp, timezone) {
  const text = String(rawTimestamp || "").trim();
  if (!text) return `${label}.`;
  return `${label} at ${formatIssuedTime(text, timezone)} on ${issuedMonthDayLabel(text, timezone)}.`;
}

function normalizeEcCurrent(cityItem) {
  const cc = cityItem?.properties?.currentConditions || {};
  const condition = cc?.condition?.en || "";
  return {
    issuedAt: cc?.timestamp?.en || "",
    stationName: cc?.station?.value?.en || cc?.station?.value || "",
    condition,
    temperatureC: safeNumber(cc?.temperature?.value?.en ?? cc?.temperature?.value),
    windChillC: safeNumber(cc?.windChill?.value?.en ?? cc?.windChill?.value),
    humidexC: safeNumber(cc?.humidex?.value?.en ?? cc?.humidex?.value),
    windSpeedKmh: safeNumber(cc?.wind?.speed?.value?.en ?? cc?.wind?.speed?.value),
    windGustKmh: safeNumber(cc?.wind?.gust?.value?.en ?? cc?.wind?.gust?.value),
    windDirectionText: cc?.wind?.direction?.value?.en || cc?.wind?.direction?.en || cc?.wind?.direction?.value || "",
    windBearing: safeNumber(cc?.wind?.bearing?.value?.en ?? cc?.wind?.bearing?.value),
    weatherCode: mapEcConditionToCode(condition)
  };
}

function normalizeEcHourly(cityItem, timezone = "America/Toronto") {
  const rows = safeArray(cityItem?.properties?.hourlyForecastGroup?.hourlyForecasts);
  return rows
    .map((row) => {
      const condition = String(row?.condition?.en || row?.condition || "").toLowerCase();
      const windPeriod = safeArray(row?.winds?.periods)?.[0] || null;
      const temp = safeNumber(row?.temperature?.value?.en ?? row?.temperature?.value);
      const lop = safeNumber(row?.lop?.value?.en ?? row?.lop?.value) || 0;
      const uv = safeNumber(row?.uv?.index?.value?.en ?? row?.uv?.index?.value) || 0;
      const windSpeed = safeNumber(windPeriod?.speed?.value?.en ?? windPeriod?.speed?.value) || 0;
      const windGust = safeNumber(windPeriod?.gust?.value?.en ?? windPeriod?.gust?.value) || windSpeed;
      const windBearing = safeNumber(windPeriod?.bearing?.value?.en ?? windPeriod?.bearing?.value) || 0;

      return {
        rawTime: String(row?.timestamp || "").trim(),
        time: formatEcLocalIso(row?.timestamp || "", timezone),
        temperature_2m: temp,
        apparent_temperature: temp,
        precipitation_probability: lop,
        rain: /rain|drizzle|showers|thunder/.test(condition) && !/snow|flurr/.test(condition) ? (lop >= 60 ? 1 : 0) : 0,
        showers: /showers/.test(condition) ? (lop >= 60 ? 1 : 0) : 0,
        snowfall: /snow|flurr|ice pellets|blowing snow/.test(condition) ? (lop >= 60 ? 1 : 0) : 0,
        cloud_cover: /clear/.test(condition) ? 5 : /sun|few clouds/.test(condition) ? 20 : /partly/.test(condition) ? 45 : /mainly cloudy|mostly cloudy/.test(condition) ? 70 : 90,
        wind_speed_10m: windSpeed,
        wind_gusts_10m: windGust,
        wind_direction_10m: windBearing,
        uv_index: uv,
        weather_code: mapEcConditionToCode(condition),
        condition
      };
    })
    .filter((x) => x.time && Number.isFinite(Number(x.temperature_2m)));
}

function normalizeEcForecastPeriods(ecItem) {
  const issueTime = ecItem?.properties?.forecastGroup?.timestamp?.en || "";
  const periods = safeArray(ecItem?.properties?.forecastGroup?.forecasts);

  return {
    issuedAt: issueTime,
    periods: periods.map((p, index) => ({
      index,
      periodName: p?.period?.textForecastName?.en || p?.period?.name?.en || p?.title?.en || `Period ${index + 1}`,
      abbreviatedSummary: p?.abbreviatedForecast?.textSummary?.en || "",
      fullSummary: p?.textSummary?.en || p?.abbreviatedForecast?.textSummary?.en || "",
      summary:
        p?.textSummary?.en ||
        p?.abbreviatedForecast?.textSummary?.en ||
        p?.precipitation?.textSummary?.en ||
        "",
      pop:
        safeNumber(p?.abbreviatedForecast?.pop?.value) ??
        safeNumber(p?.pop?.value) ??
        null,
      temperature:
        safeNumber(p?.temperatures?.temperature?.textSummary?.value) ??
        safeNumber(p?.temperatures?.temperature?.value) ??
        safeNumber(p?.temperature?.value) ??
        null,
      windText: p?.winds?.textSummary?.en || p?.wind?.textSummary?.en || "",
      uvText: p?.uv?.textSummary?.en || "",
      tempText: p?.temperatures?.textSummary?.en || ""
    }))
  };
}

async function nwsApiGet(url) {
  const response = await axios.get(url, {
    timeout: OPEN_METEO_TIMEOUT_MS,
    headers: {
      "User-Agent": "weather-and-info-line/1.0 simon@levbrands.com",
      Accept: "application/geo+json, application/json"
    }
  });
  return response.data;
}

function nwsMetersPerSecondToKmh(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  return n * 3.6;
}

function nwsFahrenheitToCelsius(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  return ((n - 32) * 5) / 9;
}

function nwsTemperatureToC(value, unitCode) {
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  const code = String(unitCode || "").toLowerCase();
  if (code.includes("degf")) return nwsFahrenheitToCelsius(n);
  return n;
}

function parseNwsWindMphText(text) {
  const nums = String(text || "")
    .match(/\d+(?:\.\d+)?/g)
    ?.map(Number)
    .filter(Number.isFinite) || [];
  if (!nums.length) return null;
  return Math.max(...nums);
}

function formatNwsWindText(text, unit = "C") {
  const raw = String(text || "").trim();
  if (!raw) return "";
  if (unit === "F") return raw.toLowerCase().replace(/mph/gi, "miles per hour");

  const mph = parseNwsWindMphText(raw);
  if (mph === null) return raw.toLowerCase().replace(/mph/gi, "miles per hour");

  const kmh = Math.round(mph * 1.60934);
  const direction = raw.replace(/\b\d+(?:\.\d+)?(?:\s*to\s*\d+(?:\.\d+)?)?\s*mph\b/i, "").trim();
  return `${direction ? direction.toLowerCase() + " " : ""}${kmh} kilometres per hour`;
}

async function fetchNwsForecast(location) {
  const point = await nwsApiGet(
    `https://api.weather.gov/points/${Number(location.latitude).toFixed(4)},${Number(location.longitude).toFixed(4)}`
  );

  const props = point?.properties || {};
  if (!props.forecast || !props.forecastHourly) {
    throw new Error("National Weather Service point lookup returned incomplete forecast links");
  }

  const [forecast, hourly, stations] = await Promise.all([
    nwsApiGet(props.forecast),
    nwsApiGet(props.forecastHourly),
    props.observationStations ? nwsApiGet(props.observationStations) : Promise.resolve(null)
  ]);

  let current = null;
  const stationUrl = stations?.features?.[0]?.id;
  if (stationUrl) {
    try {
      current = await nwsApiGet(`${stationUrl}/observations/latest`);
    } catch (error) {
      console.error("NWS current observation failed:", error.message);
    }
  }

  return {
    source: "nws",
    point,
    forecast,
    hourly,
    current
  };
}

function nwsIssuedSpeechLine(label, rawTimestamp, timezone) {
  const text = String(rawTimestamp || "").trim();
  if (!text) return `${label}.`;
  return `${label} at ${formatIssuedTime(text, timezone)} on ${issuedMonthDayLabel(text, timezone)}.`;
}

function nwsCurrentWeatherSpeech(location, nwsData, unit = "C") {
  const props = nwsData?.current?.properties || {};
  const description = String(props.textDescription || "").trim().toLowerCase();
  const tempC = nwsTemperatureToC(props.temperature?.value, props.temperature?.unitCode);
  const windChillC = nwsTemperatureToC(props.windChill?.value, props.windChill?.unitCode);
  const heatIndexC = nwsTemperatureToC(props.heatIndex?.value, props.heatIndex?.unitCode);
  const windSpeedKmh = nwsMetersPerSecondToKmh(props.windSpeed?.value);
  const windGustKmh = nwsMetersPerSecondToKmh(props.windGust?.value);
  const windBearing = safeNumber(props.windDirection?.value);

  const parts = [
    `Current weather for ${placeLabel(location)}.`,
    nwsIssuedSpeechLine("Issued by the National Weather Service", props.timestamp, location.timezone)
  ];

  if (description) parts.push(`It is ${description}.`);
  if (Number.isFinite(tempC)) parts.push(`Temperature ${formatSignedTemp(tempC, unit)} degrees.`);

  const apparent = windChillC ?? heatIndexC;
  if (
    Number.isFinite(apparent) &&
    Number.isFinite(tempC) &&
    Math.round(tempValueForUnit(apparent, unit)) !== Math.round(tempValueForUnit(tempC, unit))
  ) {
    parts.push(`Feels like ${formatSignedTemp(apparent, unit)}.`);
  }

  if (Number.isFinite(windSpeedKmh) && windSpeedKmh > 0) {
    const speed = Math.round(speedValueForUnit(windSpeedKmh, unit));
    const direction = degreesToCompass(windBearing || 0);
    if (Number.isFinite(windGustKmh) && windGustKmh > windSpeedKmh + 5) {
      const gust = Math.round(speedValueForUnit(windGustKmh, unit));
      parts.push(`Wind ${direction} ${speed} ${speedUnitLabel(unit)}, gusting to ${gust}.`);
    } else {
      parts.push(`Wind ${direction} ${speed} ${speedUnitLabel(unit)}.`);
    }
  }

  return parts.join(" ");
}

function nwsForecastPeriods(nwsData) {
  return safeArray(nwsData?.forecast?.properties?.periods);
}

function nwsHourlyPeriods(nwsData) {
  return safeArray(nwsData?.hourly?.properties?.periods);
}

function nwsPeriodSpeech(period, unit = "C") {
  const parts = [];
  const name = String(period?.name || "").trim();
  const shortForecast = String(period?.shortForecast || "").trim();
  const tempF = safeNumber(period?.temperature);
  const tempC = tempF === null ? null : nwsFahrenheitToCelsius(tempF);
  const isNight = period?.isDaytime === false;
  const pop = safeNumber(period?.probabilityOfPrecipitation?.value);

  if (name) parts.push(`${name}.`);

  if (shortForecast) {
    parts.push(shortForecast.endsWith(".") ? shortForecast : `${shortForecast}.`);
  }

  if (Number.isFinite(tempC)) {
    parts.push(`${isNight ? "Low" : "High"} ${formatForecastTempValue(tempC, unit)}.`);
  }

  if (Number.isFinite(pop) && pop > 0) {
    parts.push(`${Math.round(pop)} percent chance of precipitation.`);
  }

  if (period?.windDirection && period?.windSpeed) {
    parts.push(`Wind ${formatNwsWindText(`${period.windDirection} ${period.windSpeed}`, unit)}.`);
  }

  return parts.join(" ");
}

function buildNwsDailyGroups(nwsData, location) {
  const periods = nwsForecastPeriods(nwsData);
  const tz = location?.timezone || "America/New_York";
  const groups = [];

  for (const period of periods) {
    const startDate = String(period?.startTime || "").slice(0, 10);
    if (!startDate) continue;

    let group = groups.find((g) => g.dateText === startDate);
    if (!group) {
      group = {
        dateText: startDate,
        label: relativeMenuDayLabel(startDate, tz),
        periods: []
      };
      groups.push(group);
    }

    group.periods.push(period);
  }

  return groups;
}

function nwsSingleForecastSpeech(location, nwsData, index, unit = "C") {
  const groups = buildNwsDailyGroups(nwsData, location);

  if (index < 0 || index >= groups.length) {
    return `That forecast day is not available for ${placeLabel(location)}.`;
  }

  const group = groups[index];
  const parts = [
    `Forecast for ${group.label}.`,
    nwsIssuedSpeechLine("Issued by the National Weather Service", nwsData?.forecast?.properties?.updated, location.timezone)
  ];

  for (const period of group.periods) {
    parts.push(nwsPeriodSpeech(period, unit));
  }

  return parts.join(" ");
}

function nwsAllForecastSpeech(location, nwsData, unit = "C") {
  const periods = nwsForecastPeriods(nwsData);
  if (!periods.length) return `I could not find forecast periods for ${placeLabel(location)}.`;

  const parts = [
    `Seven day forecast for ${placeLabel(location)}.`,
    nwsIssuedSpeechLine("Issued by the National Weather Service", nwsData?.forecast?.properties?.updated, location.timezone)
  ];

  for (const period of periods.slice(0, 14)) {
    parts.push(nwsPeriodSpeech(period, unit));
  }

  return parts.join(" ");
}

function nwsHourlySpeech(location, nwsData, hours = 12, unit = "C") {
  const periods = nwsHourlyPeriods(nwsData).slice(0, hours);

  if (!periods.length) {
    return `I could not find hourly forecast data for ${placeLabel(location)}.`;
  }

  const parts = [
    nwsIssuedSpeechLine("Issued by the National Weather Service", nwsData?.hourly?.properties?.updated || nwsData?.forecast?.properties?.updated, location.timezone),
    `Here is the next ${periods.length} hour forecast for ${placeLabel(location)}.`
  ];

  for (const period of periods) {
    const tempF = safeNumber(period?.temperature);
    const tempC = tempF === null ? null : nwsFahrenheitToCelsius(tempF);
    const time = formatIssuedTime(period?.startTime, location.timezone);
    const condition = String(period?.shortForecast || "").trim().toLowerCase();
    const lineParts = [`${time}, ${condition || "forecast unavailable"}.`];

    if (Number.isFinite(tempC)) lineParts.push(`Around ${Math.round(tempValueForUnit(tempC, unit))} degrees.`);
    if (period?.windDirection && period?.windSpeed) {
      lineParts.push(`Wind ${formatNwsWindText(`${period.windDirection} ${period.windSpeed}`, unit)}.`);
    }

    parts.push(lineParts.join(" "));
  }

  return parts.join(" ");
}

async function fetchOpenMeteoForecast(location) {
  const params = {
    latitude: Number(location.latitude),
    longitude: Number(location.longitude),
    apikey: process.env.OPEN_METEO_API_KEY,
    current: ["temperature_2m", "apparent_temperature", "rain", "showers", "snowfall", "cloud_cover", "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m", "weather_code"].join(","),
    hourly: ["temperature_2m", "apparent_temperature", "precipitation_probability", "rain", "showers", "snowfall", "cloud_cover", "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m", "uv_index", "weather_code"].join(","),
    daily: ["weather_code", "temperature_2m_max", "temperature_2m_min", "precipitation_probability_max", "rain_sum", "showers_sum", "snowfall_sum", "wind_speed_10m_max", "wind_gusts_10m_max", "uv_index_max"].join(","),
    timezone: location.timezone || "America/Toronto",
    forecast_days: 7,
    temperature_unit: "celsius",
    wind_speed_unit: "kmh",
    precipitation_unit: "mm"
  };

  const response = await axios.get("https://customer-api.open-meteo.com/v1/forecast", {
    params,
    timeout: OPEN_METEO_TIMEOUT_MS
  });

  const data = response.data;
  if (!data || !data.current || !data.hourly || !data.daily) {
    throw new Error("Open-Meteo returned incomplete forecast data");
  }

  if (!data.hourly.weather_code && data.hourly.weathercode) data.hourly.weather_code = data.hourly.weathercode;
  if (!data.daily.weather_code && data.daily.weathercode) data.daily.weather_code = data.daily.weathercode;

  data.source = "open-meteo";
  return data;
}

async function fetchEnvironmentCanadaData(location) {
  const started = Date.now();
  console.log("EC fetch start:", location.label);

  const item = await fetchEnvironmentCanadaCityPage(location);

  const result = {
    source: "environment-canada-citypage",
    item,
    current: normalizeEcCurrent(item),
    hourly: normalizeEcHourly(item, location.timezone || "America/Toronto"),
    forecastPeriods: normalizeEcForecastPeriods(item)
  };

  console.log("EC fetch done:", location.label, "ms=", Date.now() - started);
  return result;
}

function ecCurrentWeatherSpeech(location, ecData, unit = "C") {
  const c = ecData.current;
  const parts = [
    `Current weather for ${placeLabel(location)}.`,
    ecIssuedSpeechLine("Issued by Environment Canada", c.issuedAt, location.timezone)
  ];

  if (c.condition) parts.push(`It is ${String(c.condition).toLowerCase()}.`);
  if (Number.isFinite(c.temperatureC)) parts.push(`Temperature ${formatSignedTemp(c.temperatureC, unit)} degrees.`);

  if (Number.isFinite(c.windSpeedKmh) && c.windSpeedKmh > 0) {
    const speed = Math.round(speedValueForUnit(c.windSpeedKmh, unit));
    const dir = c.windDirectionText ? compassLettersToWords(c.windDirectionText) : degreesToCompass(c.windBearing || 0);
    if (Number.isFinite(c.windGustKmh) && c.windGustKmh > c.windSpeedKmh + 5) {
      const gust = Math.round(speedValueForUnit(c.windGustKmh, unit));
      parts.push(`Wind ${dir} ${speed} ${speedUnitLabel(unit)}, gusting to ${gust}.`);
    } else {
      parts.push(`Wind ${dir} ${speed} ${speedUnitLabel(unit)}.`);
    }
  }

  return parts.join(" ");
}

function chooseBestEcSummary(period) {
  const full = String(period.fullSummary || "").trim();
  const short = String(period.abbreviatedSummary || "").trim();
  if (full && full.length >= short.length) return full;
  return full || short || "";
}

function periodShouldGetExtraDetail(period) {
  const name = String(period.periodName || "").toLowerCase();
  return /tonight|today/.test(name) || period.index <= 2;
}

function classifyPrecipTypeFromHourlyRow(row) {
  const condition = String(row.condition || "").toLowerCase();
  const snowSignal = Number(row.snowfall || 0) > 0 || /snow|flurr|ice pellets|blowing snow/.test(condition);
  const rainSignal = Number(row.rain || 0) > 0 || Number(row.showers || 0) > 0 || /rain|drizzle|showers|thunder/.test(condition);

  if (snowSignal && rainSignal) return "mixed precipitation";
  if (snowSignal) return "snow";
  if (rainSignal) return /showers/.test(condition) ? "showers" : "rain";
  if (Number(row.precipitation_probability || 0) >= 40) {
    if (/snow|flurr/.test(condition)) return "snow";
    if (/rain|drizzle|showers|thunder/.test(condition)) return "rain";
  }
  return "";
}

function hasHourlyPrecip(row) {
  return !!classifyPrecipTypeFromHourlyRow(row);
}

function capitalizeFirst(text) {
  const value = String(text || "").trim();
  if (!value) return "";
  return value.charAt(0).toUpperCase() + value.slice(1);
}

function dominantPrecipType(rows) {
  const typeCounts = new Map();

  for (const row of rows) {
    const type = classifyPrecipTypeFromHourlyRow(row);
    if (!type) continue;
    typeCounts.set(type, (typeCounts.get(type) || 0) + 1);
  }

  return [...typeCounts.entries()].sort((a, b) => b[1] - a[1])[0]?.[0] || "precipitation";
}

function buildHourlyPrecipRuns(hourlyRows) {
  const rows = safeArray(hourlyRows)
    .filter((row) => row?.time)
    .slice()
    .sort((a, b) => String(a.time).localeCompare(String(b.time)));

  const runs = [];
  let current = null;

  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    const isPrecip = hasHourlyPrecip(row);

    if (!isPrecip) {
      if (current) {
        current.endIndex = i - 1;
        current.endTime = addHoursToLocalIso(rows[i - 1].time, 1);
        current.hasKnownStop = true;
        runs.push(current);
        current = null;
      }
      continue;
    }

    if (!current) {
      const previousRow = rows[i - 1] || null;

      current = {
        startIndex: i,
        startTime: row.time,
        rows: [],
        hasKnownStart: !!previousRow && !hasHourlyPrecip(previousRow),
        hasKnownStop: false,
        endIndex: i,
        endTime: addHoursToLocalIso(row.time, 1)
      };
    }

    current.rows.push(row);
    current.endIndex = i;
    current.endTime = addHoursToLocalIso(row.time, 1);
  }

  if (current) {
    current.hasKnownStop = false;
    runs.push(current);
  }

  for (const run of runs) {
    run.type = dominantPrecipType(run.rows);
  }

  return runs;
}

function runOverlapsWindow(run, window) {
  return run.startTime < window.end && run.endTime > window.start;
}

function buildPeriodWindowFromIndex(period, location) {
  const nowLocal = getCurrentLocalDateParts(location.timezone || "America/Toronto");
  const today = nowLocal.date;
  const tomorrow = addDaysToDateText(today, 1);
  const dayAfter = addDaysToDateText(today, 2);
  const name = String(period.periodName || "").toLowerCase();

  const nowIso = `${today}T${String(nowLocal.hour).padStart(2, "0")}:${String(nowLocal.minute).padStart(2, "0")}`;

  /*
    Important:
    Environment Canada can still show the first period as "Tonight" after midnight.
    Example: at 12:11 AM Wednesday, "Tonight" really means the leftover
    Tuesday-night period ending Wednesday morning, not Wednesday night into Thursday.
  */
  if (period.index === 0 && /tonight/.test(name)) {
    if (nowLocal.hour < 6) {
      return {
        start: nowIso,
        end: `${today}T06:00`
      };
    }

    if (nowLocal.hour < 18) {
      return {
        start: `${today}T18:00`,
        end: `${tomorrow}T06:00`
      };
    }

    return {
      start: nowIso,
      end: `${tomorrow}T06:00`
    };
  }

  if (period.index === 0 && /today/.test(name)) {
    return {
      start: nowIso,
      end: `${today}T18:00`
    };
  }

  /*
    If the first EC period is "Tonight" and we are after midnight but before 6 AM,
    then period index 1 is today's daytime forecast, not tomorrow.
  */
  if (period.index === 1 && !/night|tonight/.test(name)) {
    if (nowLocal.hour < 6) {
      return {
        start: `${today}T06:00`,
        end: `${today}T18:00`
      };
    }

    return {
      start: `${tomorrow}T06:00`,
      end: `${tomorrow}T18:00`
    };
  }

  /*
    Same correction for the next night period.
    After midnight with old "Tonight" still present:
    index 2 is tonight, meaning today 6 PM to tomorrow 6 AM.
  */
  if (period.index === 2 && /night|tonight/.test(name)) {
    if (nowLocal.hour < 6) {
      return {
        start: `${today}T18:00`,
        end: `${tomorrow}T06:00`
      };
    }

    return {
      start: `${tomorrow}T18:00`,
      end: `${dayAfter}T06:00`
    };
  }

  return null;
}

function inferTimingFromHourlyForPeriod(location, ecData, period) {
  const window = buildPeriodWindowFromIndex(period, location);
  if (!window) return "";

  const hourlyRows = safeArray(ecData.hourly)
    .filter((row) => row?.time)
    .slice()
    .sort((a, b) => String(a.time).localeCompare(String(b.time)));

  if (!hourlyRows.length) return "";

  const runs = buildHourlyPrecipRuns(hourlyRows).filter((run) => runOverlapsWindow(run, window));
  if (!runs.length) return "";

  const parts = [];

  for (const run of runs) {
    const type = capitalizeFirst(run.type);

    const startIsInsideThisPeriod = run.startTime >= window.start && run.startTime < window.end;
    const stopIsInsideThisPeriod = run.endTime > window.start && run.endTime <= window.end;

    const canSayStart = run.hasKnownStart && startIsInsideThisPeriod;
    const canSayStop = run.hasKnownStop && stopIsInsideThisPeriod;

    if (canSayStart && canSayStop) {
      parts.push(
        `${type} likely starting around ${formatLocalIsoTimeLabel(run.startTime)} and easing off near ${formatLocalIsoTimeLabel(run.endTime)}.`
      );
    } else if (canSayStart) {
      parts.push(
        `${type} likely starting around ${formatLocalIsoTimeLabel(run.startTime)}.`
      );
    } else if (canSayStop) {
      parts.push(
        `${type} likely easing off near ${formatLocalIsoTimeLabel(run.endTime)}.`
      );
    }
  }

  return parts.join(" ");
}

function summaryAlreadyHasPrecipTiming(summary, timing) {
  const summaryText = String(summary || "").toLowerCase();
  const timingText = String(timing || "").toLowerCase();

  if (!summaryText || !timingText) return false;

  const timingIsAboutStart =
    timingText.includes("starting around") ||
    timingText.includes("beginning around");

  const timingIsAboutStop =
    timingText.includes("easing off near") ||
    timingText.includes("ending near") ||
    timingText.includes("stopping near");

  const summaryHasStartTiming =
    summaryText.includes("beginning near") ||
    summaryText.includes("beginning around") ||
    summaryText.includes("starting near") ||
    summaryText.includes("starting around") ||
    summaryText.includes("developing near") ||
    summaryText.includes("developing around");

  const summaryHasStopTiming =
    summaryText.includes("ending near") ||
    summaryText.includes("ending around") ||
    summaryText.includes("stopping near") ||
    summaryText.includes("stopping around") ||
    summaryText.includes("easing off near") ||
    summaryText.includes("easing off around");

  if (timingIsAboutStart && summaryHasStartTiming) return true;
  if (timingIsAboutStop && summaryHasStopTiming) return true;

  return false;
}

function ecPeriodSpeech(location, ecData, period, unit = "C") {
  const parts = [];
  const summary = chooseBestEcSummary(period);
  const nearTerm = periodShouldGetExtraDetail(period);

  if (period.periodName) parts.push(`${period.periodName}.`);
  if (summary) parts.push(summary);

  const timing = nearTerm ? inferTimingFromHourlyForPeriod(location, ecData, period) : "";
  if (timing) {
    const joined = parts.join(" ");
    const joinedLower = joined.toLowerCase();
    const timingLower = timing.toLowerCase();

    if (
      !joinedLower.includes(timingLower) &&
      !summaryAlreadyHasPrecipTiming(joined, timing)
    ) {
      parts.push(timing);
    }
  }

  if (period.tempText) {
    const joined = parts.join(" ").toLowerCase();
    const tempTextLower = String(period.tempText).toLowerCase();
    if (!joined.includes(tempTextLower)) parts.push(period.tempText);
  }

  if (period.windText) {
    const joined = parts.join(" ").toLowerCase();
    const windTextLower = String(period.windText).toLowerCase();
    if (!joined.includes(windTextLower)) parts.push(period.windText);
  }

  if (period.uvText) {
    const joined = parts.join(" ").toLowerCase();
    const uvTextLower = String(period.uvText).toLowerCase();
    if (!joined.includes(uvTextLower)) parts.push(period.uvText);
  }

  if (Number.isFinite(period.temperature)) {
    const joined = ` ${parts.join(" ").toLowerCase()} `;
    const alreadyHasHighLow = joined.includes(" high ") || joined.includes(" low ");
    if (!alreadyHasHighLow) {
      parts.push(`${/night|tonight/i.test(period.periodName) ? "Low" : "High"} ${formatForecastTempValue(period.temperature, unit)}.`);
    }
  }

  if (Number.isFinite(period.pop) && period.pop > 0 && period.pop < 100) {
    const joined = parts.join(" ").toLowerCase();
    const alreadyHasPop =
      joined.includes("percent chance") ||
      joined.includes("chance of precipitation") ||
      joined.includes("chance of flurries") ||
      joined.includes("chance of showers") ||
      joined.includes("chance of rain") ||
      joined.includes("chance of snow");

    if (!alreadyHasPop) {
      parts.push(`${Math.round(period.pop)} percent chance of precipitation.`);
    }
  }

  return parts.join(" ");
}

function buildEcDailyGroups(ecData, location) {
  const periods = ecData?.forecastPeriods?.periods || [];
  const tz = location?.timezone || "America/Toronto";
  const nowLocal = getCurrentLocalDateParts(tz);

  /*
    For Environment Canada daily menus, treat the forecast day as not rolling over
    until 5 AM. This avoids changing "today/tomorrow" right after midnight while
    the overnight forecast is still the active first period.
  */
  const today = nowLocal.hour < 5
    ? addDaysToDateText(nowLocal.date, -1)
    : nowLocal.date;

  if (!periods.length) return [];

  const groups = [];
  let currentDate = today;
  let startIndex = 0;

  const firstLower = String(periods[0]?.periodName || "").trim().toLowerCase();

  if (firstLower === "tonight" && nowLocal.hour >= 5 && nowLocal.hour < 6) {
    startIndex = 1;
  }

  const usablePeriods = periods.slice(startIndex);

  for (let i = 0; i < usablePeriods.length; i++) {
    const period = usablePeriods[i];
    const lower = String(period?.periodName || "").trim().toLowerCase();
    const isNight = /night|tonight/.test(lower);

    if (isNight) {
      const lastGroup = groups[groups.length - 1];

      if (lastGroup && lastGroup.dateText === currentDate) {
        lastGroup.periods.push(period);
      } else {
        groups.push({
          dateText: currentDate,
          label: relativeMenuDayLabel(currentDate, tz),
          periods: [period]
        });
      }

      currentDate = addDaysToDateText(currentDate, 1);
      continue;
    }

    groups.push({
      dateText: currentDate,
      label: relativeMenuDayLabel(currentDate, tz),
      periods: [period]
    });
  }

  return groups;
}

function ecHourlySpeech(location, ecData, hours = 12, unit = "C") {
  const rows = ecData.hourly || [];
  const tz = location.timezone || "America/Toronto";
  const hourlyStart = getHourlyForecastStartLocalIso(tz);

  const hourlyStartDate = getDatePartFromLocalIso(hourlyStart);
  const hourlyStartHour = getHourFromLocalIso(hourlyStart);
  const hourlyStartMinute = getMinuteFromLocalIso(hourlyStart);

  const future = rows.filter((row) => {
    const rowTime = String(row.time || "").trim();
    if (!rowTime) return false;

    const rowDate = getDatePartFromLocalIso(rowTime);
    const rowHour = getHourFromLocalIso(rowTime);
    const rowMinute = getMinuteFromLocalIso(rowTime);

    return (
      rowDate > hourlyStartDate ||
      (rowDate === hourlyStartDate && rowHour > hourlyStartHour) ||
      (rowDate === hourlyStartDate && rowHour === hourlyStartHour && rowMinute >= hourlyStartMinute)
    );
  });

  const slice = future.slice(0, hours);

  if (!slice.length) {
    return `I could not find hourly forecast data for ${placeLabel(location)}.`;
  }

const compact = slice.map((row) => ({
  time: row.time,
  temp: row.temperature_2m,
  apparentTemp: row.apparent_temperature,
  rainChance: row.precipitation_probability,
  rain: row.rain,
  showers: row.showers,
  snow: row.snowfall,
  clouds: row.cloud_cover,
  wind: row.wind_speed_10m,
  gusts: row.wind_gusts_10m,
  direction: row.wind_direction_10m,
  code: row.weather_code,
  condition: row.condition
}));

  const blocks = buildSmartHourlyBlocks(compact, tz);
  const spoken = blocks
    .slice(0, 6)
    .map((b) => summarizeHourlyBlock(b, tz, unit))
    .join(" ");

  return [
    ecIssuedSpeechLine(
      "Issued by Environment Canada",
      ecData.forecastPeriods?.issuedAt || ecData.current?.issuedAt,
      tz
    ),
    `Here is the next ${slice.length} hour forecast for ${placeLabel(location)}.`,
    spoken
  ].join(" ");
}

function ecSingleForecastSpeech(location, ecData, index, unit = "C") {
  const groups = buildEcDailyGroups(ecData, location);
  if (index < 0 || index >= groups.length) {
    return `That forecast day is not available for ${placeLabel(location)}.`;
  }

  const group = groups[index];
  const parts = [
    `Forecast for ${group.label}.`,
    ecIssuedSpeechLine("Issued by Environment Canada", ecData.forecastPeriods?.issuedAt, location.timezone)
  ];

  for (const period of group.periods) {
    parts.push(ecPeriodSpeech(location, ecData, period, unit));
  }

  return parts.join(" ");
}

function ecAllForecastSpeech(location, ecData, unit = "C") {
  const periods = ecData.forecastPeriods?.periods || [];
  if (!periods.length) return `I could not find forecast periods for ${placeLabel(location)}.`;

  const parts = [
    `Forecast for ${placeLabel(location)}.`,
    ecIssuedSpeechLine("Issued by Environment Canada", ecData.forecastPeriods?.issuedAt, location.timezone)
  ];

  for (const period of periods) {
    parts.push(ecPeriodSpeech(location, ecData, period, unit));
  }

  return parts.join(" ");
}

function describeCurrentWeatherSentence(current, timezone) {
  const isNight = current?.time ? isNightHourFromIso(current.time, timezone) : false;
  const condition = weatherCodeToText(current.weather_code, isNight);
  if (condition === "sunny") return "It is sunny";
  if (condition === "mostly sunny") return "It is mostly sunny";
  if (condition === "a mix of sun and cloud") return "There is a mix of sun and cloud";
  if (condition === "clear") return "It is clear";
  if (condition === "mostly clear") return "It is mostly clear";
  if (condition === "partly cloudy") return "It is partly cloudy";
  if (condition === "cloudy") return "It is cloudy";
  if (condition === "foggy") return "It is foggy";
  return `It is ${condition}`;
}

function currentWeatherSpeech(location, forecast, unit = "C") {
  const c = forecast.current || {};
  const parts = [
    `Current weather for ${placeLabel(location)}.`,
    `Retrieved at ${retrievedTimeLabelNow(location.timezone)}.`,
    `${describeCurrentWeatherSentence(c, location.timezone)}.`,
    `Temperature ${formatSignedTemp(c.temperature_2m, unit)} degrees.`
  ];

  const apparent = firstNonNull([c.apparent_temperature]);
  if (apparent !== null && Math.round(tempValueForUnit(apparent, unit)) !== Math.round(tempValueForUnit(Number(c.temperature_2m || 0), unit))) {
    parts.push(`Feels like ${formatSignedTemp(apparent, unit)}.`);
  }

  const speed = Math.round(speedValueForUnit(c.wind_speed_10m, unit));
  const gusts = Math.round(speedValueForUnit(c.wind_gusts_10m, unit));
  const direction = degreesToCompass(c.wind_direction_10m);
  if (speed >= (unit === "F" ? 9 : 15)) {
    parts.push(
      gusts >= speed + (unit === "F" ? 6 : 10)
        ? `Wind ${direction} ${speed} ${speedUnitLabel(unit)}, gusting to ${gusts}.`
        : `Wind ${direction} ${speed} ${speedUnitLabel(unit)}.`
    );
  }

  return parts.join(" ");
}

function nextHoursSpeech(location, forecast, hours = 6, unit = "C") {
  const h = forecast.hourly || {};
  const tz = location.timezone || "UTC";
  const items = [];
  const nowLocal = getCurrentLocalDateParts(tz);

  for (let i = 0; i < (h.time || []).length; i++) {
    const t = String(h.time[i] || "");
    const datePart = getDatePartFromLocalIso(t);
    const hourPart = getHourFromLocalIso(t);
    const minutePart = getMinuteFromLocalIso(t);
    const isFuture =
      datePart > nowLocal.date ||
      (datePart === nowLocal.date && hourPart > nowLocal.hour) ||
      (datePart === nowLocal.date && hourPart === nowLocal.hour && minutePart >= nowLocal.minute);

    if (isFuture) {
      items.push({
        time: h.time[i],
        temp: h.temperature_2m?.[i],
        apparentTemp: h.apparent_temperature?.[i],
        rainChance: h.precipitation_probability?.[i],
        rain: h.rain?.[i],
        showers: h.showers?.[i],
        snow: h.snowfall?.[i],
        clouds: h.cloud_cover?.[i],
        wind: h.wind_speed_10m?.[i],
        gusts: h.wind_gusts_10m?.[i],
        direction: h.wind_direction_10m?.[i],
        code: h.weather_code?.[i]
      });
    }
    if (items.length >= hours) break;
  }

  if (!items.length) return `I could not find future hourly forecast data for ${placeLabel(location)}.`;

  const blocks = buildSmartHourlyBlocks(items, tz);
  const body = blocks.slice(0, 4).map((block) => summarizeHourlyBlock(block, tz, unit)).join(" ");
  return `Here is the next ${items.length} hours for ${placeLabel(location)}. ${body}`.trim();
}

function dailyForecastSpeech(location, forecast, index, unit = "C") {
  const d = forecast.daily || {};
  if (index < 0 || index >= (d.time || []).length) return `That forecast day is not available for ${placeLabel(location)}.`;

  const dateText = fullDateLabel(d.time[index], location.timezone);
  const high = d.temperature_2m_max?.[index];
  const low = d.temperature_2m_min?.[index];
  const code = d.weather_code?.[index];
  const summary = weatherCodeToText(code, false);
  const parts = [`Forecast for ${dateText}.`, `Conditions ${summary}.`];

  if (Number.isFinite(Number(high))) parts.push(`High ${formatForecastTempValue(high, unit)}.`);
  if (Number.isFinite(Number(low))) parts.push(`Low ${formatForecastTempValue(low, unit)}.`);
  if (Number.isFinite(Number(d.precipitation_probability_max?.[index]))) {
    parts.push(`${Math.round(Number(d.precipitation_probability_max[index]))} percent chance of precipitation.`);
  }
  if (Number.isFinite(Number(d.wind_speed_10m_max?.[index]))) {
    parts.push(`Wind up to ${Math.round(speedValueForUnit(d.wind_speed_10m_max[index], unit))} ${speedUnitLabel(unit)}.`);
  }

  return parts.join(" ");
}

function sevenDayForecastSpeech(location, forecast, unit = "C") {
  const d = forecast.daily || {};
  const count = Math.min(7, (d.time || []).length);
  const parts = [
    `Issued on ${issuedDateLabelToday(location.timezone)}.`,
    `Retrieved at ${retrievedTimeLabelNow(location.timezone)}.`,
    `Here is the 7 day forecast for ${placeLabel(location)}.`
  ];
  for (let i = 0; i < count; i++) parts.push(dailyForecastSpeech(location, forecast, i, unit));
  return parts.join(" ");
}

function getExchangeCacheKey(from, to) {
  return `${String(from || "").toUpperCase()}_${String(to || "").toUpperCase()}`;
}

function getCachedExchangeRate(from, to) {
  const key = getExchangeCacheKey(from, to);
  const cached = exchangeRateCache.get(key);
  if (!cached) return null;

  const age = Date.now() - cached.timestamp;
  if (age <= EXCHANGE_CACHE_MS) return cached.data;

  exchangeRateCache.delete(key);
  return null;
}

function setCachedExchangeRate(from, to, data) {
  const key = getExchangeCacheKey(from, to);
  exchangeRateCache.set(key, {
    data,
    timestamp: Date.now()
  });
}

async function fetchExchangeRate(from, to) {
  const cached = getCachedExchangeRate(from, to);
  if (cached) return cached;

  const response = await axios.get("https://api.frankfurter.dev/v1/latest", {
    params: { from, to },
    timeout: 10000
  });

  const data = response.data || {};
  const rate = Number(data?.rates?.[to]);

  if (!Number.isFinite(rate) || rate <= 0) {
    throw new Error("Invalid exchange rate response");
  }

  const payload = {
    from,
    to,
    rate,
    date: String(data.date || "").trim()
  };

  setCachedExchangeRate(from, to, payload);
  return payload;
}

function buildExchangeTotalSpeech(selection, amount) {
  const amountNumber = Number(amount || 0);
  const total = amountNumber * Number(selection.rate || 0);
  return `${formatMoneyAmount(amountNumber)} dollars equals ${formatMoneyAmount(total)} ${currencySpeech(selection.to)}.`;
}

// ===========================================================================
// New options (Dec 2026): exchange v2, gold/silver/Bitcoin, gas prices.
// Each has its own on/off switch in Render > Environment:
//   FEATURE_EXCHANGE_V2=0  -> exchange works exactly as before (Frankfurter)
//   FEATURE_METALS=0       -> main menu 3 says "not available yet" again
//   FEATURE_GAS=0          -> main menu 5 is not offered
// Prices are spoken with the Twilio voice (like exchange already was), so a
// price change never costs Google text-to-speech.
// ===========================================================================

const EXCHANGE_V2_CURRENCIES = {
  USD: { plural: "U S dollars", singular: "U S dollar" },
  CAD: { plural: "Canadian dollars", singular: "Canadian dollar" },
  ILS: { plural: "Israeli shekels", singular: "Israeli shekel", short: "shekels" },
  EUR: { plural: "euros", singular: "euro", short: "euros" },
  GBP: { plural: "British pounds", singular: "British pound", short: "pounds" },
  UAH: { plural: "Ukrainian hryvnia", singular: "Ukrainian hryvnia", short: "hryvnia" },
  CHF: { plural: "Swiss francs", singular: "Swiss franc", short: "Swiss francs" },
  AUD: { plural: "Australian dollars", singular: "Australian dollar", short: "Australian dollars" }
};

// Exchange menu keys 3 to 8.
const EXCHANGE_V2_MENU_CURRENCIES = { "3": "ILS", "4": "EUR", "5": "GBP", "6": "UAH", "7": "CHF", "8": "AUD" };

const DAILY_RATES_URLS = [
  "https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@latest/v1/currencies/usd.json",
  "https://latest.currency-api.pages.dev/v1/currencies/usd.json"
];
const DAILY_RATES_CACHE_MS = 30 * 60 * 1000;
const METALS_CACHE_MS = 60 * 1000;
const GAS_MTL_CACHE_MS = 2 * 60 * 60 * 1000;
const GAS_NY_CACHE_MS = 6 * 60 * 60 * 1000;
const NEW_OPTIONS_TIMEOUT_MS = 8000;

const exchangeCurrencyByCall = new Map();
let dailyRatesCache = null;
const metalsPriceCache = new Map();
let gasMontrealCache = null;
let gasNewYorkCache = null;

function featureOn(name) {
  return String(process.env[name] ?? "1").trim() !== "0";
}

function exchangeV2On() { return featureOn("FEATURE_EXCHANGE_V2"); }
function metalsOn() { return featureOn("FEATURE_METALS"); }
function gasOn() { return featureOn("FEATURE_GAS"); }

function getExchangeCurrency(req) {
  return exchangeCurrencyByCall.get(getCallKey(req)) || null;
}

function setExchangeCurrency(req, code) {
  exchangeCurrencyByCall.set(getCallKey(req), code);
}

// --- Exchange v2 -----------------------------------------------------------

async function fetchDailyRates() {
  if (dailyRatesCache && Date.now() - dailyRatesCache.fetchedAt <= DAILY_RATES_CACHE_MS) {
    return dailyRatesCache.data;
  }

  let lastError;
  for (const url of DAILY_RATES_URLS) {
    try {
      const response = await axios.get(url, { timeout: NEW_OPTIONS_TIMEOUT_MS });
      const body = response.data || {};
      const usd = body.usd || {};
      const date = String(body.date || "").trim();
      const rates = { USD: 1 };
      for (const code of Object.keys(EXCHANGE_V2_CURRENCIES)) {
        if (code === "USD") continue;
        const value = Number(usd[code.toLowerCase()]);
        if (!Number.isFinite(value) || value <= 0) throw new Error(`Missing rate for ${code}`);
        rates[code] = value;
      }
      if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) throw new Error("Missing rate date");

      const data = { date, rates, source: url };
      dailyRatesCache = { data, fetchedAt: Date.now() };
      console.log("DAILY RATES OK", { date, source: url, USD_CAD: rates.CAD, USD_ILS: rates.ILS });
      return data;
    } catch (error) {
      lastError = error;
      console.error("DAILY RATES source failed:", url, error.message);
    }
  }
  throw lastError || new Error("Daily rates unavailable");
}

function crossRate(rates, from, to) {
  const rate = Number(rates[to]) / Number(rates[from]);
  if (!Number.isFinite(rate) || rate <= 0) throw new Error(`Invalid rate ${from}->${to}`);
  return rate;
}

function torontoParts(date) {
  const parts = {};
  for (const p of new Intl.DateTimeFormat("en-US", {
    timeZone: "America/Toronto",
    weekday: "long",
    month: "long",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
    hour12: true
  }).formatToParts(date)) {
    parts[p.type] = p.value;
  }
  return parts;
}

// The daily file is published at midnight UTC (7 PM Montreal / New York time)
// on the date it carries. The currency market is closed from Friday 5 PM to
// Sunday 5 PM New York time, so a weekend file holds Friday's closing rate.
function dailyRateAsOfSpeech(dateText) {
  const snapshot = new Date(`${dateText}T00:00:00Z`);
  const p = torontoParts(snapshot);
  const hour24 = Number(
    new Intl.DateTimeFormat("en-US", { timeZone: "America/Toronto", hour: "numeric", hourCycle: "h23" }).format(snapshot)
  );
  const day = p.weekday;
  const marketClosed =
    (day === "Friday" && hour24 >= 17) || day === "Saturday" || (day === "Sunday" && hour24 < 17);

  if (marketClosed) {
    const back = day === "Friday" ? 0 : day === "Saturday" ? 1 : 2;
    const friday = torontoParts(new Date(snapshot.getTime() - back * 24 * 3600 * 1000));
    return `Market closed. Last rate, Friday, ${friday.month} ${friday.day}`;
  }

  const time = `${p.hour}${p.minute === "00" ? "" : `:${p.minute}`} ${p.dayPeriod}`;
  return `Market rate as of ${day}, ${p.month} ${p.day}, ${time}`;
}

function formatRateSpeech(rate) {
  return rate >= 1 ? rate.toFixed(4) : rate.toPrecision(4);
}

function formatMoneyWithCommas(value) {
  return Number(value || 0).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

function buildExchangeV2MenuText() {
  return [
    "Press 1 to convert U S dollars to Canadian dollars.",
    "Press 2 to convert Canadian dollars to U S dollars.",
    "Press 3 for Israeli shekels.",
    "Press 4 for euros.",
    "Press 5 for British pounds.",
    "Press 6 for Ukrainian hryvnia.",
    "Press 7 for Swiss francs.",
    "Press 8 for Australian dollars.",
    "Press star for the previous menu."
  ].join(" ");
}

function exchangeCurrencyPairs(code) {
  return {
    "1": { from: "USD", to: code },
    "2": { from: code, to: "USD" },
    "3": { from: "CAD", to: code },
    "4": { from: code, to: "CAD" }
  };
}

function buildExchangeCurrencyMenuText(code) {
  const c = EXCHANGE_V2_CURRENCIES[code];
  return [
    `${c.plural.charAt(0).toUpperCase()}${c.plural.slice(1)}.`,
    `Press 1 for U S dollars to ${c.short}.`,
    `Press 2 for ${c.short} to U S dollars.`,
    `Press 3 for Canadian dollars to ${c.short}.`,
    `Press 4 for ${c.short} to Canadian dollars.`,
    "Press star for the previous menu."
  ].join(" ");
}

function exchangeV2MenuTwiml() {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/set-exchange-choice", 7, 1));
  sayOrPlayGlobalAudio(gather, "exchange-menu-v2", buildExchangeV2MenuText());
  twiml.redirect({ method: "POST" }, "/exchange-menu-prompt");
  return twiml;
}

function exchangeCurrencyMenuTwiml(code) {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/set-exchange-currency-choice", 7, 1));
  sayOrPlayGlobalAudio(gather, `exchange-currency-${code.toLowerCase()}`, buildExchangeCurrencyMenuText(code));
  twiml.redirect({ method: "POST" }, "/exchange-currency-menu-prompt");
  return twiml;
}

async function buildExchangeV2Selection(from, to, backState) {
  const daily = await fetchDailyRates();
  const rate = crossRate(daily.rates, from, to);
  console.log("EXCHANGE RATE GIVEN", { from, to, rate, date: daily.date });
  return {
    v2: true,
    from,
    to,
    rate,
    date: daily.date,
    asOfSpeech: dailyRateAsOfSpeech(daily.date),
    backState
  };
}

function exchangeV2AmountPromptTwiml(selection) {
  const twiml = new VoiceResponse();
  const gather = twiml.gather({
    input: "dtmf",
    action: "/exchange-amount",
    method: "POST",
    timeout: 8,
    finishOnKey: "#"
  });

  const from = EXCHANGE_V2_CURRENCIES[selection.from];
  const to = EXCHANGE_V2_CURRENCIES[selection.to];

  say(
    gather,
    `${from.plural} to ${to.plural}. ${selection.asOfSpeech}. One ${from.singular} equals ${formatRateSpeech(selection.rate)} ${to.plural}. Enter the amount of ${from.plural} you want to exchange, then press pound. Press star to go back.`
  );

  twiml.redirect({ method: "POST" }, "/exchange-amount-prompt");
  return twiml;
}

function buildExchangeV2TotalSpeech(selection, amount) {
  const total = Number(amount) * Number(selection.rate);
  const from = EXCHANGE_V2_CURRENCIES[selection.from];
  const to = EXCHANGE_V2_CURRENCIES[selection.to];
  const amountText = Number(amount).toLocaleString("en-US");
  return `${amountText} ${Number(amount) === 1 ? from.singular : from.plural} equals ${formatMoneyWithCommas(total)} ${to.plural}.`;
}

// --- Gold, silver, Bitcoin (gold-api.com: free, commercial use permitted) ---

async function fetchGoldApiPrice(symbol) {
  const cached = metalsPriceCache.get(symbol);
  if (cached && Date.now() - cached.fetchedAt <= METALS_CACHE_MS) return cached.data;

  const response = await axios.get(`https://api.gold-api.com/price/${symbol}`, {
    timeout: NEW_OPTIONS_TIMEOUT_MS
  });
  const price = Number(response.data?.price);
  const updatedAt = new Date(String(response.data?.updatedAt || ""));
  if (!Number.isFinite(price) || price <= 0) throw new Error(`Invalid ${symbol} price`);
  if (Number.isNaN(updatedAt.getTime())) throw new Error(`Missing ${symbol} time`);

  const data = { symbol, price, updatedAt };
  metalsPriceCache.set(symbol, { data, fetchedAt: Date.now() });
  console.log("PRICE OK", symbol, price, updatedAt.toISOString());
  return data;
}

function dollarsAndCentsSpeech(value) {
  const rounded = Math.round(Number(value) * 100) / 100;
  const dollars = Math.floor(rounded);
  const cents = Math.round((rounded - dollars) * 100);
  const dollarsText = `${dollars.toLocaleString("en-US")} dollars`;
  return cents ? `${dollarsText} and ${cents} cents` : dollarsText;
}

function priceTimeSpeech(date) {
  const p = torontoParts(date);
  return `${p.hour}:${p.minute} ${p.dayPeriod}`;
}

async function buildMetalsSpeech() {
  const [gold, silver] = await Promise.all([fetchGoldApiPrice("XAU"), fetchGoldApiPrice("XAG")]);
  const oldest = gold.updatedAt < silver.updatedAt ? gold.updatedAt : silver.updatedAt;
  return `Gold, ${Math.round(gold.price).toLocaleString("en-US")} U S dollars an ounce. Silver, ${dollarsAndCentsSpeech(silver.price)} an ounce. Prices as of ${priceTimeSpeech(oldest)}.`;
}

async function buildBitcoinSpeech() {
  const btc = await fetchGoldApiPrice("BTC");
  return `Bitcoin, ${Math.round(btc.price).toLocaleString("en-US")} U S dollars. Price as of ${priceTimeSpeech(btc.updatedAt)}.`;
}

// Main menu 3: the "prices" menu. Room for more later (e.g. stock market).
function buildMetalsMenuText() {
  const parts = [];
  if (metalsOn()) parts.push("Press 1 for gold and silver.", "Press 2 for Bitcoin.");
  if (gasOn()) parts.push("Press 3 for gas prices.");
  parts.push("Press 4 for stocks.");
  parts.push("Press star for the previous menu.");
  return parts.join(" ");
}

function metalsMenuTwiml() {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/metals-menu", 7, 1));
  sayOrPlayGlobalAudio(gather, "metals-menu", buildMetalsMenuText());
  twiml.redirect({ method: "POST" }, "/metals-menu-prompt");
  return twiml;
}

// --- Gas prices --------------------------------------------------------------

const FRENCH_MONTHS = {
  janvier: "January", "février": "February", fevrier: "February", mars: "March", avril: "April",
  mai: "May", juin: "June", juillet: "July", "août": "August", aout: "August", septembre: "September",
  octobre: "October", novembre: "November", "décembre": "December", decembre: "December"
};
const FRENCH_DAYS = {
  lundi: "Monday", mardi: "Tuesday", mercredi: "Wednesday", jeudi: "Thursday",
  vendredi: "Friday", samedi: "Saturday", dimanche: "Sunday"
};

// Régie de l'énergie du Québec: its public page shows Montréal's daily
// average regular gas price by default ("Filtre actif: Montréal").
function parseRegieMontrealDaily(html) {
  const text = String(html || "")
    .replace(/<[^>]+>/g, " ")
    .replace(/&#0?39;|&apos;/g, "'")
    .replace(/&nbsp;/g, " ")
    .replace(/\s+/g, " ");

  const filterAt = text.indexOf("Filtre actif");
  if (filterAt < 0 || !/^Filtre actif Montréal\b/.test(text.slice(filterAt, filterAt + 40))) {
    throw new Error("Régie page is not showing Montréal");
  }

  const dailyAt = text.indexOf("Moyenne quotidienne");
  if (dailyAt < 0) throw new Error("Régie page has no daily average");
  const section = text.slice(dailyAt, text.indexOf("Moyenne hebdomadaire", dailyAt) > 0
    ? text.indexOf("Moyenne hebdomadaire", dailyAt)
    : dailyAt + 2000);

  const re = /(Lundi|Mardi|Mercredi|Jeudi|Vendredi|Samedi|Dimanche) \((\d{1,2}) ([a-zéû]+) (\d{4})\) (\d{2,3}(?:[.,]\d)?) ¢\/litre/gi;
  const rows = [...section.matchAll(re)].map((m) => ({
    weekday: FRENCH_DAYS[m[1].toLowerCase()],
    day: Number(m[2]),
    month: FRENCH_MONTHS[m[3].toLowerCase()],
    year: Number(m[4]),
    cents: Number(m[5].replace(",", "."))
  }));

  const last = rows[rows.length - 1];
  if (!last || !last.weekday || !last.month || !Number.isFinite(last.cents) || last.cents < 50 || last.cents > 400) {
    throw new Error("Régie daily average not readable");
  }
  return last;
}

async function fetchGasMontreal() {
  if (gasMontrealCache && Date.now() - gasMontrealCache.fetchedAt <= GAS_MTL_CACHE_MS) {
    return gasMontrealCache.data;
  }
  const response = await axios.get("https://www.regie-energie.qc.ca/fr/prix-produits-petroliers", {
    timeout: 12000, // page is ~650 KB, usually ~2 s

    responseType: "text",
    headers: { "User-Agent": "Mozilla/5.0 (weather-and-info-line)" }
  });
  const data = parseRegieMontrealDaily(response.data);
  gasMontrealCache = { data, fetchedAt: Date.now() };
  console.log("GAS MONTREAL OK", data);
  return data;
}

// U.S. EIA weekly retail price, New York City regular gasoline.
async function fetchGasNewYork() {
  if (gasNewYorkCache && Date.now() - gasNewYorkCache.fetchedAt <= GAS_NY_CACHE_MS) {
    return gasNewYorkCache.data;
  }
  const apiKey = String(process.env.EIA_API_KEY || "DEMO_KEY").trim();
  const response = await axios.get("https://api.eia.gov/v2/petroleum/pri/gnd/data/", {
    timeout: NEW_OPTIONS_TIMEOUT_MS,
    params: {
      api_key: apiKey,
      frequency: "weekly",
      "data[0]": "value",
      "facets[series][]": "EMM_EPMR_PTE_Y35NY_DPG",
      "sort[0][column]": "period",
      "sort[0][direction]": "desc",
      length: 1
    }
  });
  const row = response.data?.response?.data?.[0];
  const price = Number(row?.value);
  const period = String(row?.period || "");
  if (!Number.isFinite(price) || price <= 0 || !/^\d{4}-\d{2}-\d{2}$/.test(period)) {
    throw new Error("EIA New York price not readable");
  }
  const data = { price, period };
  gasNewYorkCache = { data, fetchedAt: Date.now() };
  console.log("GAS NEW YORK OK", data);
  return data;
}

async function buildGasMontrealSpeech() {
  const g = await fetchGasMontreal();
  return `Montreal regular gas, ${g.weekday} ${g.month} ${g.day} average: ${g.cents.toFixed(1)} cents a litre.`;
}

async function buildGasNewYorkSpeech() {
  const g = await fetchGasNewYork();
  const p = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", month: "long", day: "numeric" }).format(
    new Date(`${g.period}T12:00:00Z`)
  );
  // EIA API terms ask that the source be named.
  return `New York City regular gas, week of ${p}: ${dollarsAndCentsSpeech(g.price)} a gallon. Source: U.S. Energy Information Administration.`;
}

function buildGasMenuText() {
  return "Press 1 for Montreal. Press 2 for New York City. Press star for the previous menu.";
}

function gasMenuTwiml() {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/gas-menu", 7, 1));
  sayOrPlayGlobalAudio(gather, "gas-menu", buildGasMenuText());
  twiml.redirect({ method: "POST" }, "/gas-menu-prompt");
  return twiml;
}

// Shared by the new price options: speak, remember for "pound to repeat".
function speakPriceTwiml(req, speech) {
  setLastPlayback(req, { type: "prices", speech });
  // So star during the price goes back to the menu it came from.
  setMenuState(req, "playback");
  return playbackWithStarTwiml(speech);
}

// Loads exchange, gold/silver/Bitcoin and gas into memory ahead of callers.
async function warmPrices() {
  const results = {};
  const run = async (name, fn) => {
    try {
      results[name] = { ok: true, value: await fn() };
    } catch (error) {
      results[name] = { ok: false, error: error.message };
    }
  };
  if (exchangeV2On()) await run("exchange", async () => (await fetchDailyRates()).date);
  if (metalsOn()) await run("metals", () => buildMetalsSpeech());
  if (metalsOn()) await run("bitcoin", () => buildBitcoinSpeech());
  if (gasOn()) await run("gasMontreal", () => buildGasMontrealSpeech());
  if (gasOn()) await run("gasNewYork", () => buildGasNewYorkSpeech());
  return results;
}

function isSimpleSpeechPlayback(playback) {
  return ["exchange", "border", "prices"].includes(playback?.type);
}

// ===========================================================================
// Usage log (Dec 2026): one row per use of exchange / prices options, in a
// PRIVATE Google Sheet (Render setting USAGE_SHEET_ID). The sheet is shared
// only with this line's Google service account. Never stored in the public
// audio bucket. Leave USAGE_SHEET_ID empty to turn logging off.
// Writing happens in the background, in batches; a Sheets problem never
// affects the caller.
// ===========================================================================

const USAGE_SHEET_ID = String(process.env.USAGE_SHEET_ID || "").trim();
const USAGE_FLUSH_MS = 5000;
const USAGE_MAX_QUEUE = 2000;
const usageQueue = [];
let usageFlushTimer = null;
let usageFlushing = false;
let usageSheetReady = false;
let usageAuthClient = null;

function usageNowParts() {
  const now = new Date();
  const date = new Intl.DateTimeFormat("en-CA", {
    timeZone: "America/Toronto", year: "numeric", month: "2-digit", day: "2-digit"
  }).format(now); // YYYY-MM-DD
  const time = new Intl.DateTimeFormat("en-US", {
    timeZone: "America/Toronto", hour: "numeric", minute: "2-digit", hour12: true
  }).format(now);
  return { date, time };
}

function logUsage(req, option, detail = "") {
  if (!USAGE_SHEET_ID) return;
  try {
    const { date, time } = usageNowParts();
    const caller = String(req?.body?.From || "unknown").trim();
    // Leading apostrophe keeps "+1514..." as text in Sheets.
    usageQueue.push([date, time, `'${caller}`, option, detail]);
    if (usageQueue.length > USAGE_MAX_QUEUE) usageQueue.splice(0, usageQueue.length - USAGE_MAX_QUEUE);
    if (!usageFlushTimer) {
      usageFlushTimer = setTimeout(() => {
        usageFlushTimer = null;
        flushUsageLog().catch((error) => console.error("USAGE LOG flush failed:", error.message));
      }, USAGE_FLUSH_MS);
    }
  } catch (error) {
    console.error("USAGE LOG error:", error.message);
  }
}

async function usageSheetsRequest(method, urlPath, data) {
  if (!usageAuthClient) {
    const { GoogleAuth } = require("google-auth-library");
    usageAuthClient = await new GoogleAuth({
      scopes: ["https://www.googleapis.com/auth/spreadsheets"]
    }).getClient();
  }
  const response = await usageAuthClient.request({
    url: `https://sheets.googleapis.com/v4/spreadsheets/${USAGE_SHEET_ID}${urlPath}`,
    method,
    data,
    timeout: 15000
  });
  return response.data;
}

const USAGE_SUMMARY_CELLS = [
  ["A1", "Total different callers"], ["B1", "=COUNTUNIQUE(Log!C2:C)"],
  ["A2", "Total checks"], ["B2", "=COUNTA(Log!D2:D)"],
  ["A4", "By option"],
  ["A5", "=IFERROR(QUERY(Log!A:E,\"select D, count(D) where D is not null group by D order by count(D) desc label D 'Option', count(D) 'Times checked'\",1),\"\")"],
  ["D4", "Different callers by option"],
  ["D5", "=IFERROR(QUERY(UNIQUE(FILTER({Log!D2:D,Log!C2:C},Log!D2:D<>\"\")),\"select Col1, count(Col2) group by Col1 order by count(Col2) desc label Col1 'Option', count(Col2) 'Different callers'\",0),\"\")"],
  ["G4", "By day"],
  ["G5", "=IFERROR(QUERY(Log!A:E,\"select A, count(A) where A is not null group by A order by A desc label A 'Date', count(A) 'Times checked'\",1),\"\")"],
  ["J4", "Different callers by day"],
  ["J5", "=IFERROR(QUERY(UNIQUE(FILTER({Log!A2:A,Log!C2:C},Log!A2:A<>\"\")),\"select Col1, count(Col2) group by Col1 order by Col1 desc label Col1 'Date', count(Col2) 'Different callers'\",0),\"\")"]
];

// First write only: make the "Log" and "Summary" tabs if they are missing.
async function ensureUsageSheet() {
  if (usageSheetReady) return;
  const meta = await usageSheetsRequest("GET", "?fields=sheets.properties");
  const sheets = (meta.sheets || []).map((s) => s.properties);
  const titles = sheets.map((p) => p.title);
  const requests = [];

  if (!titles.includes("Log")) {
    const blankFirst = sheets.length === 1 && titles[0] === "Sheet1";
    requests.push(
      blankFirst
        ? { updateSheetProperties: { properties: { sheetId: sheets[0].sheetId, title: "Log", gridProperties: { frozenRowCount: 1 } }, fields: "title,gridProperties.frozenRowCount" } }
        : { addSheet: { properties: { title: "Log", gridProperties: { frozenRowCount: 1 } } } }
    );
  }
  const needSummary = !titles.includes("Summary");
  if (needSummary) requests.push({ addSheet: { properties: { title: "Summary" } } });

  if (requests.length) await usageSheetsRequest("POST", ":batchUpdate", { requests });

  if (!titles.includes("Log")) {
    await usageSheetsRequest("PUT", "/values/Log!A1:E1?valueInputOption=RAW", {
      values: [["Date", "Time", "Caller", "Option", "Detail"]]
    });
  }
  if (needSummary) {
    await usageSheetsRequest("POST", "/values:batchUpdate", {
      valueInputOption: "USER_ENTERED",
      data: USAGE_SUMMARY_CELLS.map(([cell, value]) => ({ range: `Summary!${cell}`, values: [[value]] }))
    });
  }
  usageSheetReady = true;
  console.log("USAGE LOG sheet ready");
}

async function flushUsageLog() {
  if (usageFlushing || !usageQueue.length || !USAGE_SHEET_ID) return;
  usageFlushing = true;
  const rows = usageQueue.splice(0, usageQueue.length);
  try {
    await ensureUsageSheet();
    await usageSheetsRequest(
      "POST",
      "/values/Log!A:E:append?valueInputOption=USER_ENTERED&insertDataOption=INSERT_ROWS",
      { values: rows }
    );
    console.log("USAGE LOG wrote", rows.length, "row(s)");
  } catch (error) {
    // Put the rows back; the next use of the line tries again.
    usageQueue.unshift(...rows);
    if (usageQueue.length > USAGE_MAX_QUEUE) usageQueue.splice(USAGE_MAX_QUEUE);
    console.error("USAGE LOG write failed:", error.message);
  } finally {
    usageFlushing = false;
    // Rows that arrived while writing (or after a failure) go in the next batch.
    if (usageQueue.length && !usageFlushTimer) {
      usageFlushTimer = setTimeout(() => {
        usageFlushTimer = null;
        flushUsageLog().catch((error) => console.error("USAGE LOG flush failed:", error.message));
      }, USAGE_FLUSH_MS);
    }
  }
}

// Render stops the old server on each deploy: write what is waiting first.
process.once("SIGTERM", () => {
  const done = () => process.exit(0);
  if (!usageQueue.length) return done();
  flushUsageLog().finally(done);
  setTimeout(done, 8000).unref();
});

function exchangePairLabel(from, to) {
  return `${EXCHANGE_V2_CURRENCIES[from].plural} → ${EXCHANGE_V2_CURRENCIES[to].plural}`;
}

function normalizeBorderWaitText(value) {
  const text = String(value || "").trim();
  if (!text || text === "--") return "currently unavailable";

  const lower = text.toLowerCase();

  if (lower.includes("no delay")) return "no delay";
  if (lower.includes("update pending")) return "update pending";
  if (lower.includes("lanes closed")) return "lanes closed";
  if (lower.includes("closed")) return "closed";

  const minutesMatch = lower.match(/^(\d+)\s*(min|mins|minute|minutes)?$/);
  if (minutesMatch) return `${minutesMatch[1]} minutes`;

  return text;
}

function parseCbsaBorderCsv(text) {
  return String(text || "")
    .replace(/^\uFEFF/, "")
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => line.split(";;").map((cell) => cell.trim()));
}

function decodeXmlText(text) {
  return String(text || "")
    .replace(/&amp;/g, "&")
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/\s+/g, " ")
    .trim();
}

function firstXmlMatch(block, tagName) {
  const re = new RegExp(`<${tagName}[^>]*>([\\s\\S]*?)<\\/${tagName}>`, "i");
  const m = String(block || "").match(re);
  return m ? decodeXmlText(m[1]) : "";
}

function parseCbsaTimestamp(raw) {
  const text = String(raw || "").trim();
  if (!text) return null;

  const m = text.match(/^(\d{4})-(\d{2})-(\d{2})\s+(\d{2}):(\d{2})\s+([A-Z]{2,4})$/i);
  if (!m) {
    const parsed = new Date(text);
    return Number.isNaN(parsed.getTime()) ? null : parsed;
  }

  const [, y, mo, d, h, mi] = m;
  return new Date(Number(y), Number(mo) - 1, Number(d), Number(h), Number(mi), 0);
}

function getHoursOld(dateObj) {
  if (!dateObj || Number.isNaN(dateObj.getTime())) return null;
  return (Date.now() - dateObj.getTime()) / (1000 * 60 * 60);
}

function isStaleCbsaUpdate(rawTimestamp, staleHours = 24) {
  const parsed = parseCbsaTimestamp(rawTimestamp);
  const hoursOld = getHoursOld(parsed);
  if (hoursOld === null) return false;
  return hoursOld > staleHours;
}

function formatSpokenCbsaUpdate(rawTimestamp) {
  const parsed = parseCbsaTimestamp(rawTimestamp);
  if (!parsed || Number.isNaN(parsed.getTime())) return String(rawTimestamp || "").trim();

  return parsed.toLocaleString("en-US", {
    month: "long",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
    hour12: true
  });
}

function trafficLevelFromWait(waitText) {
  const text = String(waitText || "").trim().toLowerCase();

  if (!text || text === "currently unavailable" || text === "update pending") return "";
  if (text.includes("no delay")) return "light";
  if (text.includes("closed") || text.includes("lanes closed")) return "";

  const m = text.match(/(\d+)/);
  if (!m) return "";

  const minutes = Number(m[1]);

  if (minutes <= 10) return "light";
  if (minutes <= 25) return "moderate";
  return "heavy";
}

function getTrafficLevel(extraMinutes) {
  if (!Number.isFinite(Number(extraMinutes)) || Number(extraMinutes) <= 5) return "light";
  if (Number(extraMinutes) <= 15) return "moderate";
  return "heavy";
}

async function fetchLiveTrafficRoute(origin, destination) {
  if (!process.env.GOOGLE_MAPS_API_KEY) {
    throw new Error("GOOGLE_MAPS_API_KEY is missing");
  }

  try {
    const response = await axios.post(
      "https://routes.googleapis.com/directions/v2:computeRoutes",
      {
        origin: {
          location: {
            latLng: origin
          }
        },
        destination: {
          location: {
            latLng: destination
          }
        },
        travelMode: "DRIVE",
        routingPreference: "TRAFFIC_AWARE_OPTIMAL",
        extraComputations: ["TRAFFIC_ON_POLYLINE"]
      },
      {
        timeout: BORDER_API_TIMEOUT_MS,
        headers: {
          "Content-Type": "application/json",
          "X-Goog-Api-Key": process.env.GOOGLE_MAPS_API_KEY,
          "X-Goog-FieldMask":
            "routes.duration,routes.staticDuration,routes.polyline.encodedPolyline,routes.travelAdvisory.speedReadingIntervals"
        }
      }
    );

    const route = Array.isArray(response.data?.routes) ? response.data.routes[0] : null;
    if (!route) {
      throw new Error("No live traffic route returned from Google Routes API");
    }

    const durationText = String(route.duration || "0s");
    const staticDurationText = String(route.staticDuration || durationText);

    const durationSeconds = Number(durationText.replace("s", "")) || 0;
    const staticDurationSeconds = Number(staticDurationText.replace("s", "")) || durationSeconds;

    const extraMinutes = Math.max(0, Math.round((durationSeconds - staticDurationSeconds) / 60));

    console.log("Google live traffic result:", {
      origin,
      destination,
      extraMinutes,
      trafficLevel: getTrafficLevel(extraMinutes)
    });

    return {
      extraMinutes,
      trafficLevel: getTrafficLevel(extraMinutes)
    };
  } catch (error) {
    console.error("Google live traffic failed:", error.message);
    if (error.response) {
      console.error("Google live traffic status:", error.response.status);
      console.error("Google live traffic data:", JSON.stringify(error.response.data));
    }
    throw error;
  }
}

async function fetchLiveTrafficIntoCanada() {
  const cacheKey = "border:live_into_canada:champlain_lacolle";
  const cached = cacheGet(borderWaitCache, cacheKey, LIVE_TRAFFIC_CACHE_MS);
  if (cached) return cached;

  const traffic = await fetchLiveTrafficRoute(
    BORDER_TRAFFIC_POINTS.intoCanada.origin,
    BORDER_TRAFFIC_POINTS.intoCanada.destination
  );

  const payload = {
    direction: "live_into_canada",
    locationSpeech: CHAMPLAIN_LACOLLE.spokenNameCanada,
    source: "google-routes",
    ...traffic
  };

  return cacheSet(borderWaitCache, cacheKey, payload);
}

async function fetchLiveTrafficIntoUs() {
  const cacheKey = "border:live_into_us:champlain_lacolle";
  const cached = cacheGet(borderWaitCache, cacheKey, LIVE_TRAFFIC_CACHE_MS);
  if (cached) return cached;

  const traffic = await fetchLiveTrafficRoute(
    BORDER_TRAFFIC_POINTS.intoUs.origin,
    BORDER_TRAFFIC_POINTS.intoUs.destination
  );

  const payload = {
    direction: "live_into_us",
    locationSpeech: CHAMPLAIN_LACOLLE.spokenNameUs,
    source: "google-routes",
    ...traffic
  };

  return cacheSet(borderWaitCache, cacheKey, payload);
}

function pickPrimaryLane(lanes) {
  if (!lanes || typeof lanes !== "object") {
    return {
      wait: "currently unavailable",
      updatedAt: "",
      lanesOpen: ""
    };
  }

  const preferredOrder = [
    "standard_lanes",
    "NEXUS_SENTRI_lanes",
    "FAST_lanes",
    "ready_lanes"
  ];

  const candidates = [];

  for (const key of preferredOrder) {
    const lane = lanes[key];
    if (!lane || typeof lane !== "object") continue;

    const operational = String(lane.operational_status || "").trim();
    const delayMinutes = String(lane.delay_minutes || "").trim();
    const updateTime = String(lane.update_time || "").trim();
    const lanesOpen = String(lane.lanes_open || "").trim();

    let wait = "currently unavailable";

    if (delayMinutes !== "" && Number.isFinite(Number(delayMinutes))) {
      wait = normalizeBorderWaitText(`${delayMinutes} minutes`);
    } else if (operational) {
      wait = normalizeBorderWaitText(operational);
    }

    const parsedTime = Date.parse(updateTime);

    candidates.push({
      key,
      wait,
      updatedAt: updateTime,
      lanesOpen,
      parsedTime: Number.isNaN(parsedTime) ? 0 : parsedTime
    });
  }

  if (!candidates.length) {
    return {
      wait: "currently unavailable",
      updatedAt: "",
      lanesOpen: ""
    };
  }

  candidates.sort((a, b) => {
    if (b.parsedTime !== a.parsedTime) return b.parsedTime - a.parsedTime;
    return preferredOrder.indexOf(a.key) - preferredOrder.indexOf(b.key);
  });

  return {
    wait: candidates[0].wait,
    updatedAt: candidates[0].updatedAt,
    lanesOpen: candidates[0].lanesOpen
  };
}

async function fetchChamplainLacolleIntoCanada() {
  const cacheKey = "border:into_canada:champlain_lacolle";
  const cached = cacheGet(borderWaitCache, cacheKey, BORDER_CACHE_MS);
  if (cached) return cached;

  const response = await axios.get("https://www.cbsa-asfc.gc.ca/bwt-taf/bwt-eng.csv", {
    timeout: BORDER_API_TIMEOUT_MS,
    headers: {
      "User-Agent": "weather-and-info-line/1.0",
      Accept: "text/csv,text/plain,*/*"
    }
  });

  const rows = parseCbsaBorderCsv(response.data);
  const match = rows.find((row) => String(row[0] || "").trim() === CHAMPLAIN_LACOLLE.cbsaOfficeName);

  if (!match) {
    throw new Error("Champlain/Lacolle Canada-bound wait time not found in CBSA feed");
  }

  const updatedAt = String(match[2] || "").trim();
  const payload = {
    direction: "into_canada",
    locationSpeech: CHAMPLAIN_LACOLLE.spokenNameCanada,
    updatedAt,
    updatedAtSpoken: formatSpokenCbsaUpdate(updatedAt),
    passengerWait: normalizeBorderWaitText(match[5]),
    passengerLanesOpen: "",
    source: "cbsa"
  };

  return cacheSet(borderWaitCache, cacheKey, payload);
}

async function fetchChamplainLacolleIntoUs() {
  const cacheKey = "border:into_us:champlain_lacolle";
  const cached = cacheGet(borderWaitCache, cacheKey, BORDER_CACHE_MS);
  if (cached) return cached;

  const rawPortNumber = String(CHAMPLAIN_LACOLLE.cbpPortNumber || "").trim();
  const portNumber = rawPortNumber.slice(-6);
  const url = `https://bwt.cbp.gov/api/bwtpublicmod/${portNumber}`;

  console.log("CBP into US fetch start:", {
    rawPortNumber,
    portNumber,
    url
  });

  let response;

  try {
    response = await axios.get(url, {
      timeout: BORDER_API_TIMEOUT_MS,
      headers: {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://bwt.cbp.gov/details/04071201/POV",
        "Origin": "https://bwt.cbp.gov"
      }
    });

    console.log("CBP into US fetch success:", {
      status: response.status,
      portNumber,
      hasData: !!response.data,
      dataKeys: response.data && typeof response.data === "object" ? Object.keys(response.data) : []
    });
  } catch (error) {
    console.error("CBP into US fetch failed:", {
      message: error.message,
      code: error.code,
      status: error.response?.status,
      data: error.response?.data ? JSON.stringify(error.response.data).slice(0, 500) : ""
    });

    throw error;
  }

  const port = response.data || {};

  if (!port || !port.port_number) {
    throw new Error("Champlain/Lacolle U.S.-bound wait time not found in CBP port API");
  }

  const passenger = pickPrimaryLane(port.passenger_vehicle_lanes);

  console.log("CBP direct port API used:", {
    port_number: port?.port_number,
    port_name: port?.port_name,
    passengerWait: passenger.wait,
    updatedAt: passenger.updatedAt,
    passengerLanesOpen: passenger.lanesOpen
  });

  const payload = {
    direction: "into_us",
    locationSpeech: CHAMPLAIN_LACOLLE.spokenNameUs,
    updatedAt: passenger.updatedAt || String(port.time || "").trim(),
    updatedAtSpoken: passenger.updatedAt || String(port.time || "").trim(),
    passengerWait: passenger.wait || "currently unavailable",
    passengerLanesOpen: passenger.lanesOpen || "",
    source: "cbp-port-api"
  };

  return cacheSet(borderWaitCache, cacheKey, payload);
}

async function fetchBorderWait(direction) {
  if (direction === "official_into_canada") return fetchChamplainLacolleIntoCanada();
  if (direction === "official_into_us") return fetchChamplainLacolleIntoUs();
  if (direction === "live_into_canada") return fetchLiveTrafficIntoCanada();
  if (direction === "live_into_us") return fetchLiveTrafficIntoUs();
  throw new Error("Invalid border direction");
}

const BORDER_TRAFFIC_POINTS = {
  intoCanada: {
    origin: { latitude: 44.9625, longitude: -73.4466 },
    destination: { latitude: 45.0060, longitude: -73.4544 }
  },
  intoUs: {
    origin: { latitude: 45.0475, longitude: -73.4635 },
    destination: { latitude: 44.9957, longitude: -73.4552 }
  }
};

function buildBorderSpeech(result) {
  if (result.direction === "live_into_canada" || result.direction === "live_into_us") {
  const minutes = Math.max(0, Math.round(Number(result.extraMinutes || 0)));

  const parts = [
    `Current traffic conditions for ${result.locationSpeech}.`,
    `Traffic approaching the crossing is ${result.trafficLevel}.`
  ];

  if (minutes === 0) {
    parts.push("Current delay is 0 minutes.");
  } else {
    parts.push(`Current delay is about ${minutes} ${minutes === 1 ? "minute" : "minutes"}.`);
  }

  return parts.join(" ");
}

  const parts = [`Border wait time for ${result.locationSpeech}.`];

  if (String(result.passengerWait || "").toLowerCase() === "update pending") {
    parts.push("Official wait time is temporarily unavailable.");
  } else {
    parts.push(`Passenger wait time is ${result.passengerWait}.`);
  }

  const passengerTraffic = trafficLevelFromWait(result.passengerWait);
  if (passengerTraffic) {
    parts.push(`Traffic is ${passengerTraffic}.`);
  }

  if (result.passengerLanesOpen && Number.isFinite(Number(result.passengerLanesOpen))) {
    const n = Number(result.passengerLanesOpen);
    parts.push(`${result.passengerLanesOpen} passenger ${n === 1 ? "lane is" : "lanes are"} open.`);
  }

  if (result.updatedAtSpoken) {
    parts.push(`Last updated ${result.updatedAtSpoken}.`);
  }

  return parts.join(" ");
}

async function fetchCurrentForecast(location) {
  const key = cacheKeyForLocation(location);
  const cached = forecastCache.get(key);

  if (cached) {
    const age = Date.now() - cached.timestamp;
    if (age <= CURRENT_WEATHER_CACHE_MS) {
      console.log(`Using current-weather short cache for ${key}`);
      return cached.data;
    }
  }

  if (location?.country === "CA") {
    const ecCacheKey = `ec-citypage:${location.ecCityPageId || cacheKeyForLocation(location)}`;
    ecCityPageCache.delete(ecCacheKey);

    const data = await fetchEnvironmentCanadaData(location);
    setCachedForecast(location, data);
    return data;
  }

  return fetchForecast(location);
}

async function fetchForecast(location) {
  pruneForecastCache();
  const cached = getCachedForecast(location);
  if (cached) {
    console.log(`Using fresh cache for ${cached.key}`);
    return cached.data;
  }

  const key = cacheKeyForLocation(location);
  if (inFlightForecasts.has(key)) {
    console.log(`Joining in-flight request for ${key}`);
    return inFlightForecasts.get(key);
  }

  const requestPromise = (async () => {
    try {
      let data;
      if (location?.country === "CA") {
        data = await fetchEnvironmentCanadaData(location);
      } else if (location?.country === "US") {
        data = await fetchNwsForecast(location);
      } else {
        data = await fetchOpenMeteoForecast(location);
      }

      const savedKey = setCachedForecast(location, data);
      console.log(`Fetched fresh forecast for ${savedKey}`);
      return data;
    } catch (error) {
      const stale = getCachedForecast(location, { allowStale: true });
      if (stale) {
        console.log(`Using stale cache for ${stale.key} after API failure`);
        return stale.data;
      }

      console.error("FETCH FORECAST FAILED");
      console.error("Location:", location);
      console.error("Message:", error.message);
      if (error.response) {
        console.error("Status:", error.response.status);
        console.error("Data:", JSON.stringify(error.response.data));
      }
      throw error;
    } finally {
      inFlightForecasts.delete(key);
    }
  })();

  inFlightForecasts.set(key, requestPromise);
  return requestPromise;
}

function speakWeatherError(twiml, error, fallbackText) {
  if (error.response?.status === 429) say(twiml, "Weather service limit reached for today. Please try again later.");
  else say(twiml, fallbackText);
}

async function buildMainMenuResponse(req, twiml) {
  const activeLocation = getActiveLocation(req);

  if (activeLocation) {
    const canadaAlert = await fetchCanadianAlert(activeLocation);

    if (canadaAlert) {
      const alertSpeech = buildCanadianAlertSpeech(activeLocation, canadaAlert);

      if (activeLocation?.country === "CA") {
        sayOrPlayCanadaAudio(twiml, activeLocation, "weather-alert", alertSpeech);
      } else {
        say(twiml, alertSpeech);
      }
    }

    setMenuState(req, "main-menu");

    if (activeLocation?.country === "CA") {
      buildCanadaMainMenuInto(twiml, activeLocation);
    } else {
      buildMainMenuInto(twiml, placeLabel(activeLocation), activeLocation);
    }
  } else {
    twiml.redirect({ method: "POST" }, "/location-menu-prompt");
  }
}

function buildCanadaForecastDayMenuText(location, forecast) {
  const groups = buildEcDailyGroups(forecast, location);
  const parts = ["For the full 7 day forecast, press 0."];

  for (let i = 0; i < Math.min(9, groups.length); i++) {
    parts.push(`Press ${i + 1} for ${groups[i].label}.`);
  }

  parts.push("Press star to go back to the previous menu.");
  return parts.join(" ");
}

async function forecastDayPromptTwiml(location, forecast) {
  const twiml = new VoiceResponse();
  const gather = twiml.gather(gatherOptions("/forecast-day", 8, 1));

  if (location?.country === "CA") {
    sayOrPlayCanadaAudio(
      gather,
      location,
      "forecast-day-menu",
      buildCanadaForecastDayMenuText(location, forecast)
    );

    twiml.redirect({ method: "POST" }, "/forecast-menu");
    return twiml;
  }

  if (location?.country === "US" && forecast?.source === "nws") {
    const groups = buildNwsDailyGroups(forecast, location);
    const parts = ["For the full 7 day forecast, press 0."];

    for (let i = 0; i < Math.min(9, groups.length); i++) {
      parts.push(`Press ${i + 1} for ${groups[i].label}.`);
    }

    parts.push("Press star to go back to the previous menu.");

    sayOrPlayCanadaAudio(
      gather,
      location,
      "forecast-day-menu",
      parts.join(" ")
    );

    twiml.redirect({ method: "POST" }, "/forecast-menu");
    return twiml;
  }

  const dailyTimes = forecast.daily?.time || [];
  const parts = ["For the seven day forecast, press 0."];
  if (dailyTimes[0]) parts.push("Press 1 for today.");
  if (dailyTimes[1]) parts.push("Press 2 for tomorrow.");
  for (let i = 2; i < Math.min(7, dailyTimes.length); i++) {
    parts.push(`Press ${i + 1} for ${fullDateLabel(dailyTimes[i], location.timezone)}.`);
  }
  parts.push("Press star to go back to the previous menu.");
  say(gather, parts.join(" "));
  twiml.redirect({ method: "POST" }, "/forecast-menu");
  return twiml;
}

async function buildPlaybackSpeech(location, forecast, playback, unit = "C") {
  if (!playback || !playback.type) return "";

  if (playback.type === "exchange" || playback.type === "border") {
    return playback.speech || "";
  }

  if (location?.country === "US" && forecast?.source === "nws") {
    if (playback.type === "current") return nwsCurrentWeatherSpeech(location, forecast, unit);
    if (playback.type === "hourly") return nwsHourlySpeech(location, forecast, playback.hours || 12, unit);
    if (playback.type === "daily") return nwsSingleForecastSpeech(location, forecast, playback.index, unit);
    if (playback.type === "all7") return nwsAllForecastSpeech(location, forecast, unit);
    return "";
  }

  if (location?.country === "CA") {
    if (playback.type === "current") return ecCurrentWeatherSpeech(location, forecast, unit);
    if (playback.type === "hourly") return ecHourlySpeech(location, forecast, playback.hours || 12, unit);
    if (playback.type === "daily") return ecSingleForecastSpeech(location, forecast, playback.index, unit);
    if (playback.type === "all7") return ecAllForecastSpeech(location, forecast, unit);
    return "";
  }

  if (playback.type === "current") return currentWeatherSpeech(location, forecast, unit);
  if (playback.type === "hourly") return nextHoursSpeech(location, forecast, playback.hours || 6, unit);
  if (playback.type === "daily") return dailyForecastSpeech(location, forecast, playback.index, unit);
  if (playback.type === "all7") return sevenDayForecastSpeech(location, forecast, unit);

  return "";
}

function getCanadaWarmupLocations(locationFilter = "") {
  const canadaLocations = Object.values(PRESET_LOCATIONS).filter(
    (location) => location?.country === "CA"
  );

  const requested = cleanForFilename(locationFilter || "");

  if (!requested) {
    return canadaLocations;
  }

  return canadaLocations.filter((location) => {
    const possibleNames = [
      location?.id,
      location?.label,
      location?.name,
      cacheKeyForLocation(location)
    ]
      .filter(Boolean)
      .map((value) => cleanForFilename(value));

    return possibleNames.includes(requested);
  });
}

function getUsWarmupLocations(locationFilter = "") {
  const allUsLocations = [
    ...Object.values(US_LOCATIONS),
    ...Object.values(CATSKILLS_LOCATIONS)
  ].filter(Boolean);

  const uniqueLocations = Array.from(
    new Map(allUsLocations.map((location) => [location.id, location])).values()
  );

  const requested = cleanForFilename(locationFilter || "");

  if (!requested) {
    return uniqueLocations;
  }

  return uniqueLocations.filter((location) => {
    const possibleNames = [
      location?.id,
      location?.label,
      location?.name,
      location?.postalCode,
      cacheKeyForLocation(location)
    ]
      .filter(Boolean)
      .map((value) => cleanForFilename(value));

    return possibleNames.includes(requested);
  });
}

function normalizeWarmupType(type) {
  const value = String(type || "all").toLowerCase().trim();

  if (["main", "current", "hourly", "daily", "static", "border", "all"].includes(value)) {
    return value;
  }

  return "all";
}

async function warmCanadaMainMenuAudio(location) {
  return updateCanadaAudioNow({
    location,
    audioKey: "main-menu",
    text: buildMainMenuText(placeLabel(location))
  });
}

async function warmGlobalStaticMenusAudio() {
  const results = [];

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "root-menu-intro",
      text: buildRootMenuIntroText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "root-menu-choices",
      text: buildRootMenuChoicesText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "location-menu",
      text: buildLocationMenuText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "location-menu-back",
      text: buildLocationMenuText({ allowBack: true })
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "location-menu-voicemail",
      text: buildLocationMenuText({ allowVoicemail: true })
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "location-menu-back-voicemail",
      text: buildLocationMenuText({ allowBack: true, allowVoicemail: true })
    })
  );
  
  for (const greeting of ["Good morning", "Good afternoon", "Good evening"]) {
  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: greetingAudioKey(greeting),
      text: `${greeting}.`
    })
  );
}

for (const unit of ["C", "F"]) {
  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: canadaAfterForecastInstructionsAudioKey(unit),
      text: buildCanadaAfterForecastInstructionsText(unit)
    })
  );
}

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "voicemail-prompt",
      text: buildVoicemailPromptText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "voicemail-no-recording",
      text: buildVoicemailNoRecordingText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "voicemail-saved",
      text: buildVoicemailSavedText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "voicemail-no-message",
      text: buildVoicemailNoMessageText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "border-menu",
      text: buildBorderMenuText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "border-submenu-canada",
      text: buildBorderSubmenuText("canada")
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "border-submenu-us",
      text: buildBorderSubmenuText("us")
    })
  );

  // New options' menus (made once; prices themselves use the Twilio voice).
  if (exchangeV2On()) {
    results.push(
      await updateCanadaAudioNow({
        location: GLOBAL_AUDIO_LOCATION,
        audioKey: "exchange-menu-v2",
        text: buildExchangeV2MenuText()
      })
    );
    for (const code of Object.values(EXCHANGE_V2_MENU_CURRENCIES)) {
      results.push(
        await updateCanadaAudioNow({
          location: GLOBAL_AUDIO_LOCATION,
          audioKey: `exchange-currency-${code.toLowerCase()}`,
          text: buildExchangeCurrencyMenuText(code)
        })
      );
    }
  }

  if (metalsOn() || gasOn()) {
    results.push(
      await updateCanadaAudioNow({
        location: GLOBAL_AUDIO_LOCATION,
        audioKey: "metals-menu",
        text: buildMetalsMenuText()
      })
    );
  }

  if (gasOn()) {
    results.push(
      await updateCanadaAudioNow({
        location: GLOBAL_AUDIO_LOCATION,
        audioKey: "gas-menu",
        text: buildGasMenuText()
      })
    );
  }

  return results;
}

async function warmCanadaCurrentAudio(location) {
  const forecast = await fetchCurrentForecast(location);
  const results = [];

  for (const unit of ["C", "F"]) {
    results.push(
      await updateCanadaAudioNow({
        location,
        audioKey: `playback-current-${unit}`,
        text: ecCurrentWeatherSpeech(location, forecast, unit)
      })
    );
  }

  return results;
}

async function warmCanadaHourlyAudio(location) {
  const forecast = await fetchForecast(location);
  const results = [];

  for (const unit of ["C", "F"]) {
    results.push(
      await updateCanadaAudioNow({
        location,
        audioKey: `playback-hourly-12h-${unit}`,
        text: ecHourlySpeech(location, forecast, 12, unit)
      })
    );
  }

  return results;
}

async function warmCanadaDailyAudio(location) {
  const forecast = await fetchForecast(location);
  const results = [];

  // Daily menu must warm together with the daily buttons.
  results.push(
    await updateCanadaAudioNow({
      location,
      audioKey: "forecast-day-menu",
      text: buildCanadaForecastDayMenuText(location, forecast)
    })
  );

  const groups = buildEcDailyGroups(forecast, location);
  const maxDays = Math.min(9, groups.length);

  for (const unit of ["C", "F"]) {
    results.push(
      await updateCanadaAudioNow({
        location,
        audioKey: `playback-all7-${unit}`,
        text: ecAllForecastSpeech(location, forecast, unit)
      })
    );

    for (let index = 0; index < maxDays; index++) {
      results.push(
        await updateCanadaAudioNow({
          location,
          audioKey: `playback-daily-${index}-${unit}`,
          text: ecSingleForecastSpeech(location, forecast, index, unit)
        })
      );
    }
  }

  return results;
}

async function warmUsMainMenuAudio(location) {
  return updateCanadaAudioNow({
    location,
    audioKey: "main-menu",
    text: buildMainMenuText(placeLabel(location))
  });
}

async function warmUsCurrentAudio(location) {
  const forecast = await fetchCurrentForecast(location);
  const results = [];

  for (const unit of ["C", "F"]) {
    results.push(
      await updateCanadaAudioNow({
        location,
        audioKey: `playback-current-${unit}`,
        text: nwsCurrentWeatherSpeech(location, forecast, unit)
      })
    );
  }

  return results;
}

async function warmUsHourlyAudio(location) {
  const forecast = await fetchForecast(location);
  const results = [];

  for (const unit of ["C", "F"]) {
    results.push(
      await updateCanadaAudioNow({
        location,
        audioKey: `playback-hourly-12h-${unit}`,
        text: nwsHourlySpeech(location, forecast, 12, unit)
      })
    );
  }

  return results;
}

async function warmUsDailyAudio(location) {
  const forecast = await fetchForecast(location);
  const results = [];

  const groups = buildNwsDailyGroups(forecast, location);
  const menuParts = ["For the full 7 day forecast, press 0."];

  for (let i = 0; i < Math.min(9, groups.length); i++) {
    menuParts.push(`Press ${i + 1} for ${groups[i].label}.`);
  }

  menuParts.push("Press star to go back to the previous menu.");

  results.push(
    await updateCanadaAudioNow({
      location,
      audioKey: "forecast-day-menu",
      text: menuParts.join(" ")
    })
  );

  const maxDays = Math.min(9, groups.length);

  for (const unit of ["C", "F"]) {
    results.push(
      await updateCanadaAudioNow({
        location,
        audioKey: `playback-all7-${unit}`,
        text: nwsAllForecastSpeech(location, forecast, unit)
      })
    );

    for (let index = 0; index < maxDays; index++) {
      results.push(
        await updateCanadaAudioNow({
          location,
          audioKey: `playback-daily-${index}-${unit}`,
          text: nwsSingleForecastSpeech(location, forecast, index, unit)
        })
      );
    }
  }

  return results;
}

async function warmUsStaticAudio(locationFilter = "") {
  const results = [];
  const locations = getUsWarmupLocations(locationFilter);

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "us-location-menu",
      text: buildUSLocationMenuText()
    })
  );

  results.push(
    await updateCanadaAudioNow({
      location: GLOBAL_AUDIO_LOCATION,
      audioKey: "catskills-menu",
      text: buildCatskillsMenuText()
    })
  );

  for (const location of locations) {
    results.push(await warmUsMainMenuAudio(location));
  }

  return results;
}

async function warmUsAudio(type = "all", locationFilter = "") {
  const warmupType = normalizeWarmupType(type);
  const locations = getUsWarmupLocations(locationFilter);
  const results = [];

  if (warmupType === "all" || warmupType === "static") {
    results.push({
      location: "United States",
      type: "static",
      locationFilter: locationFilter || "all",
      items: await warmUsStaticAudio(locationFilter)
    });

    if (warmupType === "static") {
      return results;
    }
  }

  if (!locations.length) {
    throw new Error(`No U.S. warm-up location matched: ${locationFilter}`);
  }

  for (const location of locations) {
    const locationResult = {
      location: location.label || location.name,
      type: warmupType,
      locationFilter: locationFilter || "all",
      items: []
    };

    if (warmupType === "all" || warmupType === "main") {
      locationResult.items.push(await warmUsMainMenuAudio(location));
    }

    if (warmupType === "all" || warmupType === "current") {
      locationResult.items.push(...await warmUsCurrentAudio(location));
    }

    if (warmupType === "all" || warmupType === "hourly") {
      locationResult.items.push(...await warmUsHourlyAudio(location));
    }

    if (warmupType === "all" || warmupType === "daily") {
      locationResult.items.push(...await warmUsDailyAudio(location));
    }

    results.push(locationResult);
  }

  return results;
}

async function warmBorderOfficialAudio(directionFilter = "") {
  const results = [];
  const requested = String(directionFilter || "").toLowerCase().trim();

  let choices = ["official_into_canada", "official_into_us"];

  if (requested === "canada" || requested === "into_canada" || requested === "official_into_canada") {
    choices = ["official_into_canada"];
  }

  if (requested === "us" || requested === "usa" || requested === "into_us" || requested === "official_into_us") {
    choices = ["official_into_us"];
  }

  for (const choice of choices) {
    const result = await fetchBorderWait(choice);
    const speech = buildBorderSpeech(result);

    results.push(
      await updateCanadaAudioNow({
        location: GLOBAL_AUDIO_LOCATION,
        audioKey: borderOfficialAudioKey(choice),
        text: speech
      })
    );
  }

  return results;
}

async function warmCanadaAudio(type = "all", locationFilter = "", directionFilter = "") {
  const warmupType = normalizeWarmupType(type);
  const locations = getCanadaWarmupLocations(locationFilter);
  const results = [];
  
  if (warmupType === "all" || warmupType === "static") {
  results.push({
    location: "Global",
    type: "static",
    locationFilter: "global",
    items: await warmGlobalStaticMenusAudio()
  });

  if (warmupType === "static") {
    return results;
  }
}

  if (warmupType === "all" || warmupType === "border") {
    results.push({
      location: "Global",
      type: "border",
      locationFilter: "global",
      directionFilter: directionFilter || "all",
      items: await warmBorderOfficialAudio(directionFilter)
    });

    if (warmupType === "border") {
      return results;
    }
  }

  if (!locations.length) {
    throw new Error(`No Canada warm-up location matched: ${locationFilter}`);
  }

  for (const location of locations) {
    const locationResult = {
      location: location.label || location.name,
      type: warmupType,
      locationFilter: locationFilter || "all",
      items: []
    };

    if (warmupType === "all" || warmupType === "main") {
      locationResult.items.push(await warmCanadaMainMenuAudio(location));
    }

    if (warmupType === "all" || warmupType === "current") {
      locationResult.items.push(...await warmCanadaCurrentAudio(location));
    }

    if (warmupType === "all" || warmupType === "hourly") {
      locationResult.items.push(...await warmCanadaHourlyAudio(location));
    }

    if (warmupType === "all" || warmupType === "daily") {
      locationResult.items.push(...await warmCanadaDailyAudio(location));
    }

    results.push(locationResult);
  }

  return results;
}

async function buildStateTwiml(req, state, { push = true } = {}) {
  if (push && shouldTrackHistoryState(state)) pushMenuHistory(req, state);
  setMenuState(req, state);

  if (state === "root-menu") return rootMenuTwiml(req);

  if (state === "location-menu") {
    return locationMenuTwiml({ allowBack: true, allowVoicemail: false });
  }

  if (state === "us-location-menu") return usLocationMenuTwiml();

  if (state === "catskills-menu") return catskillsMenuTwiml();

  if (state === "exchange-menu") return exchangeV2On() ? exchangeV2MenuTwiml() : exchangeMenuTwiml();

  if (state === "exchange-currency-menu") {
    const code = getExchangeCurrency(req);
    if (!code || !exchangeV2On()) return exchangeV2On() ? exchangeV2MenuTwiml() : exchangeMenuTwiml();
    return exchangeCurrencyMenuTwiml(code);
  }

  if (state === "exchange-amount") {
    const selection = getExchangeSelection(req);
    if (!selection) return exchangeV2On() ? exchangeV2MenuTwiml() : exchangeMenuTwiml();
    if (selection.v2) return exchangeV2AmountPromptTwiml(selection);
    return exchangeAmountPromptTwiml(req, selection);
  }

  if (state === "metals-menu") return metalsMenuTwiml();
  if (state === "gas-menu") return gasMenuTwiml();

  if (state === "main-menu") {
    const twiml = new VoiceResponse();
    await buildMainMenuResponse(req, twiml);
    return twiml;
  }

  if (state === "forecast-menu") {
    const location = getActiveLocation(req);
    if (!location) return locationMenuTwiml({ allowBack: true, allowVoicemail: false });
    const forecast = await fetchForecast(location);
    return forecastDayPromptTwiml(location, forecast);
  }

  if (state === "playback") {
    const playback = getLastPlayback(req);
    const twiml = new VoiceResponse();

    if (!playback) {
      say(twiml, "There is nothing to repeat yet.");
      twiml.redirect({ method: "POST" }, "/root-menu-prompt");
      return twiml;
    }

    if (isSimpleSpeechPlayback(playback)) {
      if (!playback.speech) {
        say(twiml, "There is nothing to repeat yet.");
        twiml.redirect({ method: "POST" }, "/root-menu-prompt");
        return twiml;
      }
      return playbackWithStarTwiml(playback.speech, {
        rate: playback.speechRate || "100%"
      });
    }

    const location = getActiveLocation(req);
    if (!location) {
      say(twiml, "Please choose a location first.");
      twiml.redirect({ method: "POST" }, "/location-menu-prompt");
      return twiml;
    }

const forecast =
  playback.type === "current"
    ? await fetchCurrentForecast(location)
    : await fetchForecast(location);

const unit = getUnitPreference(req);
const speech = await buildPlaybackSpeech(location, forecast, playback, unit);

if (!speech) {
  say(twiml, "There is nothing to repeat yet.");
  twiml.redirect({ method: "POST" }, "/root-menu-prompt");
  return twiml;
}

if (location?.country === "CA") {
  let audioKey = `playback-${playback.type}-${unit}`;

  if (playback.type === "hourly") {
    audioKey = `playback-hourly-${Number(playback.hours || 12)}h-${unit}`;
  }

  if (playback.type === "daily") {
    audioKey = `playback-daily-${Number(playback.index || 0)}-${unit}`;
  }

  if (playback.type === "all7") {
    audioKey = `playback-all7-${unit}`;
  }

  const audioDecision = getCanadaAudioDecision(location, audioKey, speech);

  if (audioDecision.mode === "play" && audioDecision.url) {
    return playbackAudioWithStarTwiml(audioDecision.url);
  }

  return playbackWithStarTwiml(audioDecision.speech || speech, {
    rate: playback.speechRate || "100%"
  });
}

return playbackWithStarTwiml(speech, {
  rate: playback.speechRate || "100%"
});
  }

  if (state === "after-prompt") return afterActionTwiml(req);
  if (state === "voicemail") return voicemailPromptTwiml();

  return rootMenuTwiml();
}

async function goBackOneMenu(req) {
  const currentState = getMenuState(req);
  const history = getMenuHistory(req);

  if (currentState === "playback" || currentState === "after-prompt") {
    return buildStateTwiml(req, history[history.length - 1] || "root-menu", { push: false });
  }

  if (history.length <= 1) return buildStateTwiml(req, "root-menu", { push: false });

  popMenuHistory(req);
  const updated = getMenuHistory(req);
  return buildStateTwiml(req, updated[updated.length - 1] || "root-menu", { push: false });
}

app.get("/", (req, res) => {
  res.send("Weather and exchange phone server is running.");
});

app.all("/warm-canada-audio", async (req, res) => {
  const body = req.body || {};

  const providedSecret = String(req.query.secret || body.secret || "").trim();

  if (!WARMUP_SECRET) {
    return res.status(500).json({
      ok: false,
      error: "WARMUP_SECRET is not configured"
    });
  }

  if (providedSecret !== WARMUP_SECRET) {
    return res.status(403).json({
      ok: false,
      error: "Forbidden"
    });
  }

  const type = normalizeWarmupType(req.query.type || body.type || "all");
  const locationFilter = String(req.query.location || body.location || "").trim();
  const directionFilter = String(req.query.direction || body.direction || "").trim();
  const runInBackground =
    String(req.query.background || body.background || "").trim() === "1";

  try {
    const startedAt = Date.now();

    if (runInBackground) {
      warmCanadaAudio(type, locationFilter, directionFilter)
        .then((results) => {
          console.log("Warm Canada audio background completed:", {
            type,
            location: locationFilter || "all",
            tookMs: Date.now() - startedAt,
            count: results?.length || 0
          });
        })
        .catch((error) => {
          console.error("Warm Canada audio background failed:", error.message);
        });

      return res.json({
        ok: true,
        started: true,
        background: true,
        type,
        location: locationFilter || "all",
        tookMs: Date.now() - startedAt
      });
    }

    const results = await warmCanadaAudio(type, locationFilter, directionFilter);

    return res.json({
      ok: true,
      background: false,
      type,
      location: locationFilter || "all",
      tookMs: Date.now() - startedAt,
      results
    });
  } catch (error) {
    console.error("WARM-CANADA-AUDIO error:", error.message);

    return res.status(500).json({
      ok: false,
      type,
      location: locationFilter || "all",
      error: error.message
    });
  }
});

app.all("/warm-us-audio", async (req, res) => {
  const body = req.body || {};

  const providedSecret = String(req.query.secret || body.secret || "").trim();

  if (!WARMUP_SECRET) {
    return res.status(500).json({
      ok: false,
      error: "WARMUP_SECRET is not configured"
    });
  }

  if (providedSecret !== WARMUP_SECRET) {
    return res.status(403).json({
      ok: false,
      error: "Forbidden"
    });
  }

  const type = normalizeWarmupType(req.query.type || body.type || "all");
  const locationFilter = String(req.query.location || body.location || "").trim();
  const runInBackground =
    String(req.query.background || body.background || "").trim() === "1";

  try {
    const startedAt = Date.now();

    if (runInBackground) {
      warmUsAudio(type, locationFilter)
        .then((results) => {
          console.log("Warm U.S. audio background completed:", {
            type,
            location: locationFilter || "all",
            tookMs: Date.now() - startedAt,
            count: results?.length || 0
          });
        })
        .catch((error) => {
          console.error("Warm U.S. audio background failed:", error.message);
        });

      return res.json({
        ok: true,
        started: true,
        background: true,
        type,
        location: locationFilter || "all",
        tookMs: Date.now() - startedAt
      });
    }

    const results = await warmUsAudio(type, locationFilter);

    return res.json({
      ok: true,
      background: false,
      type,
      location: locationFilter || "all",
      tookMs: Date.now() - startedAt,
      results
    });
  } catch (error) {
    console.error("WARM-US-AUDIO error:", error.message);

    return res.status(500).json({
      ok: false,
      type,
      location: locationFilter || "all",
      error: error.message
    });
  }
});

app.all("/warm-prices", async (req, res) => {
  const body = req.body || {};
  const providedSecret = String(req.query.secret || body.secret || "").trim();
  if (!WARMUP_SECRET) return res.status(500).json({ ok: false, error: "WARMUP_SECRET is not configured" });
  if (providedSecret !== WARMUP_SECRET) return res.status(403).json({ ok: false, error: "Forbidden" });

  const startedAt = Date.now();
  const results = await warmPrices();
  const ok = Object.values(results).every((r) => r.ok);
  console.log("WARM PRICES", { ok, tookMs: Date.now() - startedAt, results });
  // 200 even if one source failed, so the cron job is not disabled for one
  // slow website; the failure is in the log and in "results".
  return res.json({ ok, tookMs: Date.now() - startedAt, results });
});

app.get("/voice", (req, res) => {
  const twiml = new VoiceResponse();
  say(twiml, "Weather and Info Line is running. Please call the phone number to use the interactive menu.");
  res.type("text/xml").send(twiml.toString());
});

app.post("/voice", async (req, res) => {
  const twiml = new VoiceResponse();
  try {
    clearCallState(req);
    setUnitPreference(req, "C");
    const greeting = getGreetingForTime("America/Toronto");

    sayOrPlayGlobalAudio(
      twiml,
      greetingAudioKey(greeting),
      `${greeting}.`
    );

    buildRootMenuInto(twiml, req);
    return res.type("text/xml").send(twiml.toString());
  } catch (error) {
    console.error("VOICE route error:", error.message);
    say(twiml, "Sorry, an application error occurred. Please try again.");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/root-menu-prompt", async (req, res) => {
  const noInputTwiml = trackNoInputOrContinue(req, "root-menu");
  if (noInputTwiml) {
    return res.type("text/xml").send(noInputTwiml.toString());
  }

  const twiml = await buildStateTwiml(req, "root-menu");
  res.type("text/xml").send(twiml.toString());
});

app.post("/root-menu", async (req, res) => {
  const choice = parseRootMenuChoice(req);
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  try {
    if (choice === "1") {
      const locationTwiml = await buildStateTwiml(req, "location-menu");
      return res.type("text/xml").send(locationTwiml.toString());
    }

    if (choice === "2") {
      const exchangeTwiml = await buildStateTwiml(req, "exchange-menu");
      return res.type("text/xml").send(exchangeTwiml.toString());
    }

    if (choice === "3") {
      if (metalsOn() || gasOn()) {
        const metalsTwiml = await buildStateTwiml(req, "metals-menu");
        return res.type("text/xml").send(metalsTwiml.toString());
      }
      say(twiml, "That feature is not available yet.");
      twiml.redirect({ method: "POST" }, "/root-menu-prompt");
      return res.type("text/xml").send(twiml.toString());
    }

    if (choice === "4") {
      const borderTwiml = borderMenuTwiml();
      return res.type("text/xml").send(borderTwiml.toString());
    }

    if (choice === "9") {
      const voicemailTwiml = await buildStateTwiml(req, "voicemail", { push: false });
      return res.type("text/xml").send(voicemailTwiml.toString());
    }

    say(twiml, "I did not understand that choice.");
    twiml.redirect({ method: "POST" }, "/root-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  } catch (error) {
    console.error("ROOT-MENU route error:", error.message);
    say(twiml, "Sorry, an application error occurred. Please try again.");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/border-menu-prompt", async (req, res) => {
  const twiml = borderMenuTwiml();
  res.type("text/xml").send(twiml.toString());
});

app.post("/border-menu", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  try {
    if (isBackKey(req)) {
      twiml.redirect({ method: "POST" }, "/root-menu-prompt");
      return res.type("text/xml").send(twiml.toString());
    }

    const direction = parseBorderDirectionChoice(req);

    if (!direction) {
      say(twiml, "I did not understand that choice.");
      twiml.redirect({ method: "POST" }, "/border-menu-prompt");
      return res.type("text/xml").send(twiml.toString());
    }

    setBorderDirection(req, direction);

    const submenuTwiml = new VoiceResponse();
    buildBorderSubmenuInto(submenuTwiml, direction);

    return res.type("text/xml").send(submenuTwiml.toString());
  } catch (error) {
    console.error(error);
    say(twiml, "Sorry, I could not retrieve border information.");
    twiml.redirect({ method: "POST" }, "/border-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/border-submenu-prompt", async (req, res) => {
  const twiml = new VoiceResponse();
  const direction = getBorderDirection(req) || "canada";
  buildBorderSubmenuInto(twiml, direction);
  res.type("text/xml").send(twiml.toString());
});

app.post("/border-submenu", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  try {
    if (isBackKey(req)) {
      twiml.redirect({ method: "POST" }, "/border-menu-prompt");
      return res.type("text/xml").send(twiml.toString());
    }

    const direction = getBorderDirection(req);
    const type = parseBorderTypeChoice(req);

    if (!direction || !type) {
      say(twiml, "I did not understand that choice.");
      twiml.redirect({ method: "POST" }, "/border-submenu-prompt");
      return res.type("text/xml").send(twiml.toString());
    }

    let choice = "";

    if (direction === "canada" && type === "official") choice = "official_into_canada";
    if (direction === "canada" && type === "live") choice = "live_into_canada";
    if (direction === "us" && type === "official") choice = "official_into_us";
    if (direction === "us" && type === "live") choice = "live_into_us";

    const result = await fetchBorderWait(choice);
    const speech = buildBorderSpeech(result);

    setLastPlayback(req, {
      type: "border",
      speech,
      borderDirection: direction,
      borderChoice: choice
    });

    if (choice === "official_into_canada" || choice === "official_into_us") {
      const audioDecision = getCanadaAudioDecision(
        GLOBAL_AUDIO_LOCATION,
        borderOfficialAudioKey(choice),
        speech
      );

      if (audioDecision.mode === "play" && audioDecision.url) {
        return res.type("text/xml").send(playbackAudioWithStarTwiml(audioDecision.url));
      }
    }

    const playbackTwiml = playbackWithStarTwiml(speech);
    return res.type("text/xml").send(playbackTwiml);
  } catch (error) {
    console.error(error);
    say(twiml, "Sorry, I could not retrieve border information.");
    twiml.redirect({ method: "POST" }, "/border-submenu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/main-menu", async (req, res) => {
  const twiml = new VoiceResponse();
  try {
    await buildMainMenuResponse(req, twiml);
    const history = getMenuHistory(req);
    if (!history.length || history[history.length - 1] !== "main-menu") pushMenuHistory(req, "main-menu");
    return res.type("text/xml").send(twiml.toString());
  } catch (error) {
    console.error("MAIN-MENU route error:", error.message);
    say(twiml, "Sorry, an application error occurred. Please try again.");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/location-menu-prompt", async (req, res) => {
  const twiml = await buildStateTwiml(req, "location-menu");
  res.type("text/xml").send(twiml.toString());
});

app.post("/us-location-menu-prompt", async (req, res) => {
  const twiml = await buildStateTwiml(req, "us-location-menu");
  res.type("text/xml").send(twiml.toString());
});

app.post("/catskills-menu-prompt", async (req, res) => {
  const twiml = await buildStateTwiml(req, "catskills-menu");
  res.type("text/xml").send(twiml.toString());
});

app.post("/exchange-menu-prompt", async (req, res) => {
  const twiml = await buildStateTwiml(req, "exchange-menu");
  res.type("text/xml").send(twiml.toString());
});

app.post("/exchange-amount-prompt", async (req, res) => {
  const twiml = await buildStateTwiml(req, "exchange-amount", { push: false });
  res.type("text/xml").send(twiml.toString());
});

app.post("/set-location-choice", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const choice = parseLocationChoice(req);
  console.log("SET-LOCATION-CHOICE choice:", choice, "digits:", getDigits(req));

  if (choice === "9") {
    const voiceTwiml = await buildStateTwiml(req, "voicemail", { push: false });
    return res.type("text/xml").send(voiceTwiml.toString());
  }

  if (choice === "4") {
    const usTwiml = await buildStateTwiml(req, "us-location-menu");
    return res.type("text/xml").send(usTwiml.toString());
  }

  if (!choice || !PRESET_LOCATIONS[choice]) {
    say(twiml, "I did not understand that location choice.");
    const menuTwiml = await buildStateTwiml(req, "location-menu", { push: false });
    return res.type("text/xml").send(menuTwiml.toString());
  }
  
  const selectedLocation = PRESET_LOCATIONS[choice];

  saveTemporaryLocationForCall(req, selectedLocation);
  clearPendingLocationChoice(req);
  pushMenuHistory(req, "main-menu");
  setMenuState(req, "main-menu");

  if (selectedLocation?.country === "CA") {
    buildCanadaMainMenuInto(twiml, selectedLocation);
  } else {
    buildMainMenuInto(twiml, selectedLocation.label);
  }

  return res.type("text/xml").send(twiml.toString());
  saveTemporaryLocationForCall(req, PRESET_LOCATIONS[choice]);
});

app.post("/set-us-location-choice", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const choice = parseUSLocationChoice(req);
  console.log("SET-US-LOCATION-CHOICE choice:", choice, "digits:", getDigits(req));

  if (choice === "6") {
    const catskillsTwiml = await buildStateTwiml(req, "catskills-menu");
    return res.type("text/xml").send(catskillsTwiml.toString());
  }

  if (!choice || !US_LOCATIONS[choice]) {
    say(twiml, "I did not understand that location choice.");
    const menuTwiml = await buildStateTwiml(req, "us-location-menu", { push: false });
    return res.type("text/xml").send(menuTwiml.toString());
  }

  saveTemporaryLocationForCall(req, US_LOCATIONS[choice]);
  clearPendingLocationChoice(req);
  pushMenuHistory(req, "main-menu");
  setMenuState(req, "main-menu");
  buildMainMenuInto(twiml, US_LOCATIONS[choice].label);
  return res.type("text/xml").send(twiml.toString());
});

app.post("/set-catskills-location-choice", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const choice = parseCatskillsLocationChoice(req);
  console.log("SET-CATSKILLS-LOCATION-CHOICE choice:", choice, "digits:", getDigits(req));

  if (!choice || !CATSKILLS_LOCATIONS[choice]) {
    say(twiml, "I did not understand that Catskills location choice.");
    const menuTwiml = await buildStateTwiml(req, "catskills-menu", { push: false });
    return res.type("text/xml").send(menuTwiml.toString());
  }

  saveTemporaryLocationForCall(req, CATSKILLS_LOCATIONS[choice]);
  clearPendingLocationChoice(req);
  pushMenuHistory(req, "main-menu");
  setMenuState(req, "main-menu");
  buildMainMenuInto(twiml, CATSKILLS_LOCATIONS[choice].label);
  return res.type("text/xml").send(twiml.toString());
});

app.post("/set-exchange-choice", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  if (exchangeV2On()) {
    const digit = getDigits(req);
    try {
      if (digit === "1" || digit === "2") {
        const pair = digit === "1" ? { from: "USD", to: "CAD" } : { from: "CAD", to: "USD" };
        setExchangeSelection(req, await buildExchangeV2Selection(pair.from, pair.to, "exchange-menu"));
        logUsage(req, "Exchange", exchangePairLabel(pair.from, pair.to));
        const amountTwiml = await buildStateTwiml(req, "exchange-amount", { push: false });
        return res.type("text/xml").send(amountTwiml.toString());
      }

      const code = EXCHANGE_V2_MENU_CURRENCIES[digit];
      if (code) {
        setExchangeCurrency(req, code);
        const currencyTwiml = await buildStateTwiml(req, "exchange-currency-menu");
        return res.type("text/xml").send(currencyTwiml.toString());
      }
    } catch (error) {
      if (digit === "1" || digit === "2") {
        logUsage(req, "Exchange", `${digit === "1" ? exchangePairLabel("USD", "CAD") : exchangePairLabel("CAD", "USD")} (not available)`);
      }
      console.error("SET-EXCHANGE-CHOICE v2 error:", error.message);
      say(twiml, "Sorry, I could not retrieve the exchange rate right now.");
      twiml.redirect({ method: "POST" }, "/exchange-menu-prompt");
      return res.type("text/xml").send(twiml.toString());
    }

    say(twiml, "I did not understand that exchange choice.");
    twiml.redirect({ method: "POST" }, "/exchange-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }

  const selection = parseExchangeChoice(req);

  if (!selection) {
    say(twiml, "I did not understand that exchange choice.");
    const menuTwiml = await buildStateTwiml(req, "exchange-menu", { push: false });
    return res.type("text/xml").send(menuTwiml.toString());
  }

  try {
    const ratePayload = await fetchExchangeRate(selection.from, selection.to);

    setExchangeSelection(req, {
      from: selection.from,
      to: selection.to,
      rate: ratePayload.rate,
      asOfTime: exchangeAsOfTime("America/Toronto")
    });

    const amountTwiml = await buildStateTwiml(req, "exchange-amount", { push: false });
    return res.type("text/xml").send(amountTwiml.toString());
  } catch (error) {
    console.error("SET-EXCHANGE-CHOICE error:", error.message);
    say(twiml, "Sorry, I could not retrieve the exchange rate right now.");
    twiml.redirect({ method: "POST" }, "/exchange-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }
});

// --- New options: exchange currency submenu, gold/silver/Bitcoin, gas -------

app.post("/exchange-currency-menu-prompt", async (req, res) => {
  const noInputTwiml = trackNoInputOrContinue(req, "exchange-currency-menu");
  if (noInputTwiml) return res.type("text/xml").send(noInputTwiml.toString());
  const twiml = await buildStateTwiml(req, "exchange-currency-menu", { push: false });
  res.type("text/xml").send(twiml.toString());
});

app.post("/set-exchange-currency-choice", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const code = getExchangeCurrency(req);
  const pair = code ? exchangeCurrencyPairs(code)[getDigits(req)] : null;

  if (!pair) {
    say(twiml, "I did not understand that choice.");
    twiml.redirect({ method: "POST" }, "/exchange-currency-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }

  try {
    setExchangeSelection(req, await buildExchangeV2Selection(pair.from, pair.to, "exchange-currency-menu"));
    logUsage(req, "Exchange", exchangePairLabel(pair.from, pair.to));
    const amountTwiml = await buildStateTwiml(req, "exchange-amount", { push: false });
    return res.type("text/xml").send(amountTwiml.toString());
  } catch (error) {
    logUsage(req, "Exchange", `${exchangePairLabel(pair.from, pair.to)} (not available)`);
    console.error("SET-EXCHANGE-CURRENCY-CHOICE error:", error.message);
    say(twiml, "Sorry, I could not retrieve the exchange rate right now.");
    twiml.redirect({ method: "POST" }, "/exchange-currency-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/metals-menu-prompt", async (req, res) => {
  const noInputTwiml = trackNoInputOrContinue(req, "metals-menu");
  if (noInputTwiml) return res.type("text/xml").send(noInputTwiml.toString());
  const twiml = await buildStateTwiml(req, "metals-menu", { push: false });
  res.type("text/xml").send(twiml.toString());
});

app.post("/metals-menu", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const digit = getDigits(req);
  try {
    if (digit === "1" && metalsOn()) {
      const speech = await buildMetalsSpeech();
      logUsage(req, "Gold and silver");
      return res.type("text/xml").send(speakPriceTwiml(req, speech));
    }
    if (digit === "2" && metalsOn()) {
      const speech = await buildBitcoinSpeech();
      logUsage(req, "Bitcoin");
      return res.type("text/xml").send(speakPriceTwiml(req, speech));
    }
    if (digit === "3" && gasOn()) {
      const gasTwiml = await buildStateTwiml(req, "gas-menu");
      return res.type("text/xml").send(gasTwiml.toString());
    }
    if (digit === "4") {
      // Stocks: announced, not built yet (needs a paid licence for public use).
      logUsage(req, "Stocks (coming soon)");
      say(twiml, "Stock prices are coming soon.");
      twiml.redirect({ method: "POST" }, "/metals-menu-prompt");
      return res.type("text/xml").send(twiml.toString());
    }
  } catch (error) {
    logUsage(req, digit === "2" ? "Bitcoin" : "Gold and silver", "(not available)");
    console.error("METALS-MENU error:", error.message);
    say(twiml, "Sorry, I could not retrieve that price right now.");
    twiml.redirect({ method: "POST" }, "/metals-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }

  say(twiml, "I did not understand that choice.");
  twiml.redirect({ method: "POST" }, "/metals-menu-prompt");
  return res.type("text/xml").send(twiml.toString());
});

app.post("/gas-menu-prompt", async (req, res) => {
  const noInputTwiml = trackNoInputOrContinue(req, "gas-menu");
  if (noInputTwiml) return res.type("text/xml").send(noInputTwiml.toString());
  const twiml = await buildStateTwiml(req, "gas-menu", { push: false });
  res.type("text/xml").send(twiml.toString());
});

app.post("/gas-menu", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const digit = getDigits(req);
  try {
    if (digit === "1") {
      const speech = await buildGasMontrealSpeech();
      logUsage(req, "Gas Montreal");
      return res.type("text/xml").send(speakPriceTwiml(req, speech));
    }
    if (digit === "2") {
      const speech = await buildGasNewYorkSpeech();
      logUsage(req, "Gas New York");
      return res.type("text/xml").send(speakPriceTwiml(req, speech));
    }
  } catch (error) {
    logUsage(req, digit === "2" ? "Gas New York" : "Gas Montreal", "(not available)");
    console.error("GAS-MENU error:", error.message);
    say(twiml, "Sorry, gas prices are not available right now.");
    twiml.redirect({ method: "POST" }, "/gas-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }

  say(twiml, "I did not understand that choice.");
  twiml.redirect({ method: "POST" }, "/gas-menu-prompt");
  return res.type("text/xml").send(twiml.toString());
});

app.post("/forecast-menu", async (req, res) => {
  try {
    if (isBackKey(req)) {
      const backTwiml = await goBackOneMenu(req);
      return res.type("text/xml").send(backTwiml.toString());
    }
    const twiml = await buildStateTwiml(req, "forecast-menu");
    return res.type("text/xml").send(twiml.toString());
  } catch (error) {
    const twiml = new VoiceResponse();
    console.error("FORECAST-MENU error:", error.message);
    speakWeatherError(twiml, error, "Sorry, I could not retrieve that forecast.");
    twiml.redirect({ method: "POST" }, "/main-menu");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/menu", async (req, res) => {
  const choice = parseMainMenuChoice(req);
  const location = getActiveLocation(req);
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  console.log("MENU CallSid:", req.body.CallSid, "From:", req.body.From);
  console.log("MENU choice:", choice, "digits:", getDigits(req));
  console.log("MENU active location:", location);

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  if (!location) {
    const locationTwiml = await buildStateTwiml(req, "location-menu");
    return res.type("text/xml").send(locationTwiml.toString());
  }

  try {
    if (choice === "1") {
      const forecastTwiml = await buildStateTwiml(req, "forecast-menu");
      return res.type("text/xml").send(forecastTwiml.toString());
    }

    if (choice === "2") {
      setLastPlayback(req, { type: "hourly", hours: 12 });
      const playbackTwiml = await buildStateTwiml(req, "playback", { push: false });
      return res.type("text/xml").send(
        typeof playbackTwiml === "string" ? playbackTwiml : playbackTwiml.toString()
      );
    }

    if (choice === "3") {
      setLastPlayback(req, { type: "current" });
      const playbackTwiml = await buildStateTwiml(req, "playback", { push: false });
      return res.type("text/xml").send(
        typeof playbackTwiml === "string" ? playbackTwiml : playbackTwiml.toString()
      );
    }

    say(twiml, "I did not understand that choice.");
    twiml.redirect({ method: "POST" }, "/main-menu");
    return res.type("text/xml").send(twiml.toString());
  } catch (error) {
    console.error("MENU weather error:", error.message);
    speakWeatherError(twiml, error, "Sorry, I could not retrieve the weather right now. Please try again later.");
    twiml.redirect({ method: "POST" }, "/main-menu");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/forecast-day", async (req, res) => {
  const location = getActiveLocation(req);
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  console.log("FORECAST-DAY CallSid:", req.body.CallSid, "From:", req.body.From);
  console.log("FORECAST-DAY active location:", location, "digits:", getDigits(req));

  if (isBackKey(req)) {
    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  if (!location) {
    const locationTwiml = await buildStateTwiml(req, "location-menu");
    return res.type("text/xml").send(locationTwiml.toString());
  }

  try {
    const forecast = await fetchForecast(location);
    const selected = parseForecastDayChoice(req);

    if (selected === "all") {
      setLastPlayback(req, { type: "all7", speechRate: "94%" });
      const playbackTwiml = await buildStateTwiml(req, "playback", { push: false });
      return res.type("text/xml").send(
        typeof playbackTwiml === "string" ? playbackTwiml : playbackTwiml.toString()
      );
    }

    if (selected < 0) {
      say(twiml, "I did not understand the forecast day.");
      const forecastTwiml = await buildStateTwiml(req, "forecast-menu", { push: false });
      return res.type("text/xml").send(forecastTwiml.toString());
    }

    if (location.country === "CA") {
      const groupCount = buildEcDailyGroups(forecast, location).length;
      if (selected >= groupCount) {
        say(twiml, "I did not understand the forecast day.");
        const forecastTwiml = await buildStateTwiml(req, "forecast-menu", { push: false });
        return res.type("text/xml").send(forecastTwiml.toString());
      }
    } else if (location.country === "US" && forecast?.source === "nws") {
      const groupCount = buildNwsDailyGroups(forecast, location).length;
      if (selected >= groupCount) {
        say(twiml, "I did not understand the forecast day.");
        const forecastTwiml = await buildStateTwiml(req, "forecast-menu", { push: false });
        return res.type("text/xml").send(forecastTwiml.toString());
     }
    } else if (selected > 6) {
      say(twiml, "I did not understand the forecast day.");
      const forecastTwiml = await buildStateTwiml(req, "forecast-menu", { push: false });
      return res.type("text/xml").send(forecastTwiml.toString());
    }

    setLastPlayback(req, { type: "daily", index: selected });
    const playbackTwiml = await buildStateTwiml(req, "playback", { push: false });
    return res.type("text/xml").send(
      typeof playbackTwiml === "string" ? playbackTwiml : playbackTwiml.toString()
    );
  } catch (error) {
    console.error("FORECAST-DAY error:", error.message);
    speakWeatherError(twiml, error, "Sorry, I could not retrieve that forecast.");
    twiml.redirect({ method: "POST" }, "/main-menu");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/exchange-amount", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);

  try {
    const selection = getExchangeSelection(req);

    if (isBackKey(req)) {
      // New exchange: star goes back to the menu the rate was chosen from.
      if (selection?.v2 && selection.backState) {
        const backTwiml = await buildStateTwiml(req, selection.backState, { push: false });
        return res.type("text/xml").send(backTwiml.toString());
      }
      const backTwiml = await goBackOneMenu(req);
      return res.type("text/xml").send(backTwiml.toString());
    }

    if (!selection) {
      const menuTwiml = await buildStateTwiml(req, "exchange-menu");
      return res.type("text/xml").send(menuTwiml.toString());
    }

    const amountDigits = parseAmountDigits(req);
    const amount = Number(amountDigits);

    if (!amountDigits || !Number.isFinite(amount) || amount <= 0) {
      say(twiml, "I did not understand that amount.");
      const amountTwiml = await buildStateTwiml(req, "exchange-amount", { push: false });
      return res.type("text/xml").send(amountTwiml.toString());
    }

    const speech = selection.v2
      ? buildExchangeV2TotalSpeech(selection, amount)
      : buildExchangeTotalSpeech(selection, amount);

    setLastPlayback(req, {
      type: "exchange",
      speech
    });

    // New exchange: star during the result goes back to the menu it came from.
    if (selection.v2) setMenuState(req, "playback");

    const playbackTwiml = playbackWithStarTwiml(speech);
    return res.type("text/xml").send(playbackTwiml);
  } catch (error) {
    console.error("EXCHANGE-AMOUNT error:", error.message);
    say(twiml, "Sorry, I could not retrieve the exchange rate right now.");
    twiml.redirect({ method: "POST" }, "/exchange-menu-prompt");
    return res.type("text/xml").send(twiml.toString());
  }
});

app.post("/during-playback", async (req, res) => {
  const playback = getLastPlayback(req);
  resetNoInputCount(req);

  if (isBackKey(req)) {
    if (playback?.type === "border") {
      const twiml = new VoiceResponse();

      if (playback?.borderDirection) {
        setBorderDirection(req, playback.borderDirection);
        twiml.redirect({ method: "POST" }, "/border-submenu-prompt");
      } else {
        twiml.redirect({ method: "POST" }, "/border-menu-prompt");
      }

      return res.type("text/xml").send(twiml.toString());
    }

    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const afterTwiml = await buildStateTwiml(req, "after-prompt", { push: false });
  res.type("text/xml").send(afterTwiml.toString());
});

app.post("/after-prompt", async (req, res) => {
  const twiml = await buildStateTwiml(req, "after-prompt", { push: false });
  res.type("text/xml").send(twiml.toString());
});

app.post("/after", async (req, res) => {
  const twiml = new VoiceResponse();
  resetNoInputCount(req);
  const playback = getLastPlayback(req);

  console.log("AFTER Digits:", getDigits(req));

  if (isBackKey(req)) {
    if (playback?.type === "border") {
      if (playback?.borderDirection) {
        setBorderDirection(req, playback.borderDirection);
        twiml.redirect({ method: "POST" }, "/border-submenu-prompt");
      } else {
        twiml.redirect({ method: "POST" }, "/border-menu-prompt");
      }

      return res.type("text/xml").send(twiml.toString());
    }

    const backTwiml = await goBackOneMenu(req);
    return res.type("text/xml").send(backTwiml.toString());
  }

  const choice = parseAfterChoice(req);

  if (choice === "5") {
    // New price options and the new exchange go to the main menu (root);
    // the old exchange kept its old behaviour.
    if (
      playback?.type === "border" ||
      playback?.type === "prices" ||
      (playback?.type === "exchange" && exchangeV2On())
    ) {
      const rootTwiml = await buildStateTwiml(req, "root-menu", { push: false });
      return res.type("text/xml").send(rootTwiml.toString());
    }

    const mainTwiml = await buildStateTwiml(req, "main-menu", { push: false });
    return res.type("text/xml").send(mainTwiml.toString());
  }

  if (choice === "#") {
    const playbackTwiml = await buildStateTwiml(req, "playback", { push: false });
    return res.type("text/xml").send(
      typeof playbackTwiml === "string" ? playbackTwiml : playbackTwiml.toString()
    );
  }

  if (choice === "7" && playback && !isSimpleSpeechPlayback(playback)) {
    toggleUnitPreference(req);
    const playbackTwiml = await buildStateTwiml(req, "playback", { push: false });
    return res.type("text/xml").send(
      typeof playbackTwiml === "string" ? playbackTwiml : playbackTwiml.toString()
    );
  }

  say(twiml, "I did not understand that choice.");
  const afterTwiml = await buildStateTwiml(req, "after-prompt", { push: false });
  return res.type("text/xml").send(afterTwiml.toString());
});

app.post("/handle-recording", (req, res) => {
  const twiml = new VoiceResponse();
  const callSid = String(req.body.CallSid || "");
  const from = String(req.body.From || "");
  const to = String(req.body.To || "");
  const recordingUrl = String(req.body.RecordingUrl || "");
  const recordingDuration = String(req.body.RecordingDuration || "");

  console.log("HANDLE-RECORDING", { callSid, from, to, recordingUrl, recordingDuration });

  if (recordingUrl) {
    appendVoicemailRecord({
      callSid,
      from,
      to,
      recordingUrl,
      recordingDuration,
      createdAt: new Date().toISOString(),
      source: "action"
    });

    sayOrPlayGlobalAudio(
      twiml,
      "voicemail-saved",
      buildVoicemailSavedText()
    );
  } else {
    sayOrPlayGlobalAudio(
      twiml,
      "voicemail-no-message",
      buildVoicemailNoMessageText()
    );
  }

  twiml.redirect({ method: "POST" }, "/after-prompt");
  res.type("text/xml").send(twiml.toString());
});

app.post("/recording-status", (req, res) => {
  const callSid = String(req.body.CallSid || "");
  updateVoicemailRecord(callSid, {
    callSid,
    recordingSid: String(req.body.RecordingSid || ""),
    recordingUrl: String(req.body.RecordingUrl || ""),
    recordingStatus: String(req.body.RecordingStatus || ""),
    recordingDuration: String(req.body.RecordingDuration || ""),
    from: String(req.body.From || ""),
    to: String(req.body.To || ""),
    updatedAt: new Date().toISOString(),
    source: "recordingStatusCallback"
  });
  if (callSid) pendingLocationChoiceByCall.delete(callSid);
  res.status(204).send();
});

app.post("/call-ended", (req, res) => {
  clearCallState(req);
  res.status(204).send();
});

const port = process.env.PORT || 3000;
app.listen(port, () => {
  console.log(`Weather and exchange phone server running on port ${port}`);
});