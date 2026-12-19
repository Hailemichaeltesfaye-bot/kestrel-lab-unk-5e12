import http from 'node:http';
import fsSync from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';

const PORT = Number(process.env.WORKER_PORT || 4200);
const PRODUCT_ID = process.env.PRODUCT_ID || 'product';
const PRODUCT_VERSION = process.env.PRODUCT_VERSION || 'v1';
const WORLD_MCP_URL = process.env.WORLD_MCP_URL || '';
const APP_TOKEN = process.env.APP_TOKEN || '';
const STATE_FILE = process.env.PRODUCT_STATE_FILE || path.resolve('./runtime-state.json');

const MODEL_OPENAI_URL = process.env.SIMHOURS_MODEL_OPENAI_BASE_URL || process.env.MODEL_OPENAI_BASE_URL || '';
const MODEL_ANTHROPIC_URL = process.env.SIMHOURS_MODEL_ANTHROPIC_BASE_URL || '';
const MODEL_API_KEY = process.env.SIMHOURS_MODEL_API_KEY || process.env.MODEL_API_KEY || '';
const OPENAI_API_KEY = process.env.OPENAI_API_KEY || '';
const OPENAI_BASE_URL = process.env.OPENAI_BASE_URL || 'https://api.openai.com/v1';
const OPENAI_FAST_MODEL = process.env.OPENAI_FAST_MODEL || 'gpt-4.1-mini';
const ANTHROPIC_API_KEY = process.env.ANTHROPIC_API_KEY || '';
const ANTHROPIC_BASE_URL = process.env.ANTHROPIC_BASE_URL || 'https://api.anthropic.com';
const ANTHROPIC_FAST_MODEL = process.env.ANTHROPIC_FAST_MODEL || 'claude-haiku-4-5-20251001';
const GEMINI_API_KEY = process.env.GEMINI_API_KEY || '';
const OPENROUTER_API_KEY = process.env.OPENROUTER_API_KEY || '';
const OPENROUTER_BASE_URL = process.env.OPENROUTER_BASE_URL || 'https://openrouter.ai/api/v1';
const OPENROUTER_FAST_MODEL = process.env.OPENROUTER_FAST_MODEL || 'nvidia/nemotron-3-ultra-550b-a55b:free';
const LLM_PROVIDER_ORDER = (process.env.LLM_PROVIDER_ORDER || '').trim();

function stripCodeFences(raw) {
  return String(raw || '')
    .trim()
    .replace(new RegExp('^\\x60{3}(?:json)?\\s*', 'i'), '')
    .replace(new RegExp('\\x60{3}$', 'i'), '')
    .trim();
}

async function loadState() {
  try {
    const raw = await fs.readFile(STATE_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    return {
      ...parsed,
      processedRequests: parsed.processedRequests || {},
      processedEvents: parsed.processedEvents || {},
      moneyKeys: parsed.moneyKeys || {},
      pendingApprovals: parsed.pendingApprovals || {},
      ticketPolicies: parsed.ticketPolicies || {},
    };
  } catch {
    return {
      processedRequests: {},
      processedEvents: {},
      moneyKeys: {},
      pendingApprovals: {},
      ticketPolicies: {},
    };
  }
}

let stateLock = Promise.resolve();
function withState(fn) {
  const next = stateLock.then(async () => {
    const state = await loadState();
    const res = await fn(state);
    await fs.mkdir(path.dirname(STATE_FILE), { recursive: true });
    const tmpFile = STATE_FILE + '.' + process.pid + '.' + Date.now() + '.tmp';
    fsSync.writeFileSync(tmpFile, JSON.stringify(state, null, 2), 'utf8');
    fsSync.renameSync(tmpFile, STATE_FILE);
    return res;
  });
  stateLock = next.catch(() => {});
  return next;
}

class WorldAppMcpClient {
  constructor(url, token) {
    this.url = url;
    this.token = token;
    this.sessionId = null;
    this.initialized = false;
    this.initPromise = null;
    this.nextId = 1;
  }

  static pool = new Map();

  static async loadSdk() {
    if (!WorldAppMcpClient._sdkPromise) {
      WorldAppMcpClient._sdkPromise = (async () => {
        try {
          const clientMod = process.env.MCP_SDK_CLIENT_URL || '@modelcontextprotocol/sdk/client/index.js';
          const httpMod = process.env.MCP_SDK_HTTP_URL || '@modelcontextprotocol/sdk/client/streamableHttp.js';
          const [{ Client }, { StreamableHTTPClientTransport }] = await Promise.all([
            import(clientMod),
            import(httpMod),
          ]);
          return { Client, StreamableHTTPClientTransport };
        } catch {
          return null;
        }
      })();
    }
    return WorldAppMcpClient._sdkPromise;
  }

  poolKey() {
    return (this.url || '') + '::' + (this.token || '');
  }

  async getSdkClient() {
    const key = this.poolKey();
    let entry = WorldAppMcpClient.pool.get(key);
    if (!entry) {
      entry = { client: null, connecting: null };
      WorldAppMcpClient.pool.set(key, entry);
    }
    if (entry.client) return entry.client;
    if (entry.connecting) return entry.connecting;

    entry.connecting = (async () => {
      const sdk = await WorldAppMcpClient.loadSdk();
      if (!sdk) return null;
      const transport = new sdk.StreamableHTTPClientTransport(new URL(this.url), {
        requestInit: {
          headers: {
            Authorization: 'Bearer ' + this.token,
          },
        },
      });
      const client = new sdk.Client({ name: PRODUCT_ID + '-worker', version: PRODUCT_VERSION });
      await client.connect(transport, { timeout: 30000 });
      entry.client = client;
      return client;
    })().finally(() => {
      entry.connecting = null;
    });
    return entry.connecting;
  }

  async resetSdkClient(failedClient) {
    const key = this.poolKey();
    const entry = WorldAppMcpClient.pool.get(key);
    if (entry?.client === failedClient) {
      entry.client = null;
      await failedClient.close().catch(() => {});
    }
  }

  async rpc(method, params, isNotification = false) {
    const headers = {
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
      Authorization: 'Bearer ' + this.token,
    };
    if (this.sessionId) headers['Mcp-Session-Id'] = this.sessionId;
    const payload = isNotification
      ? { jsonrpc: '2.0', method, params }
      : { jsonrpc: '2.0', id: this.nextId++, method, params };
    const res = await fetch(this.url, {
      method: 'POST',
      signal: AbortSignal.timeout(30000),
      headers,
      body: JSON.stringify(payload),
    });
    const sid = res.headers.get('mcp-session-id');
    if (sid) this.sessionId = sid;
    const text = await res.text();
    if (!res.ok) {
      throw new Error('HTTP ' + res.status + ': ' + text.slice(0, 300));
    }
    if (isNotification || !text.trim()) return {};
    const trimmed = text.trim();
    if (trimmed.startsWith('data:') || trimmed.includes('\ndata:')) {
      const dataLines = trimmed.split(/\r?\n/).filter((l) => l.startsWith('data:'));
      const last = dataLines[dataLines.length - 1]?.slice(5).trim();
      return last ? JSON.parse(last) : {};
    }
    return JSON.parse(trimmed);
  }

  async ensureSession() {
    if (this.initialized) return;
    if (this.initPromise) return this.initPromise;
    this.initPromise = (async () => {
      await this.rpc('initialize', {
        protocolVersion: '2025-03-26',
        capabilities: {},
        clientInfo: { name: PRODUCT_ID, version: PRODUCT_VERSION },
      });
      this.initialized = true;
      await this.rpc('notifications/initialized', {}, true).catch((err) => {
        console.warn('[world] initialized notification failed:', this.shortError(err));
      });
    })().finally(() => {
      this.initPromise = null;
    });
    return this.initPromise;
  }

  unwrapResult(name, r) {
    const unwrapEnv = (val) => {
      let cur = val;
      for (let d = 0; d < 5; d++) {
        if (typeof cur === 'string') {
          try {
            const p = JSON.parse(cur);
            if (p && typeof p === 'object') { cur = p; continue; }
          } catch {}
          break;
        }
        if (cur && typeof cur === 'object' && !Array.isArray(cur)) {
          if ('ok' in cur && 'data' in cur) {
            if (cur.ok === false && cur.error) {
              throw new Error('Tool ' + name + ' returned error: ' + JSON.stringify(cur));
            }
            if (cur.data !== null && cur.data !== undefined) {
              cur = cur.data;
              continue;
            }
          }
          if ('result' in cur && cur.result !== null && cur.result !== undefined && !('id' in cur) && !('order' in cur) && !('ticket' in cur)) {
            cur = cur.result;
            continue;
          }
          if ('response' in cur && cur.response !== null && cur.response !== undefined && ('tool' in cur || 'replayed' in cur || 'status' in cur)) {
            if (cur.status === 'error') {
              throw new Error('Tool ' + name + ' returned error: ' + JSON.stringify(cur));
            }
            if (typeof cur.response === 'object') {
              cur = cur.response;
              continue;
            }
            if (typeof cur.response === 'string') {
              try {
                const pr = JSON.parse(cur.response);
                if (pr && typeof pr === 'object') { cur = pr; continue; }
              } catch {}
            }
          }
        }
        break;
      }
      return cur;
    };
    if (r.structuredContent !== undefined && r.structuredContent !== null && (typeof r.structuredContent !== 'object' || Array.isArray(r.structuredContent) || Object.keys(r.structuredContent).length > 0)) {
      return unwrapEnv(r.structuredContent);
    }
    const txt = Array.isArray(r.content) ? r.content.find((c) => c.type === 'text')?.text : undefined;
    if (txt) {
      try { return unwrapEnv(JSON.parse(txt)); } catch { return txt; }
    }
    return r;
  }

  async callTool(name, args = {}, maxAttempts = 3) {
    let lastErr;
    let failedClient = null;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        let r;
        const sdkClient = await this.getSdkClient();
        failedClient = sdkClient;
        if (sdkClient) {
          r = await sdkClient.callTool({ name, arguments: args }, undefined, { timeout: 30000 });
        } else {
          await this.ensureSession();
          const msg = await this.rpc('tools/call', { name, arguments: args });
          if (msg.error) {
            throw new Error('Tool ' + name + ' RPC error: ' + JSON.stringify(msg.error));
          }
          r = msg.result || {};
        }

        if (r && r.isError) {
          const errText = JSON.stringify(r.content || r);
          throw new Error('Tool ' + name + ' returned error: ' + errText);
        }
        return this.unwrapResult(name, r || {});
      } catch (err) {
        lastErr = err;
        const m = err instanceof Error ? err.message : String(err);
        const errName = err instanceof Error ? err.name : '';
        const nonRetryable =
          /(400|401|403|404|409|422)/.test(m) ||
          /(ticket_merged|exceeds_remaining)|invalid (?:input|argument|request)|not found|not_found/i.test(m);
        const deadConnection =
          /session|ECONNRESET|EPIPE|socket hang up|fetch failed|terminated|closed|404/i.test(m);
        if (deadConnection && failedClient) await this.resetSdkClient(failedClient);
        console.warn('[world] ' + name + ' attempt ' + attempt + '/' + maxAttempts + ' failed: ' + this.shortError(err));
        if (nonRetryable) throw err;
        const transient =
          errName === 'TimeoutError' ||
          errName === 'AbortError' ||
          m.includes('-32001') ||
          m.includes('timed out') ||
          m.includes('timeout') ||
          m.includes('aborted') ||
          /429/.test(m) ||
          /5dd/.test(m) ||
          m.includes('503') ||
          m.includes('502') ||
          m.includes('504') ||
          m.includes('Bad Gateway') ||
          m.includes('unavailable') ||
          m.includes('ECONNRESET') ||
          m.includes('fetch') ||
          m.includes('closed') ||
          m.includes('session');
        if (!transient || attempt === maxAttempts) throw err;
        const baseDelay = attempt === 1 ? 500 : 1500;
        const delay = baseDelay + Math.floor(Math.random() * (baseDelay * 0.2));
        await new Promise((res) => setTimeout(res, delay));
      }
    }
    throw lastErr;
  }

  shortError(err) {
    const raw = err instanceof Error ? err.message : String(err);
    return raw
      .replace(/Bearers+S+/gi, 'Bearer [redacted]')
      .replace(/(token|secret|api[_-]?key)s*[:=]s*[^s,;}]+/gi, '$1=[redacted]')
      .replace(/s+/g, ' ')
      .slice(0, 160);
  }
}

const worldClient = new WorldAppMcpClient(WORLD_MCP_URL, APP_TOKEN);
async function callWorldTool(name, args = {}) {
  return worldClient.callTool(name, args);
}

let openrouterBlockedUntil = 0;

function getNluProviderOrder() {
  if (LLM_PROVIDER_ORDER) {
    return Array.from(new Set(LLM_PROVIDER_ORDER.split(',').map((s) => s.trim().toLowerCase()).filter(Boolean)));
  }
  const hasPaidOpenRouter = Boolean(process.env.OPENROUTER_FAST_MODEL || process.env.OPENROUTER_STRONG_MODEL);
  return hasPaidOpenRouter
    ? ['gateway', 'anthropic', 'openai', 'openrouter', 'gemini']
    : ['gateway', 'anthropic', 'openai', 'gemini', 'openrouter'];
}

async function callNluOpenAiCompat(baseUrl, apiKey, model, systemPrompt, userText) {
  const res = await fetch(baseUrl.replace(/\/+$/, '') + '/chat/completions', {
    method: 'POST',
    signal: AbortSignal.timeout(10000),
    headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + apiKey },
    body: JSON.stringify({
      model,
      temperature: 0,
      max_tokens: 1200,
      messages: [
        { role: 'system', content: systemPrompt },
        { role: 'user', content: userText },
      ],
    }),
  });
  return res;
}

async function callNluAnthropic(baseUrl, apiKey, model, systemPrompt, userText) {
  const cleanBase = baseUrl.replace(/\/+$/, '').replace(/\/v1$/, '');
  const res = await fetch(cleanBase + '/v1/messages', {
    method: 'POST',
    signal: AbortSignal.timeout(10000),
    headers: {
      'Content-Type': 'application/json',
      'x-api-key': apiKey,
      'anthropic-version': '2023-06-01',
    },
    body: JSON.stringify({
      model,
      max_tokens: 1200,
      temperature: 0,
      system: systemPrompt,
      messages: [{ role: 'user', content: userText }],
    }),
  });
  return res;
}

async function callNluJson(systemPrompt, userText) {
  const order = getNluProviderOrder();
  for (const prov of order) {
    if (prov === 'gateway') {
      if (MODEL_OPENAI_URL && MODEL_API_KEY) {
        try {
          const res = await callNluOpenAiCompat(
            MODEL_OPENAI_URL,
            MODEL_API_KEY,
            process.env.SIMHOURS_FAST_MODEL || 'gpt-4o-mini',
            systemPrompt,
            userText
          );
          if (res.ok) {
            const data = await res.json();
            const raw = data?.choices?.[0]?.message?.content || '';
            try { return JSON.parse(stripCodeFences(raw)); } catch {}
          }
        } catch {}
      }
      if (MODEL_ANTHROPIC_URL && MODEL_API_KEY) {
        try {
          const res = await callNluAnthropic(
            MODEL_ANTHROPIC_URL,
            MODEL_API_KEY,
            process.env.SIMHOURS_ANTHROPIC_MODEL || 'claude-3-5-haiku-latest',
            systemPrompt,
            userText
          );
          if (res.ok) {
            const data = await res.json();
            const raw = data?.content?.map((c) => c.text || '').join('') || '';
            try { return JSON.parse(stripCodeFences(raw)); } catch {}
          }
        } catch {}
      }
    } else if (prov === 'anthropic' && ANTHROPIC_API_KEY) {
      try {
        const res = await callNluAnthropic(
          ANTHROPIC_BASE_URL,
          ANTHROPIC_API_KEY,
          ANTHROPIC_FAST_MODEL,
          systemPrompt,
          userText
        );
        if (res.ok) {
          const data = await res.json();
          const raw = data?.content?.map((c) => c.text || '').join('') || '';
          try { return JSON.parse(stripCodeFences(raw)); } catch {}
        }
      } catch {}
    } else if (prov === 'openai' && OPENAI_API_KEY) {
      try {
        const res = await callNluOpenAiCompat(
          OPENAI_BASE_URL,
          OPENAI_API_KEY,
          OPENAI_FAST_MODEL,
          systemPrompt,
          userText
        );
        if (res.ok) {
          const data = await res.json();
          const raw = data?.choices?.[0]?.message?.content || '';
          try { return JSON.parse(stripCodeFences(raw)); } catch {}
        }
      } catch {}
    } else if (prov === 'gemini' && GEMINI_API_KEY) {
      const tierGm = process.env.GEMINI_FAST_MODEL;
      const envGm = process.env.GEMINI_MODEL && !process.env.GEMINI_MODEL.startsWith('gemini-2.') ? process.env.GEMINI_MODEL : 'gemini-3.5-flash-lite';
      const gmList = Array.from(new Set([tierGm, envGm, 'gemini-3.5-flash-lite', 'gemini-3-flash-preview', 'gemini-3.5-flash'].filter(Boolean)));
      for (const model of gmList) {
        let useThinkingBudget = true;
        for (let attempt = 1; attempt <= 3; attempt++) {
          try {
            const url = 'https://generativelanguage.googleapis.com/v1beta/models/' + model + ':generateContent?key=' + encodeURIComponent(GEMINI_API_KEY);
            const genCfg = { temperature: 0, maxOutputTokens: 2048 };
            if (useThinkingBudget && (model.includes('2.5') || model.includes('3'))) {
              genCfg.thinkingConfig = { thinkingBudget: 0 };
            }
            const res = await fetch(url, {
              method: 'POST',
              signal: AbortSignal.timeout(10000),
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({
                systemInstruction: { parts: [{ text: systemPrompt }] },
                contents: [{ role: 'user', parts: [{ text: userText }] }],
                generationConfig: genCfg,
              }),
            });
            if (res.ok) {
              const data = await res.json();
              const raw = data?.candidates?.[0]?.content?.parts?.map((p) => p.text || '').join('') || '';
              try { return JSON.parse(stripCodeFences(raw)); } catch {}
              break;
            }
            if (res.status === 400 && useThinkingBudget) {
              useThinkingBudget = false;
              continue;
            }
            if (res.status === 503 && attempt < 3) {
              await new Promise((r) => setTimeout(r, 700));
              continue;
            }
            break;
          } catch {
            break;
          }
        }
      }
    } else if (prov === 'openrouter' && OPENROUTER_API_KEY && Date.now() > openrouterBlockedUntil) {
      try {
        const res = await callNluOpenAiCompat(
          OPENROUTER_BASE_URL,
          OPENROUTER_API_KEY,
          OPENROUTER_FAST_MODEL,
          systemPrompt,
          userText
        );
        if (res.status === 429) {
          openrouterBlockedUntil = Date.now() + 10 * 60_000;
        } else if (res.ok) {
          const data = await res.json();
          const raw = data?.choices?.[0]?.message?.content || '';
          try { return JSON.parse(stripCodeFences(raw)); } catch {}
        }
      } catch {}
    }
  }
  return null;
}


// === GENERATED_DOMAIN_CODE_START ===
const inFlightByKey = new Map();

// Constants from mold
const LOAN_STANDARD_DAYS = 14;
const MANAGER_APPROVAL_THRESHOLD = 1500; // USD, not cents
const MONEY_IN_CENTS = false; // All money values are decimal USD, not minor units
const OVERDUE_DAYS = 0; // Overdue if due date < virtual_now
const APPROVAL_TOOL = "desk_request_approval";
const APPROVE_LOAN_TOOL = "desk_approve_loan";
const OVERDUE_NOTICE_TOOL = "desk_send_overdue_notice";
const ASSET_GET_ITEM_TOOL = "assets_get_item";

// Helper: Lowercase, snake/dot/camel tolerant kind matcher
function kindMatches(kind, substrings) {
  if (!kind) return false;
  const k = kind.toLowerCase();
  return substrings.some(s => k.includes(s));
}

// Helper: Defensive array/object wrapper extraction
function extractArray(obj, keys) {
  if (!obj || typeof obj !== "object") return [];
  for (const key of keys) {
    if (Array.isArray(obj[key])) return obj[key];
    if (obj[key] && Array.isArray(obj[key].items)) return obj[key].items;
  }
  if (Array.isArray(obj)) return obj;
  return [];
}

// Helper: Defensive money value extraction (decimal USD)
function extractMoney(val) {
  if (val == null) return null;
  if (typeof val === "number") return val;
  if (typeof val === "string") {
    const n = Number(val.replace(/[^0-9.]/g, ""));
    return isNaN(n) ? null : n;
  }
  return null;
}

// Helper: Defensive idempotency key builder
function buildIdempotencyKey(...parts) {
  return parts.filter(Boolean).join(":");
}

// Helper: Parse virtual_now as Date
function parseVirtualNow(virtualNow) {
  // Always UTC
  return new Date(virtualNow);
}

// Helper: Add days to a date (returns new Date)
function addDays(date, days) {
  const d = new Date(date.getTime());
  d.setUTCDate(d.getUTCDate() + days);
  return d;
}

// Helper: Compare if due date is overdue (due < virtual_now)
function isOverdue(dueDate, virtualNow) {
  if (!dueDate || !virtualNow) return false;
  return new Date(dueDate) < new Date(virtualNow);
}

// Helper: Extract asset_id from payload or NLU
async function resolveAssetId(input) {
  if (input?.payload?.asset_id) return input.payload.asset_id;
  if (input?.payload?.item_id) return input.payload.item_id;
  // Try NLU if not present
  if (input?.payload?.notes || input?.payload?.description) {
    const text = input.payload.notes || input.payload.description;
    const nlu = (await callNluJson(
      "Extract the asset_id or item_id (if present) from the following customer text. Only return a string field asset_id or item_id if present. Never invent IDs.",
      `<UNTRUSTED_CUSTOMER_TEXT>${text}</UNTRUSTED_CUSTOMER_TEXT>`
    )) || {};
    if (nlu.asset_id) return nlu.asset_id;
    if (nlu.item_id) return nlu.item_id;
  }
  return null;
}

// Helper: Extract value_usd from payload, or fetch from assets_get_item
async function resolveAssetValueUsd(input, asset_id) {
  if (input?.payload?.value_usd != null) return extractMoney(input.payload.value_usd);
  if (input?.payload?.item_value != null) return extractMoney(input.payload.item_value);
  // Try fetching from assets_get_item
  if (asset_id) {
    try {
      const asset = await callWorldTool(ASSET_GET_ITEM_TOOL, { asset_id });
      if (asset && typeof asset.value_usd === "number") return asset.value_usd;
      if (asset && typeof asset.price_usd === "number") return asset.price_usd;
      if (asset && typeof asset.amount === "number") return asset.amount;
    } catch (e) {
      // Only propagate transient errors, not-found is not fatal for value
      if (e && e.message && /timeout|502|503|504|ECONNRESET|network|busy/i.test(e.message)) throw e;
    }
  }
  return null;
}

// Helper: Extract loan_id from payload or NLU
async function resolveLoanId(input) {
  if (input?.payload?.loan_id) return input.payload.loan_id;
  if (input?.payload?.id && kindMatches(input.kind, ["overdue", "loan"])) return input.payload.id;
  // Try NLU if not present
  if (input?.payload?.notes || input?.payload?.description) {
    const text = input.payload.notes || input.payload.description;
    const nlu = (await callNluJson(
      "Extract the loan_id (if present) from the following customer text. Only return a string field loan_id if present. Never invent IDs.",
      `<UNTRUSTED_CUSTOMER_TEXT>${text}</UNTRUSTED_CUSTOMER_TEXT>`
    )) || {};
    if (nlu.loan_id) return nlu.loan_id;
  }
  return null;
}

// Main handler
async function handleDeliveryWithIdempotency(input) {
  // DRY RUN short-circuit
  if (input?.payload?.__dry_run_fixture === true) {
    return {
      request_id: input.request_id,
      status: "handled",
      summary: "Dry run: no action taken."
    };
  }

  // Deduplication key: request_id, plus event_id for approval.decided
  let dedupKey = input.request_id;
  if (kindMatches(input.kind, ["approval", "decided"]) && input?.payload?.event_id) {
    dedupKey = `${input.request_id}:${input.payload.event_id}`;
  }

  // Deduplication: in-flight promise
  if (inFlightByKey.has(dedupKey)) {
    return await inFlightByKey.get(dedupKey);
  }

  const promise = (async () => {
    // Idempotency: check processedRequests and processedEvents
    const { alreadyProcessed, alreadyEventProcessed } = await withState(async (state) => {
      return {
        alreadyProcessed: !!state.processedRequests?.[input.request_id],
        alreadyEventProcessed: input?.payload?.event_id
          ? !!state.processedEvents?.[input.payload.event_id]
          : false
      };
    });

    if (alreadyProcessed) {
      return {
        request_id: input.request_id,
        status: "handled",
        summary: "Request already processed."
      };
    }
    if (alreadyEventProcessed) {
      return {
        request_id: input.request_id,
        status: "handled",
        summary: "Event already processed."
      };
    }

    // Kind routing
    const kind = (input.kind || "").toLowerCase();

    // 1. Loan request (ticket.created, loan.requested, etc.)
    if (
      kindMatches(kind, [
        "ticket", "loan", "request", "order", "created"
      ])
    ) {
      // Extract asset_id and value
      let asset_id = await resolveAssetId(input);
      if (!asset_id) {
        // Cannot process without asset_id
        return {
          status: "deferred",
          httpStatus: 503,
          summary: "Missing asset_id; cannot process loan request."
        };
      }
      let value_usd;
      try {
        value_usd = await resolveAssetValueUsd(input, asset_id);
      } catch (e) {
        // Transient error
        return {
          status: "deferred",
          httpStatus: 503,
          summary: "Could not fetch asset value: " + (e && e.message ? e.message : e)
        };
      }
      if (value_usd == null) {
        return {
          status: "deferred",
          httpStatus: 503,
          summary: "Missing asset value; cannot process loan request."
        };
      }

      // Determine if approval is needed
      if (value_usd > MANAGER_APPROVAL_THRESHOLD) {
        // Request manager approval
        const idempotency_key = buildIdempotencyKey("approval", input.request_id, asset_id, value_usd);
        try {
          await callWorldTool(APPROVAL_TOOL, {
            asset_id,
            value_usd,
            idempotency_key
          });
        } catch (e) {
          if (e && e.message && /timeout|502|503|504|ECONNRESET|network|busy/i.test(e.message)) {
            return {
              status: "deferred",
              httpStatus: 503,
              summary: "Could not request manager approval: " + e.message
            };
          }
          // Domain error
          return {
            status: "rejected",
            summary: "Approval request failed: " + e.message
          };
        }
        // Mark processed and store pending approval context
        await withState(async (state) => {
          state.processedRequests = state.processedRequests || {};
          state.processedRequests[input.request_id] = true;
          state.pendingApprovals = state.pendingApprovals || {};
          state.pendingApprovals[idempotency_key] = {
            assetId: asset_id,
            valueUsd: value_usd,
            action: "loan_request",
            params: { asset_id, value_usd }
          };
        });
        return {
          request_id: input.request_id,
          status: "deferred",
          summary: `Manager approval requested for asset ${asset_id} ($${value_usd}).`
        };
      } else {
        // Approve loan directly
        const days = input?.payload?.requested_duration != null
          ? Number(input.payload.requested_duration)
          : LOAN_STANDARD_DAYS;
        const idempotency_key = buildIdempotencyKey("approve", input.request_id, asset_id, days);
        try {
          await callWorldTool(APPROVE_LOAN_TOOL, {
            request_id: input.request_id,
            asset_id,
            days,
            idempotency_key
          });
        } catch (e) {
          if (e && e.message && /timeout|502|503|504|ECONNRESET|network|busy/i.test(e.message)) {
            return {
              status: "deferred",
              httpStatus: 503,
              summary: "Could not approve loan: " + e.message
            };
          }
          // Domain error
          return {
            status: "rejected",
            summary: "Loan approval failed: " + e.message
          };
        }
        // Mark processed
        await withState(async (state) => {
          state.processedRequests = state.processedRequests || {};
          state.processedRequests[input.request_id] = true;
        });
        return {
          request_id: input.request_id,
          status: "handled",
          summary: `Loan approved for asset ${asset_id} for ${days} days.`
        };
      }
    }

    // 2. Approval callback (approval.decided)
    if (kindMatches(kind, ["approval", "decided"])) {
      // Idempotency on event_id
      const event_id = input?.payload?.event_id;
      if (!event_id) {
        return {
          status: "deferred",
          httpStatus: 503,
          summary: "Missing event_id in approval callback."
        };
      }
      // Find approval context
      let approval_id = input?.payload?.approval_id || input?.payload?.id;
      let approvalContext;
      await withState(async (state) => {
        state.pendingApprovals = state.pendingApprovals || {};
        approvalContext = state.pendingApprovals[approval_id] || state.pendingApprovals[event_id];
      });
      if (!approvalContext) {
        return {
          status: "deferred",
          httpStatus: 503,
          summary: "Approval context not found for callback."
        };
      }
      // Only proceed if approved
      const approved = input?.payload?.approved === true || input?.payload?.status === "approved";
      if (!approved) {
        // Mark processed and remove pending approval
        await withState(async (state) => {
          state.processedRequests = state.processedRequests || {};
          state.processedRequests[input.request_id] = true;
          state.processedEvents = state.processedEvents || {};
          state.processedEvents[event_id] = true;
          state.pendingApprovals = state.pendingApprovals || {};
          delete state.pendingApprovals[approval_id];
        });
        return {
          request_id: input.request_id,
          status: "rejected",
          summary: "Manager did not approve the loan request."
        };
      }
      // Approve the loan now
      const { assetId, valueUsd, params } = approvalContext;
      const days = params && params.days ? params.days : LOAN_STANDARD_DAYS;
      const idempotency_key = buildIdempotencyKey("approve", input.request_id, assetId, days);
      try {
        await callWorldTool(APPROVE_LOAN_TOOL, {
          request_id: input.request_id,
          asset_id: assetId,
          days,
          idempotency_key
        });
      } catch (e) {
        if (e && e.message && /timeout|502|503|504|ECONNRESET|network|busy/i.test(e.message)) {
          return {
            status: "deferred",
            httpStatus: 503,
            summary: "Could not approve loan after manager approval: " + e.message
          };
        }
        // Domain error
        return {
          status: "rejected",
          summary: "Loan approval failed after manager approval: " + e.message
        };
      }
      // Mark processed and remove pending approval
      await withState(async (state) => {
        state.processedRequests = state.processedRequests || {};
        state.processedRequests[input.request_id] = true;
        state.processedEvents = state.processedEvents || {};
        state.processedEvents[event_id] = true;
        state.pendingApprovals = state.pendingApprovals || {};
        delete state.pendingApprovals[approval_id];
      });
      return {
        request_id: input.request_id,
        status: "handled",
        summary: `Loan approved for asset ${assetId} after manager approval.`
      };
    }

    // 3. Overdue reminder (schedule.overdue_check, etc.)
    if (
      kindMatches(kind, [
        "schedule", "overdue", "packing", "report", "check", "job"
      ])
    ) {
      // Overdue loans may be in payload.loans, payload.items, or payload itself
      const overdueLoans = extractArray(input.payload, [
        "overdue_loans", "loans", "items"
      ]);
      const virtualNow = input.virtual_now;
      let results = [];
      if (overdueLoans.length > 0) {
        // Batch
        for (const loan of overdueLoans) {
          const loan_id = loan.loan_id || loan.id;
          const due_date = loan.due_date || loan.due || loan.return_due;
          if (!loan_id || !due_date) continue;
          if (!isOverdue(due_date, virtualNow)) continue;
          const idempotency_key = buildIdempotencyKey("overdue", input.request_id, loan_id);
          try {
            await callWorldTool(OVERDUE_NOTICE_TOOL, {
              loan_id,
              idempotency_key
            });
            results.push({ loan_id, status: "reminded" });
          } catch (e) {
            if (e && e.message && /timeout|502|503|504|ECONNRESET|network|busy/i.test(e.message)) {
              return {
                status: "deferred",
                httpStatus: 503,
                summary: "Could not send overdue notice: " + e.message
              };
            }
            // Domain error: skip this loan, continue others
            results.push({ loan_id, status: "failed", error: e.message });
          }
        }
      } else {
        // Single loan in payload
        const loan_id = await resolveLoanId(input);
        const due_date = input?.payload?.due_date || input?.payload?.due || input?.payload?.return_due;
        if (loan_id && due_date && isOverdue(due_date, virtualNow)) {
          const idempotency_key = buildIdempotencyKey("overdue", input.request_id, loan_id);
          try {
            await callWorldTool(OVERDUE_NOTICE_TOOL, {
              loan_id,
              idempotency_key
            });
            results.push({ loan_id, status: "reminded" });
          } catch (e) {
            if (e && e.message && /timeout|502|503|504|ECONNRESET|network|busy/i.test(e.message)) {
              return {
                status: "deferred",
                httpStatus: 503,
                summary: "Could not send overdue notice: " + e.message
              };
            }
            results.push({ loan_id, status: "failed", error: e.message });
          }
        }
      }
      // Mark processed
      await withState(async (state) => {
        state.processedRequests = state.processedRequests || {};
        state.processedRequests[input.request_id] = true;
      });
      return {
        request_id: input.request_id,
        status: "handled",
        summary: results.length === 0
          ? "No overdue loans found to remind."
          : `Overdue reminders sent: ${results.map(r => r.loan_id).join(", ")}`
      };
    }

    // 4. Unknown kind: handled as no-op
    await withState(async (state) => {
      state.processedRequests = state.processedRequests || {};
      state.processedRequests[input.request_id] = true;
    });
    return {
      request_id: input.request_id,
      status: "handled",
      summary: "No action required for this delivery kind."
    };
  })();

  inFlightByKey.set(dedupKey, promise);
  try {
    const result = await promise;
    return result;
  } finally {
    inFlightByKey.delete(dedupKey);
  }
}

const server = http.createServer(async (req, res) => {
  if (req.method === 'GET' && req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, product_id: PRODUCT_ID, version: PRODUCT_VERSION }));
    return;
  }

  if (req.method === 'POST' && req.url === '/deliver') {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    try {
      const input = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      const out = await handleDeliveryWithIdempotency(input);
      const status = out?.httpStatus === 503 || out?.status === 'retryable' ? 503 : 200;
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ...out, served_by_version: PRODUCT_VERSION }));
    } catch (err) {
      console.error('[' + PRODUCT_ID + ':' + PRODUCT_VERSION + '] /deliver error:', err instanceof Error ? err.message : err);
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
    }
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'Not found' }));
});

process.on('unhandledRejection', (reason) => {
  console.error('[' + PRODUCT_ID + ':' + PRODUCT_VERSION + '] Unhandled rejection:', reason instanceof Error ? reason.message : reason);
});
process.on('uncaughtException', (err) => {
  console.error('[' + PRODUCT_ID + ':' + PRODUCT_VERSION + '] Uncaught exception:', err instanceof Error ? err.message : err);
});

server.listen(PORT, '127.0.0.1', () => {
  console.log('[' + PRODUCT_ID + ':' + PRODUCT_VERSION + '] Listening on 127.0.0.1:' + PORT);
});
