/**
 * openclaw-memory-plugin — Idle Memory Flush
 *
 * Detects idle agent sessions and triggers:
 *   1. A subagent turn to write a memory summary to memory/YYYY-MM-DD.md
 *   2. A RAG reindex via `openclaw memory index --agent <id> --force`
 *
 * State machine persisted on disk: IDLE → FLUSHING → FLUSHED
 * No re-flush without new activity.
 */

import fs from "node:fs";
import path from "node:path";
import { execFile } from "node:child_process";

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

interface PerAgentConfig {
  enabled?: boolean;
  idleMinutes?: number;
}

interface PluginConfig {
  enabled: boolean;
  pollIntervalMs: number;
  defaultIdleMinutes: number;
  flushModel: string;
  flushPrompt: string;
  flushSystemPrompt: string;
  reindexAfterFlush: boolean;
  flushTimeoutMs: number;
  perAgent: Record<string, PerAgentConfig>;
}

type FlushStateValue = "IDLE" | "FLUSHING" | "FLUSHED";

interface AgentFlushState {
  state: FlushStateValue;
  lastActivityAt: number;
  lastFlushAt?: number;
  lastFlushRunId?: string;
  flushSessionKey?: string;
  lockPid?: number;
  lockAcquiredAt?: number;
}

/** Minimal types from OpenClaw plugin SDK (no direct import needed at runtime). */
interface SessionEntry {
  sessionId: string;
  updatedAt: number;
  [key: string]: unknown;
}

interface PluginLogger {
  debug?: (message: string) => void;
  info: (message: string) => void;
  warn: (message: string) => void;
  error: (message: string) => void;
}

interface ServiceContext {
  config: any;
  workspaceDir?: string;
  stateDir: string;
  logger: PluginLogger;
}

interface SubagentRunResult {
  runId: string;
}

interface SubagentWaitResult {
  status: "ok" | "error" | "timeout";
  error?: string;
}

/** A content block inside a session message. */
interface MessageContentBlock {
  type: string; // "text" | "thinking" | "toolCall" | "toolResult" | ...
  text?: string;
  [key: string]: unknown;
}

/** A message from the session transcript. */
interface SessionMessage {
  role: "user" | "assistant" | "system";
  content: string | MessageContentBlock[];
  [key: string]: unknown;
}

interface PluginApi {
  id: string;
  config: any;
  pluginConfig?: Record<string, unknown>;
  runtime: {
    state: {
      resolveStateDir: (env?: NodeJS.ProcessEnv) => string;
    };
    subagent: {
      run: (params: {
        sessionKey: string;
        message: string;
        extraSystemPrompt?: string;
        lane?: string;
        deliver?: boolean;
        idempotencyKey?: string;
      }) => Promise<SubagentRunResult>;
      waitForRun: (params: {
        runId: string;
        timeoutMs?: number;
      }) => Promise<SubagentWaitResult>;
      deleteSession: (params: {
        sessionKey: string;
        deleteTranscript?: boolean;
      }) => Promise<void>;
      getSessionMessages?: (params: {
        sessionKey: string;
        limit?: number;
      }) => Promise<SessionMessage[]>;
    };
  };
  logger: PluginLogger;
  registerService: (service: {
    id: string;
    start: (ctx: ServiceContext) => void | Promise<void>;
    stop?: (ctx: ServiceContext) => void | Promise<void>;
  }) => void;
  registerCommand: (command: {
    name: string;
    description: string;
    acceptsArgs?: boolean;
    requireAuth?: boolean;
    handler: (ctx: any) => { text: string } | Promise<{ text: string }>;
  }) => void;
  registerCli: (
    registrar: (ctx: any) => void | Promise<void>,
    opts?: { commands?: string[] }
  ) => void;
  on: (
    hookName: string,
    handler: (event: any, ctx: any) => void | Promise<void>,
    opts?: { priority?: number }
  ) => void;
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const FLUSH_SESSION_KEY_MARKER = "plugin:idle-memory-flush";
const FLUSHING_TIMEOUT_MS = 5 * 60 * 1000; // 5 minutes hard timeout for stuck flushes
const INITIAL_TICK_DELAY_MS = 5_000; // grace period before first tick

const DEFAULT_CONFIG: PluginConfig = {
  enabled: true,
  pollIntervalMs: 60_000,
  defaultIdleMinutes: 30,
  flushModel: "haiku",
  flushPrompt:
    "Review the recent conversation context. Write a concise summary of key decisions, facts, and context to memory/{date}.md (append mode). You MUST write a summary to memory/'${dateStr}'.md when conversation context is provided above. Only reply NO_REPLY if the context section above is completely empty.",
  flushSystemPrompt:
    "You are a memory flush assistant. Your job is to review conversation context and write durable notes to memory files. Be concise. Use append mode. Reply NO_REPLY if there is nothing worth storing.",
  reindexAfterFlush: true,
  flushTimeoutMs: 120_000,
  perAgent: {},
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function resolvePluginConfig(raw?: Record<string, unknown>): PluginConfig {
  if (!raw) return { ...DEFAULT_CONFIG };
  return {
    enabled: typeof raw.enabled === "boolean" ? raw.enabled : DEFAULT_CONFIG.enabled,
    pollIntervalMs:
      typeof raw.pollIntervalMs === "number" && raw.pollIntervalMs >= 10_000
        ? raw.pollIntervalMs
        : DEFAULT_CONFIG.pollIntervalMs,
    defaultIdleMinutes:
      typeof raw.defaultIdleMinutes === "number" && raw.defaultIdleMinutes >= 1
        ? raw.defaultIdleMinutes
        : DEFAULT_CONFIG.defaultIdleMinutes,
    flushModel:
      typeof raw.flushModel === "string" ? raw.flushModel : DEFAULT_CONFIG.flushModel,
    flushPrompt:
      typeof raw.flushPrompt === "string" ? raw.flushPrompt : DEFAULT_CONFIG.flushPrompt,
    flushSystemPrompt:
      typeof raw.flushSystemPrompt === "string"
        ? raw.flushSystemPrompt
        : DEFAULT_CONFIG.flushSystemPrompt,
    reindexAfterFlush:
      typeof raw.reindexAfterFlush === "boolean"
        ? raw.reindexAfterFlush
        : DEFAULT_CONFIG.reindexAfterFlush,
    flushTimeoutMs:
      typeof raw.flushTimeoutMs === "number" && raw.flushTimeoutMs >= 10_000
        ? raw.flushTimeoutMs
        : DEFAULT_CONFIG.flushTimeoutMs,
    perAgent:
      raw.perAgent && typeof raw.perAgent === "object"
        ? (raw.perAgent as Record<string, PerAgentConfig>)
        : {},
  };
}

function todayDateStr(): string {
  const d = new Date();
  const yyyy = d.getFullYear();
  const mm = String(d.getMonth() + 1).padStart(2, "0");
  const dd = String(d.getDate()).padStart(2, "0");
  return `${yyyy}-${mm}-${dd}`;
}

function resolveFlushPrompt(template: string): string {
  return template.replace(/\{date\}/g, todayDateStr());
}

// ---------------------------------------------------------------------------
// Conversation context extraction
// ---------------------------------------------------------------------------

const CONTEXT_MAX_CHARS = 4000;

/**
 * Extract recent conversation context from the main agent session.
 * Reads messages via the subagent API, filters to user/assistant text blocks,
 * and builds a compact transcript. Returns empty string on failure.
 */
async function extractConversationContext(
  api: PluginApi,
  agentId: string,
  logger: PluginLogger,
  limit: number = 30
): Promise<string> {
  // Guard: getSessionMessages may not be available in all runtime versions
  if (typeof api.runtime.subagent.getSessionMessages !== "function") {
    logger.warn(
      `[idle-memory-flush] getSessionMessages not available — flushing without conversation context for agent ${agentId}`
    );
    return "";
  }

  try {
    const sessionKey = `agent:${agentId}:main`;
    const result: any =
      await api.runtime.subagent.getSessionMessages({ sessionKey, limit });
    
    // getSessionMessages returns { messages: [...] } — destructure properly
    const messages: SessionMessage[] = Array.isArray(result) ? result : (result?.messages ?? []);

    logger.info(
      `[idle-memory-flush] Extracted ${messages.length} messages from session context for agent ${agentId}`
    );

    if (!messages || messages.length === 0) {
      return "";
    }

    const lines: string[] = [];
    let totalLen = 0;

    for (const msg of messages) {
      // Only keep user and assistant messages
      if (msg.role !== "user" && msg.role !== "assistant") continue;

      const prefix = msg.role === "user" ? "[user]" : "[assistant]";
      let text = "";

      if (typeof msg.content === "string") {
        text = msg.content;
      } else if (Array.isArray(msg.content)) {
        // Extract only text blocks (ignore thinking, toolCall, toolResult, etc.)
        const textParts = msg.content
          .filter((block) => block.type === "text" && typeof block.text === "string")
          .map((block) => block.text as string);
        text = textParts.join("\n");
      }

      if (!text.trim()) continue;

      const line = `${prefix} ${text.trim()}`;

      // Check if adding this line would exceed the character budget
      if (totalLen + line.length + 1 > CONTEXT_MAX_CHARS) {
        // Add truncated remainder if there's room
        const remaining = CONTEXT_MAX_CHARS - totalLen - 1;
        if (remaining > 50) {
          lines.push(`${line.slice(0, remaining)}…`);
        }
        break;
      }

      lines.push(line);
      totalLen += line.length + 1; // +1 for newline
    }

    return lines.join("\n");
  } catch (err: unknown) {
    const msg = err instanceof Error ? err.message : String(err);
    logger.warn(
      `[idle-memory-flush] Failed to extract conversation context for agent ${agentId}: ${msg} — flushing without context`
    );
    return "";
  }
}

/**
 * Build the flush message, optionally injecting conversation context.
 */
function buildFlushMessage(
  agentId: string,
  context: string,
  flushPromptTemplate: string
): string {
  const dateStr = todayDateStr();
  const basePrompt = flushPromptTemplate.replace(/\{date\}/g, dateStr);

  if (!context) {
    // Fallback: no context available, use the base prompt as-is
    return basePrompt;
  }

  return [
    `Here is the recent conversation context for agent "${agentId}":`,
    "",
    "---",
    context,
    "---",
    "",
    `Review this conversation and write a concise summary of key decisions, facts, context, and any important information to memory/${dateStr}.md (append mode). You MUST write a summary to memory/'${dateStr}'.md when conversation context is provided above. Only reply NO_REPLY if the context section above is completely empty.`,
  ].join("\n");
}

function resolveAgentIdleMinutes(
  cfg: PluginConfig,
  agentId: string
): { enabled: boolean; idleMinutes: number } {
  const perAgent = cfg.perAgent[agentId];
  const enabled = perAgent?.enabled ?? false; // opt-in: agents must be explicitly enabled in perAgent
  const idleMinutes = perAgent?.idleMinutes ?? cfg.defaultIdleMinutes;
  return { enabled, idleMinutes };
}

// ---------------------------------------------------------------------------
// State persistence (atomic write via tmp + rename)
// ---------------------------------------------------------------------------

function stateFilePath(pluginStateDir: string, agentId: string): string {
  return path.join(pluginStateDir, "agents", `${agentId}.json`);
}

function readState(pluginStateDir: string, agentId: string): AgentFlushState {
  const fp = stateFilePath(pluginStateDir, agentId);
  try {
    const raw = fs.readFileSync(fp, "utf-8");
    const parsed = JSON.parse(raw);
    return {
      state: parsed.state ?? "IDLE",
      lastActivityAt: parsed.lastActivityAt ?? 0,
      lastFlushAt: parsed.lastFlushAt,
      lastFlushRunId: parsed.lastFlushRunId,
      flushSessionKey: parsed.flushSessionKey,
      lockPid: parsed.lockPid,
      lockAcquiredAt: parsed.lockAcquiredAt,
    };
  } catch {
    return { state: "IDLE", lastActivityAt: 0 };
  }
}

function writeState(
  pluginStateDir: string,
  agentId: string,
  state: AgentFlushState
): void {
  const fp = stateFilePath(pluginStateDir, agentId);
  const dir = path.dirname(fp);
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
  const tmp = `${fp}.tmp.${process.pid}`;
  fs.writeFileSync(tmp, JSON.stringify(state, null, 2), "utf-8");
  fs.renameSync(tmp, fp);
}

// ---------------------------------------------------------------------------
// Sessions.json reading
// ---------------------------------------------------------------------------

function loadSessionStoreFromDisk(
  stateDir: string,
  agentId: string
): Record<string, SessionEntry> | null {
  const storePath = path.join(stateDir, "agents", agentId, "sessions", "sessions.json");
  try {
    const raw = fs.readFileSync(storePath, "utf-8");
    return JSON.parse(raw) as Record<string, SessionEntry>;
  } catch {
    return null;
  }
}

function computeMaxUpdatedAt(
  store: Record<string, SessionEntry>
): number {
  let max = 0;
  for (const [key, entry] of Object.entries(store)) {
    // Skip sessions created by this plugin (flush sessions)
    if (key.includes(FLUSH_SESSION_KEY_MARKER)) continue;
    if (entry.updatedAt > max) {
      max = entry.updatedAt;
    }
  }
  return max;
}

// ---------------------------------------------------------------------------
// Lock helpers
// ---------------------------------------------------------------------------

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

function isLockStale(state: AgentFlushState): boolean {
  // No lock
  if (!state.lockPid || !state.lockAcquiredAt) return true;
  // Lock held by current process — not stale
  if (state.lockPid === process.pid) return false;
  // Lock held by another process — check if alive
  if (!isProcessAlive(state.lockPid)) return true;
  // Process alive but lock too old (> FLUSHING_TIMEOUT_MS)
  if (Date.now() - state.lockAcquiredAt > FLUSHING_TIMEOUT_MS) return true;
  return false;
}

// ---------------------------------------------------------------------------
// Reindex helper
// ---------------------------------------------------------------------------

function reindexAgent(agentId: string, logger: PluginLogger): Promise<void> {
  return new Promise((resolve) => {
    execFile(
      "openclaw",
      ["memory", "index", "--agent", agentId, "--force"],
      { timeout: 60_000 },
      (error, _stdout, stderr) => {
        if (error) {
          logger.warn(
            `[idle-memory-flush] Reindex failed for agent ${agentId}: ${error.message}${stderr ? ` — ${stderr.trim()}` : ""}`
          );
        } else {
          logger.info(`[idle-memory-flush] Reindex completed for agent ${agentId}`);
        }
        // Always resolve — reindex failure should not block state transition
        resolve();
      }
    );
  });
}

// ---------------------------------------------------------------------------
// Core tick logic
// ---------------------------------------------------------------------------

async function tickAgent(
  agentId: string,
  cfg: PluginConfig,
  api: PluginApi,
  pluginStateDir: string,
  openclawStateDir: string,
  logger: PluginLogger
): Promise<void> {
  // 1. Per-agent config
  const { enabled, idleMinutes } = resolveAgentIdleMinutes(cfg, agentId);
  if (!enabled) return;

  // 2. Read persisted state
  let state = readState(pluginStateDir, agentId);

  // 3. Handle FLUSHING state (stuck flush detection)
  if (state.state === "FLUSHING") {
    if (isLockStale(state)) {
      logger.warn(
        `[idle-memory-flush] Stale flush detected for agent ${agentId} (pid=${state.lockPid}). Resetting to IDLE.`
      );
      // Attempt cleanup of orphaned flush session
      if (state.flushSessionKey) {
        try {
          await api.runtime.subagent.deleteSession({
            sessionKey: state.flushSessionKey,
            deleteTranscript: true,
          });
        } catch {
          // Ignore cleanup errors
        }
      }
      state = { ...state, state: "IDLE", lockPid: undefined, lockAcquiredAt: undefined };
      writeState(pluginStateDir, agentId, state);
    } else {
      // Flush in progress by this or another live process — skip
      return;
    }
  }

  // 4. Load sessions.json
  const store = loadSessionStoreFromDisk(openclawStateDir, agentId);
  if (!store) return; // No sessions file — skip silently

  // 5. Compute max updatedAt (excluding flush sessions)
  const maxUpdatedAt = computeMaxUpdatedAt(store);

  // 6. Update lastActivityAt
  if (maxUpdatedAt > state.lastActivityAt) {
    state = { ...state, lastActivityAt: maxUpdatedAt };
    // If we were FLUSHED and new activity is detected, reset to IDLE
    if (state.state === "FLUSHED") {
      state = { ...state, state: "IDLE" };
    }
    writeState(pluginStateDir, agentId, state);
  }

  // 7. Check if already flushed without new activity
  if (
    state.state === "FLUSHED" &&
    state.lastFlushAt &&
    state.lastActivityAt <= state.lastFlushAt
  ) {
    return; // Nothing new since last flush
  }

  // 8. Check idle threshold
  if (state.lastActivityAt === 0) return; // No activity ever recorded
  const idleMs = Date.now() - state.lastActivityAt;
  if (idleMs < idleMinutes * 60_000) return; // Not idle long enough

  // 9. Perform flush
  const sessionKey = `agent:${agentId}:${FLUSH_SESSION_KEY_MARKER}`;
  const now = Date.now();

  // Write FLUSHING state with lock
  state = {
    ...state,
    state: "FLUSHING",
    flushSessionKey: sessionKey,
    lockPid: process.pid,
    lockAcquiredAt: now,
  };
  writeState(pluginStateDir, agentId, state);

  logger.info(
    `[idle-memory-flush] Starting flush for agent ${agentId} (idle ${Math.round(idleMs / 60_000)}m)`
  );

  try {
    // 9a. Extract conversation context from main session
    const context = await extractConversationContext(api, agentId, logger);
    logger.info(
      `[idle-memory-flush] Context for agent ${agentId}: ${context.length} chars`
    );
    const flushMessage = buildFlushMessage(agentId, context, cfg.flushPrompt);

    // 9b. Run subagent with injected context
    const result: SubagentRunResult = await api.runtime.subagent.run({
      sessionKey,
      message: flushMessage,
      extraSystemPrompt: cfg.flushSystemPrompt,
      deliver: false,
      lane: "idle-memory-flush",
      idempotencyKey: `${agentId}:flush:${now}`,
    });

    state = { ...state, lastFlushRunId: result.runId };
    writeState(pluginStateDir, agentId, state);

    // 9c. Wait for completion
    const waitResult: SubagentWaitResult = await api.runtime.subagent.waitForRun({
      runId: result.runId,
      timeoutMs: cfg.flushTimeoutMs,
    });

    if (waitResult.status === "error") {
      logger.warn(
        `[idle-memory-flush] Flush subagent error for agent ${agentId}: ${waitResult.error ?? "unknown"}`
      );
    } else if (waitResult.status === "timeout") {
      logger.warn(
        `[idle-memory-flush] Flush subagent timeout for agent ${agentId} (${cfg.flushTimeoutMs}ms)`
      );
    } else {
      logger.info(`[idle-memory-flush] Flush completed for agent ${agentId}`);
    }

    // 9d. Cleanup flush session
    try {
      await api.runtime.subagent.deleteSession({
        sessionKey,
        deleteTranscript: true,
      });
    } catch {
      // Non-critical
    }

    // 9e. Reindex if enabled
    if (cfg.reindexAfterFlush && waitResult.status === "ok") {
      await reindexAgent(agentId, logger);
    }

    // 9f. Transition to FLUSHED
    state = {
      ...state,
      state: "FLUSHED",
      lastFlushAt: Date.now(),
      lockPid: undefined,
      lockAcquiredAt: undefined,
      flushSessionKey: undefined,
    };
    writeState(pluginStateDir, agentId, state);
  } catch (err: unknown) {
    const msg = err instanceof Error ? err.message : String(err);
    logger.error(`[idle-memory-flush] Flush failed for agent ${agentId}: ${msg}`);

    // Cleanup flush session on error
    try {
      await api.runtime.subagent.deleteSession({
        sessionKey,
        deleteTranscript: true,
      });
    } catch {
      // Ignore
    }

    // Reset to IDLE so we can retry next cycle
    state = {
      ...state,
      state: "IDLE",
      lockPid: undefined,
      lockAcquiredAt: undefined,
      flushSessionKey: undefined,
    };
    writeState(pluginStateDir, agentId, state);
  }
}

async function tick(
  ctx: ServiceContext,
  api: PluginApi,
  cfg: PluginConfig
): Promise<void> {
  const openclawStateDir = api.runtime.state.resolveStateDir();
  const pluginStateDir = ctx.stateDir;
  const agents: Array<{ id: string }> = api.config.agents?.list ?? [];

  if (agents.length === 0) {
    // Fallback: if no agents in list, try "main"
    agents.push({ id: "main" });
  }

  for (const agent of agents) {
    try {
      await tickAgent(
        agent.id,
        cfg,
        api,
        pluginStateDir,
        openclawStateDir,
        ctx.logger
      );
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      ctx.logger.error(
        `[idle-memory-flush] Tick error for agent ${agent.id}: ${msg}`
      );
    }
  }
}

// ---------------------------------------------------------------------------
// Status reporting (for /memflush command)
// ---------------------------------------------------------------------------

function formatAgentStatus(
  pluginStateDir: string,
  agentId: string,
  cfg: PluginConfig
): string {
  const { enabled, idleMinutes } = resolveAgentIdleMinutes(cfg, agentId);
  const state = readState(pluginStateDir, agentId);

  const lines: string[] = [
    `  Agent: ${agentId}`,
    `  Enabled: ${enabled}`,
    `  Idle threshold: ${idleMinutes}m`,
    `  State: ${state.state}`,
  ];

  if (state.lastActivityAt > 0) {
    const agoMs = Date.now() - state.lastActivityAt;
    const agoMin = Math.round(agoMs / 60_000);
    lines.push(`  Last activity: ${agoMin}m ago`);
  } else {
    lines.push(`  Last activity: none recorded`);
  }

  if (state.lastFlushAt) {
    const agoMs = Date.now() - state.lastFlushAt;
    const agoMin = Math.round(agoMs / 60_000);
    lines.push(`  Last flush: ${agoMin}m ago`);
  } else {
    lines.push(`  Last flush: never`);
  }

  if (state.state === "FLUSHING") {
    lines.push(`  Lock PID: ${state.lockPid ?? "?"}`);
  }

  return lines.join("\n");
}

// ---------------------------------------------------------------------------
// Plugin entry point
// ---------------------------------------------------------------------------

export default function register(api: PluginApi): void {
  const cfg = resolvePluginConfig(
    api.pluginConfig as Record<string, unknown> | undefined
  );

  let intervalId: ReturnType<typeof setInterval> | null = null;
  let initialTimeoutId: ReturnType<typeof setTimeout> | null = null;
  let pluginStateDir: string = "";

  // ── Background service ──────────────────────────────────────────────
  api.registerService({
    id: "idle-memory-flush",

    start(ctx: ServiceContext) {
      if (!cfg.enabled) {
        ctx.logger.info("[idle-memory-flush] Plugin disabled via config.");
        return;
      }

      pluginStateDir = ctx.stateDir;

      // Ensure state directories exist
      const agentsDir = path.join(pluginStateDir, "agents");
      if (!fs.existsSync(agentsDir)) {
        fs.mkdirSync(agentsDir, { recursive: true });
      }

      ctx.logger.info(
        `[idle-memory-flush] Service started (poll=${cfg.pollIntervalMs}ms, defaultIdle=${cfg.defaultIdleMinutes}m)`
      );

      // Schedule periodic tick
      intervalId = setInterval(() => {
        tick(ctx, api, cfg).catch((err) => {
          ctx.logger.error(
            `[idle-memory-flush] Tick error: ${err instanceof Error ? err.message : String(err)}`
          );
        });
      }, cfg.pollIntervalMs);

      // Initial tick after grace period
      initialTimeoutId = setTimeout(() => {
        initialTimeoutId = null;
        tick(ctx, api, cfg).catch((err) => {
          ctx.logger.error(
            `[idle-memory-flush] Initial tick error: ${err instanceof Error ? err.message : String(err)}`
          );
        });
      }, INITIAL_TICK_DELAY_MS);
    },

    stop(ctx: ServiceContext) {
      if (intervalId) {
        clearInterval(intervalId);
        intervalId = null;
      }
      if (initialTimeoutId) {
        clearTimeout(initialTimeoutId);
        initialTimeoutId = null;
      }
      ctx.logger.info("[idle-memory-flush] Service stopped.");
    },
  });

  // ── /memflush command ───────────────────────────────────────────────
  api.registerCommand({
    name: "memflush",
    description:
      "Idle memory flush status and controls. Usage: /memflush [status|trigger <agentId>]",
    acceptsArgs: true,
    requireAuth: true,

    async handler(ctx: any): Promise<{ text: string }> {
      const args = ((ctx.args as string) ?? "").trim();

      // ── trigger <agentId> ───────────────────────────────────────
      if (args.startsWith("trigger")) {
        const agentId = args.replace(/^trigger\s*/, "").trim();
        if (!agentId) {
          return { text: "Usage: /memflush trigger <agentId>" };
        }
        if (!pluginStateDir) {
          return { text: "Error: Service not started." };
        }

        const { enabled } = resolveAgentIdleMinutes(cfg, agentId);
        if (!enabled) {
          return {
            text: `Agent "${agentId}" is disabled in idle-memory-flush config.`,
          };
        }

        // Force flush regardless of idle state
        const openclawStateDir = api.runtime.state.resolveStateDir();
        const state = readState(pluginStateDir, agentId);

        if (state.state === "FLUSHING") {
          return {
            text: `Agent "${agentId}" is already flushing (pid=${state.lockPid}).`,
          };
        }

        // Run flush in background
        const sessionKey = `agent:${agentId}:${FLUSH_SESSION_KEY_MARKER}`;
        const now = Date.now();

        writeState(pluginStateDir, agentId, {
          ...state,
          state: "FLUSHING",
          flushSessionKey: sessionKey,
          lockPid: process.pid,
          lockAcquiredAt: now,
        });

        // Fire and forget — don't block the command response
        (async () => {
          try {
            // Extract conversation context before flushing
            const context = await extractConversationContext(api, agentId, api.logger);
            const flushMessage = buildFlushMessage(agentId, context, cfg.flushPrompt);

            const result = await api.runtime.subagent.run({
              sessionKey,
              message: flushMessage,
              extraSystemPrompt: cfg.flushSystemPrompt,
              deliver: false,
              lane: "idle-memory-flush",
              idempotencyKey: `${agentId}:manual:${now}`,
            });

            const wait = await api.runtime.subagent.waitForRun({
              runId: result.runId,
              timeoutMs: cfg.flushTimeoutMs,
            });

            try {
              await api.runtime.subagent.deleteSession({
                sessionKey,
                deleteTranscript: true,
              });
            } catch {
              // Non-critical
            }

            if (cfg.reindexAfterFlush && wait.status === "ok") {
              await reindexAgent(agentId, api.logger);
            }

            writeState(pluginStateDir, agentId, {
              ...readState(pluginStateDir, agentId),
              state: "FLUSHED",
              lastFlushAt: Date.now(),
              lockPid: undefined,
              lockAcquiredAt: undefined,
              flushSessionKey: undefined,
            });

            api.logger.info(
              `[idle-memory-flush] Manual flush completed for agent ${agentId}`
            );
          } catch (err: unknown) {
            const msg = err instanceof Error ? err.message : String(err);
            api.logger.error(
              `[idle-memory-flush] Manual flush failed for agent ${agentId}: ${msg}`
            );
            try {
              await api.runtime.subagent.deleteSession({
                sessionKey,
                deleteTranscript: true,
              });
            } catch {
              // Ignore
            }
            writeState(pluginStateDir, agentId, {
              ...readState(pluginStateDir, agentId),
              state: "IDLE",
              lockPid: undefined,
              lockAcquiredAt: undefined,
              flushSessionKey: undefined,
            });
          }
        })();

        return {
          text: `Manual flush triggered for agent "${agentId}". Check logs for progress.`,
        };
      }

      // ── status (default) ────────────────────────────────────────
      if (!pluginStateDir) {
        return { text: "Idle Memory Flush service is not running." };
      }

      const agents: Array<{ id: string }> = api.config.agents?.list ?? [];
      if (agents.length === 0) {
        agents.push({ id: "main" });
      }

      const sections = agents.map((a) =>
        formatAgentStatus(pluginStateDir, a.id, cfg)
      );

      return {
        text: [
          "Idle Memory Flush Status",
          `Global: ${cfg.enabled ? "enabled" : "disabled"}`,
          `Poll: ${cfg.pollIntervalMs / 1000}s | Default idle: ${cfg.defaultIdleMinutes}m`,
          "",
          ...sections,
        ].join("\n"),
      };
    },
  });
}
