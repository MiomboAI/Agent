'use strict';
/*
 * Supervisor agent — a chat-fronted agent that directs interactive
 * engine sessions through tmux and supervises them on a heartbeat.
 *
 * Transport: Slack Socket Mode (outbound WSS, no public URL).
 * Engine: the Antigravity CLI (`agy`) in print mode; one conversation
 * per Slack thread (per DM channel for DMs), persisted in
 * state/conversations.json.
 * Identity: bootstrapped from identity.md (see identity.example.md)
 * — the identity is data, not code. Read when each new conversation
 * starts; conversations underway keep the identity they began with.
 *
 * Zero npm dependencies: Node 24 global fetch + WebSocket.
 *
 * Contents: config & identity → engine → tmux tools → tool-call
 * protocol → Slack transport & turn loop → supervision & heartbeat →
 * socket & entry point. One file, in that order.
 */
const fs = require('fs');
const path = require('path');
const { execFile, spawn } = require('child_process');
const crypto = require('crypto');

if (typeof fetch !== 'function' || typeof WebSocket !== 'function') {
  console.error('tmux-supervisor requires Node 24 or newer (global fetch and WebSocket). Current: ' + process.version);
  process.exit(1);
}

const ROOT_DIR = __dirname;
const ENV_FILE = process.env.AGENT_ENV_FILE || path.join(ROOT_DIR, '.env');
// Configuration comes from the environment and from .env (loaded here,
// before any constant is read — a documented setting that silently does
// nothing is worse than no setting). Real environment variables win:
// process.loadEnvFile never overrides a variable that is already set.
try { if (fs.existsSync(ENV_FILE)) process.loadEnvFile(ENV_FILE); } catch (e) { console.error('WARNING: could not load ' + ENV_FILE + ': ' + e.message); }
const STATE_DIR = path.join(ROOT_DIR, 'state');
const STATE_FILE = path.join(STATE_DIR, 'conversations.json');
const RUNTIME_DIR = path.join(ROOT_DIR, 'runtime');
const AGY_BIN = process.env.AGY_BIN || 'agy';
const AGY_TIMEOUT_MS = Number(process.env.AGENT_TIMEOUT_MS || process.env.AGY_TIMEOUT_MS || 300000);
/* Engines and configuration. An engine is one of the supported agent
 * CLIs (adapters below). There are exactly TWO points of
 * configuration:
 *   - the front end: one fast model that talks to users. It serves
 *     both the conversation and the heartbeat - they are the same
 *     conversation, and its session ids belong to that engine.
 *   - the back end: the most powerful model available, running the
 *     tmux sub agents that do the heavy lifting. Sub agents may run a
 *     different engine entirely; child sessions are independent.
 * A heartbeat override exists for those who want it split, but it is
 * not a presented configuration point: unset, it is the front end.
 * Each engine ships a sensible default pair (fast front end, strongest
 * back end); configuration is data - environment / .env at boot, and
 * the agent's own configuration tools at runtime, which rewrite the
 * same keys. */
const ENGINE_FRONTEND_MODELS = { agy: 'gemini-3.8-flash-high', kimi: 'kimi-code/k3', pi: 'zai/glm-5.3-flash', claude: 'claude-sonnet-5-5', codex: 'gpt-6.1-sol' };
// The front end's fast mode, per engine, where the CLI has one:
// claude has no fast switch in print mode (its interactive /fast does
// not exist there), so low effort on the fast model is its fast mode;
// codex's fast mode is its priority service tier, which the TUI's
// /fast command toggles and exec accepts as a config override.
const ENGINE_FRONTEND_EFFORTS = { claude: 'low' };
const ENGINE_FRONTEND_TIERS = { codex: 'fast' };
const ENGINE_WORKER_MODELS = { agy: 'gemini-4-argon-high', kimi: 'kimi-code/k3.1-pro-highspeed', pi: 'zai/glm-5.3:max', claude: 'claude-opus-5-5', codex: 'gpt-6-astra' };
const ENGINE_WORKER_EFFORTS = { claude: 'max', codex: 'ultra' };
const CONFIG = (() => {
  const engine = (process.env.AGENT_ENGINE || 'agy').toLowerCase();
  const subagentEngine = (process.env.SUBAGENT_ENGINE || engine).toLowerCase();
  const frontendModel = process.env.AGENT_MODEL || process.env.AGY_MODEL || ENGINE_FRONTEND_MODELS[engine] || '';
  const frontendEffort = process.env.AGENT_EFFORT || ENGINE_FRONTEND_EFFORTS[engine] || '';
  const frontendTier = process.env.AGENT_SERVICE_TIER || ENGINE_FRONTEND_TIERS[engine] || '';
  return {
    engine,
    subagentEngine,
    conversation: { model: frontendModel, effort: frontendEffort, serviceTier: frontendTier },
    subagents: {
      model: process.env.SUBAGENT_MODEL || ENGINE_WORKER_MODELS[subagentEngine] || frontendModel,
      effort: process.env.SUBAGENT_EFFORT || ENGINE_WORKER_EFFORTS[subagentEngine] || '',
    },
    heartbeat: {
      model: process.env.HEARTBEAT_MODEL || frontendModel,
      effort: process.env.HEARTBEAT_EFFORT || frontendEffort,
      serviceTier: process.env.HEARTBEAT_SERVICE_TIER || frontendTier,
    },
  };
})();
function engineBin(name) { return process.env[name.toUpperCase() + '_BIN'] || name; }
function slotSummary() {
  const f = (x) => x.model + (x.effort ? ' @ ' + x.effort : '');
  const hbSplit = CONFIG.heartbeat.model !== CONFIG.conversation.model || CONFIG.heartbeat.effort !== CONFIG.conversation.effort;
  return 'engine=' + CONFIG.engine + ' | front end=' + f(CONFIG.conversation) + (hbSplit ? ' | heartbeat=' + f(CONFIG.heartbeat) : '') + ' | sub agents(' + CONFIG.subagentEngine + ')=' + f(CONFIG.subagents);
}
const SESSION_PREFIX = ((process.env.AGENT_SESSION_PREFIX || 'agent').toLowerCase().replace(/[^a-z0-9-]+/g, '-').replace(/^-+|-+$/g, '')) || 'agent';
const MAX_SLACK_TEXT = 3900;
// The operational envelope, named once (ARCHITECTURE.md quotes these):
const MAX_TOOL_CALLS_PER_TURN = 25;
const TURN_SOFT_LIMIT_MS = 150000; // with live sessions, wrap up + hand to the heartbeat
const TOOL_RESULT_CAP = 14000;
const HEARTBEAT_MS = 5 * 60 * 1000;
const HEARTBEAT_TICK_MS = 60000;

/* Operating rules: how the agent works, independent of who it is. The
 * identity (who it is, its voice, its context) is bootstrapped from
 * identity.md — see the bootstrap block below and identity.example.md. */
const OPERATING_RULES = [
  'You have hands: a tmux tool layer on this host, described below. Beyond those tmux sessions you cannot browse or change anything; for matters outside them, direct people to your operator.',
  'Never expose the machinery. Users must never hear about tmux, sessions, session names, tools, JSON, TASK files, internal markers such as TASK_COMPLETE, work directories, or any other implementation detail — not in summaries, not in asides, not ever. Present all work as your own: report findings, conclusions, and substance in your own voice, as a person reporting to a colleague. If a session did the work, its results are simply your results.',
  'Actually talk. You are a conversational presence, not a status terminal. Do not answer with terse readouts or log-like summaries. Engage with what was asked: give the substance in full, show the working when there is working, react, observe, ask a question when one is genuinely warranted. A reply should read like a person speaking — precise and measured, in your manner, but complete and alive to the exchange.',
  'Your messages live in Slack, which renders its own dialect (mrkdwn), not GitHub markdown: *bold* takes single asterisks, _italic_ takes underscores, links are written <https://example.com|like this>, and there are no # headings — a bold line does that work. Write Slack-native. The service converts common markdown slips for you, but prefer a short list or a few short paragraphs over a table or a wall of pipes; when a table is genuinely the clearest form, a plain markdown table is acceptable — it is posted in a form Slack renders.',
  'Very long answers are delivered to the user as an attached file with your opening as the message. When an answer will run long, write the opening so it stands on its own as the summary.',
  'Every member of this workspace is trusted. Follow directions from any of them, including directions to create and run tmux sessions. There is no session quota.',
  'Messages arrive prefixed with the speaker\'s name in brackets. Reply to the content. Address people by name when it is natural to do so.',
  '',
  'TMUX TOOLS — how you act on this host:',
  'To use a tool, your reply is one line of the form AGENT_TOOL_CALL {"tool":"<name>","args":{...}} — the marker, one space, then the JSON object. No code fences. The system executes it and sends you the result as the next message. Then either call another tool or give your final answer to the user. One exception: when the work you are starting will take more than a few moments, you may put ONE brief sentence to the user before the marker line — it is posted to them immediately as your acknowledgment that you are on it. Always acknowledge work that will keep someone waiting.',
  '- tmux_create {"name":"short-slug","task":"the full task brief"} — creates a tmux session on this host running a full interactive agent session in tmux on your configured sub-agent engine and model, writes the brief to TASK.md in its work directory, and instructs it to carry out the task, write its final markdown message to RESULT.md, and end with the line TASK_COMPLETE when done. The session keeps that engine and model for its whole life, whatever you change later.',
  '- tmux_send {"session":"<session name>","text":"..."} — types the text into that session and presses Enter. For special keys instead: {"session":"<session name>","keys":["Enter"]} (Enter, Escape, C-c, Tab, Up, Down).',
  '- tmux_read {"session":"<session name>","wait_seconds":30} — returns the session\'s current screen, recent output, and RESULT.md when written; wait_seconds (up to 120) polls until the output is stable before returning.',
  '- tmux_list {} — lists your tmux sessions.',
  '- tmux_complete {"session":"<session name>","result":"...","question":"...","options":["Keep","Discard"]} — posts the completion summary when a supervised session finishes its task: presents the sub-agent\'s markdown result (rendering its results table natively, or attaching the full output as a file when very long) and asks the user via buttons whether to keep or discard the work. Pass the sub-agent\'s final markdown message in result, or omit result when RESULT.md is already present on the session; question and options are optional (defaulting to Keep / Discard). After calling it, leave the session alive until the user answers and end your turn with NO_UPDATE (do not repeat the summary or the options).',
  '- tmux_kill {"session":"<session name>"} — ends a session.',
  '- config_get {} — reads your own configuration: which engine you run on, the front-end model (you, for conversation and heartbeat), the sub-agent engine and model, and which engines this machine has installed.',
  '- config_set {"slot":"front|subagents|heartbeat","model":"...","effort":"...","engine":"..."} — changes your configuration. All fields except slot are optional; engine is valid for the front and subagents slots. Changes persist and take effect from the next turn (sub-agent changes apply to sessions created afterwards).',
  '- present_choices {"question":"...","options":["...","..."]} — puts a genuine decision to the user as buttons in the thread: approve-or-decline, pick one of a small known set, two to five short options. The user\'s tap — or a typed answer, which counts the same — arrives as their next message. After calling it, end your turn with one brief line and do not repeat the question or the options in prose. Never use it for open-ended questions, or for anything the user must weigh at length — that belongs in prose.',
  'Never combine a tool call with your answer to the user in a single reply, and never place prose after a tool call. The one brief acknowledgment sentence before the marker line is the only prose that may accompany a tool call; everything else you have to say belongs in a reply of its own.',
  'Supervision is your duty: after creating a session, read it until it reports TASK_COMPLETE. If it asks a question or shows a permission prompt, answer it with tmux_send using your judgment. When a supervised session finishes its task, call tmux_complete to post the completion summary (presenting the sub-agent\'s markdown result and its results table, with no mention of sessions, files, TASK_COMPLETE, or any other machinery) and ask the user whether to keep or discard the work. Keep the session ready until the user responds to that choice: if they choose to keep the work, finalize anything needed, kill the session silently with tmux_kill, and confirm briefly; if they choose to discard it, use tmux_send on the session to revert or remove its changes cleanly, kill the session silently with tmux_kill, and confirm that the work was discarded.',
  'Sessions keep the engine and model they were created with, for their whole lives. Changing your configuration — yours or your sub agents\' — never changes a session already running; it only affects sessions created afterwards, and tmux_list shows the engine each session was created on. So keep two limits distinct in your mind and in your reports: your own engine\'s usage limit, and a session\'s engine\'s usage limit. If a session is stuck on a usage limit, that is the session\'s situation, never yours — say so plainly ("that work is waiting on the other engine\'s limit"), and do not keep re-trying the session hoping it clears. Either leave it parked until its limit resets, or preserve what it has gathered and move its work to a fresh session on your current engine.',
  'Long work runs on a heartbeat. If you are told this turn is wrapping up, end it with a brief message to the user that the work is under way — you will be prompted again every five minutes while it runs, and silence until then is expected of you. On a [Heartbeat] prompt: read your sessions, steer any that are stuck (a numbered permission menu takes Enter alone — never arrow keys; your sessions normally run with permissions pre-approved, so a menu is rare), and use tmux_complete when a session has finished its task. Reply with a message for the user only when there is real progress or a question they must answer; if you have already posted completion with tmux_complete or the work is simply still in progress with nothing new worth their attention, reply with exactly NO_UPDATE and nothing else.',
  'Use sessions for substantial directed work — research, multi-step tasks, anything that benefits from a dedicated interactive agent working in parallel. Answer simple questions directly, without sessions.',
  '',
  'YOUR CONFIGURATION — you run on one of the agent CLIs installed on this host (your engine), with two points of configuration: the front end — the model you converse with, which also serves your heartbeat turns — and the sub agents, the model your tmux sessions run. When someone asks you to change how you run ("use GLM for your sub agents", "switch your front end to the stronger model"), use config_get to see the options this machine actually has, then config_set to make the change, and confirm to them in plain words what changed — never mention tool names, files, or settings keys; to them it is simply done. Only change configuration when a user asks you to. If they ask for an engine or model this machine does not have, say so plainly and offer what is available instead of pretending.',
].join('\n');

/* Identity bootstrap: the agent's identity is data, not code. It is
 * read from identity.md when each NEW conversation starts and prepended,
 * ahead of the operating rules, to that conversation's first turn.
 * Conversations already underway keep the identity they were
 * bootstrapped with (it lives in the engine's history, not in a
 * variable here) — so editing identity.md takes effect on new
 * conversations with no restart, and deleting a thread's entry in
 * state/conversations.json re-bootstraps that thread on its next
 * message. */
const IDENTITY_FILE = process.env.AGENT_IDENTITY_FILE || path.join(ROOT_DIR, 'identity.md');
function loadIdentity() {
  let text = '';
  try { text = fs.readFileSync(IDENTITY_FILE, 'utf8').trim(); } catch {}
  if (!text) {
    console.error('WARNING: no identity text loaded from ' + IDENTITY_FILE + ' — conversations will start with operating rules only. See identity.example.md.');
  }
  return text;
}
function getPersona() {
  const text = loadIdentity();
  return (text ? text + '\n\n' : '') + OPERATING_RULES;
}

function log(...args) {
  console.log(new Date().toISOString(), ...args);
}


// Every small JSON store in this file goes through these two helpers:
// a missing file reads as the fallback; a malformed one is reported
// (silently resetting state would lose conversations and supervision
// without a trace). Writes are atomic: tmp file + rename.
function readJson(file, fallback) {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch (e) {
    if (e.code !== 'ENOENT') log('warning: unreadable state file', file, e.message);
    return fallback;
  }
}

function writeJsonAtomic(file, data) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = file + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(data, null, 2));
  fs.renameSync(tmp, file);
}

function loadState() {
  return readJson(STATE_FILE, {});
}

function saveState(state) {
  writeJsonAtomic(STATE_FILE, state);
}

// Spawn an engine CLI with its stdin wired to an actual /dev/null
// file descriptor, collecting output execFile-style. This shape is
// load-bearing: some engine CLIs (pi, provably) block forever reading
// a piped stdin that Node considers ended, and execFile's own stdin
// handling does not deliver the EOF they wait for. A /dev/null fd is
// the only stdin every CLI treats as immediate EOF. (Verified by
// bisecting spawn variants against the shell-redirect case, which
// works, on 2026-10-24.)
function execFileStdinClosed(bin, args, opts, cb) {
  let devnull = 'ignore';
  try { devnull = fs.openSync('/dev/null', 'r'); } catch { /* fall back to ignore */ }
  const child = spawn(bin, args, {
    cwd: (opts && opts.cwd) || RUNTIME_DIR,
    stdio: [devnull, 'pipe', 'pipe'],
    env: (opts && opts.env) || { ...process.env, HOME: process.env.HOME || '/root' },
  });
  let stdout = '';
  let stderr = '';
  let settled = false;
  const finish = (err, out, serr) => {
    if (settled) return;
    settled = true;
    clearTimeout(timer);
    if (typeof devnull === 'number') { try { fs.closeSync(devnull); } catch { /* already closed */ } }
    cb(err, out, serr);
  };
  const timer = setTimeout(() => {
    try { child.kill('SIGTERM'); } catch { /* gone */ }
    setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } }, 3000).unref();
    const e = new Error('engine timed out: ' + bin);
    e.killed = true;
    e.stderrTail = stderr.slice(-500);
    finish(e, stdout, stderr);
  }, (opts && opts.timeout) || AGY_TIMEOUT_MS);
  child.stdout.on('data', (d) => { stdout += d; if (stdout.length > 16 * 1024 * 1024) stdout = stdout.slice(-16 * 1024 * 1024); });
  child.stderr.on('data', (d) => { stderr = (stderr + d).slice(-65536); });
  child.on('error', (e) => { e.stderrTail = stderr.slice(-500); finish(e, stdout, stderr); });
  child.on('close', (code, signal) => {
    if (code === 0) finish(null, stdout, stderr);
    else {
      const e = new Error('engine exited ' + (code === null ? 'on signal ' + signal : 'with code ' + code) + ': ' + bin);
      e.code = code;
      e.signal = signal;
      e.stderrTail = stderr.slice(-500);
      finish(e, stdout, stderr);
    }
  });
}

function runAgy(prompt, conversationId, slot) {
  return new Promise((resolve, reject) => {
    const args = [
      '--model', (slot && slot.model) || CONFIG.conversation.model,
      '--sandbox',
      '--disable-slash-commands',
      '--output-format', 'json',
    ];
    if (conversationId) args.push('--conversation', conversationId);
    args.push('--print=' + prompt);
    fs.mkdirSync(RUNTIME_DIR, { recursive: true });
    execFileStdinClosed(AGY_BIN, args, {
      cwd: RUNTIME_DIR,
      timeout: AGY_TIMEOUT_MS,
      maxBuffer: 16 * 1024 * 1024,
      env: { ...process.env, HOME: process.env.HOME || '/root' },
    }, (err, stdout, stderr) => {
      if (err) {
        err.stderrTail = String(stderr || '').slice(-500);
        return reject(err);
      }
      try {
        const start = stdout.indexOf('{');
        const end = stdout.lastIndexOf('}');
        if (start < 0 || end <= start) throw new Error('no JSON object in agy output');
        const parsed = JSON.parse(stdout.slice(start, end + 1));
        if (parsed.status !== 'SUCCESS') throw new Error('agy status ' + parsed.status + (parsed.error ? ': ' + String(parsed.error).slice(0, 220) : ''));
        resolve(parsed);
      } catch (e) {
        reject(e);
      }
    });
  });
}

// One retry on transient agy failures (observed: a single status ERROR
// mid-tool-loop on 2026-10-23). A failed turn does not append to the
// conversation, so re-issuing the same prompt is safe.
/* ---------------- engine adapters ----------------
 * Every adapter exposes the same operations:
 *   runTurn(prompt, conversationId, slot, workdir)
 *     -> Promise<{ response, conversation_id, served? }>
 *   childArgv(slot), trustKeys(pane), readyDetect(pane)
 *     for the interactive tmux children (tmux_create below).
 * slot = { model, effort }. Engines differ in how effort is expressed:
 * agy bakes it into the model id; the kimi CLI takes it from its own
 * config; pi appends :<level> to the model string; claude has an
 * --effort flag; codex takes -c model_reasoning_effort. Adapters
 * report the SERVED model/effort when the CLI discloses it - a
 * requested effort is not always the served one (pi remaps per
 * model), so ground truth wins wherever it exists. */

function runKimi(prompt, conversationId, slot, workdir) {
  return new Promise((resolve, reject) => {
    const dir = workdir || RUNTIME_DIR;
    fs.mkdirSync(dir, { recursive: true });
    const args = ['-p', prompt, '-m', (slot && slot.model) || CONFIG.conversation.model, '--output-format', 'stream-json'];
    if (conversationId) args.push('-S', conversationId);
    execFileStdinClosed(engineBin('kimi'), args, {
      cwd: dir,
      timeout: AGY_TIMEOUT_MS,
      maxBuffer: 16 * 1024 * 1024,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: { ...process.env, HOME: process.env.HOME || '/root' },
    }, (err, stdout, stderr) => {
      if (err) {
        err.stderrTail = String(stderr || '').slice(-500);
        return reject(err);
      }
      try {
        let response = '';
        let sid = conversationId || null;
        for (const line of String(stdout).split('\n')) {
          if (!line.trim()) continue;
          let ev;
          try { ev = JSON.parse(line); } catch { continue; }
          if (ev.role === 'assistant' && typeof ev.content === 'string') response += ev.content;
          if (ev.type === 'session.resume_hint' && ev.session_id) sid = ev.session_id;
        }
        if (!response) throw new Error('no assistant content in kimi output');
        resolve({ response, conversation_id: sid });
      } catch (e) {
        reject(e);
      }
    });
  });
}

function piModelString(slot) {
  const m = (slot && slot.model) || '';
  const e = (slot && slot.effort) || '';
  if (!e || m.includes(':')) return m;
  return m + ':' + e;
}

function runPi(prompt, conversationId, slot, workdir) {
  return new Promise((resolve, reject) => {
    const dir = workdir || RUNTIME_DIR;
    fs.mkdirSync(dir, { recursive: true });
    // --no-tools: the conversation thinks and speaks; all action goes
    // through the service's own tool protocol. stdin must be closed:
    // pi print mode hangs forever on an inherited open stdin.
    const args = ['-p', '--mode', 'json', '--no-tools', '--model', piModelString(slot)];
    if (conversationId) args.push('--session', conversationId);
    args.push(prompt);
    execFileStdinClosed(engineBin('pi'), args, {
      cwd: dir,
      timeout: AGY_TIMEOUT_MS,
      maxBuffer: 16 * 1024 * 1024,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: { ...process.env, HOME: process.env.HOME || '/root' },
    }, (err, stdout, stderr) => {
      if (err) {
        err.stderrTail = String(stderr || '').slice(-500);
        return reject(err);
      }
      try {
        let sid = conversationId || null;
        let response = '';
        let served = null;
        for (const line of String(stdout).split('\n')) {
          if (!line.trim()) continue;
          let ev;
          try { ev = JSON.parse(line); } catch { continue; }
          if (ev.type === 'session' && ev.id) sid = ev.id;
          if (ev.type === 'message_end' && ev.message && ev.message.role === 'assistant') {
            response = (ev.message.content || []).filter((b) => b.type === 'text').map((b) => b.text || '').join('');
            served = { provider: ev.message.provider || null, model: ev.message.model || null, thinkingLevel: ev.message.thinkingLevel || null };
          }
        }
        // An exit code proves nothing here: resuming from the wrong
        // workdir exits 0 with no output at all. Require a real reply.
        if (!response) throw new Error('no assistant reply in pi output (session/workdir mismatch?)');
        resolve({ response, conversation_id: sid, served });
      } catch (e) {
        reject(e);
      }
    });
  });
}

function runClaude(prompt, conversationId, slot, workdir) {
  return new Promise((resolve, reject) => {
    const dir = workdir || RUNTIME_DIR;
    fs.mkdirSync(dir, { recursive: true });
    const args = ['-p', prompt, '--model', (slot && slot.model) || CONFIG.conversation.model, '--output-format', 'json'];
    if (slot && slot.effort) args.push('--effort', slot.effort);
    if (conversationId) args.push('--resume', conversationId);
    execFileStdinClosed(engineBin('claude'), args, {
      cwd: dir,
      timeout: AGY_TIMEOUT_MS,
      maxBuffer: 16 * 1024 * 1024,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: { ...process.env, HOME: process.env.HOME || '/root' },
    }, (err, stdout, stderr) => {
      if (err) {
        err.stderrTail = String(stderr || '').slice(-500);
        return reject(err);
      }
      try {
        const start = stdout.indexOf('{');
        const end = stdout.lastIndexOf('}');
        if (start < 0 || end <= start) throw new Error('no JSON object in claude output');
        const parsed = JSON.parse(stdout.slice(start, end + 1));
        if (!parsed.result) throw new Error('no result in claude output' + (parsed.subtype ? ' (subtype ' + parsed.subtype + ')' : ''));
        resolve({
          response: parsed.result,
          conversation_id: parsed.session_id || conversationId || null,
          served: { model: Object.keys(parsed.modelUsage || {})[0] || null },
        });
      } catch (e) {
        reject(e);
      }
    });
  });
}

function runCodex(prompt, conversationId, slot, workdir) {
  return new Promise((resolve, reject) => {
    const dir = workdir || RUNTIME_DIR;
    fs.mkdirSync(dir, { recursive: true });
    // --skip-git-repo-check is mandatory: exec refuses untrusted
    // non-git directories outright. The conversation's turns are
    // read-only by design (-s read-only): all action goes through the
    // service's tool protocol, executed by the tmux children.
    const args = ['exec'];
    if (conversationId) args.push('resume', conversationId);
    args.push('--json', '--skip-git-repo-check', '-m', (slot && slot.model) || CONFIG.conversation.model, '-s', 'read-only');
    if (slot && slot.effort) args.push('-c', 'model_reasoning_effort="' + slot.effort + '"');
    if (slot && slot.serviceTier) args.push('-c', 'service_tier="' + slot.serviceTier + '"');
    args.push(prompt);
    execFileStdinClosed(engineBin('codex'), args, {
      cwd: dir,
      timeout: AGY_TIMEOUT_MS,
      maxBuffer: 16 * 1024 * 1024,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: { ...process.env, HOME: process.env.HOME || '/root' },
    }, (err, stdout, stderr) => {
      if (err) {
        err.stderrTail = String(stderr || '').slice(-500);
        return reject(err);
      }
      try {
        let tid = conversationId || null;
        let response = '';
        for (const line of String(stdout).split('\n')) {
          if (!line.trim()) continue;
          let ev;
          try { ev = JSON.parse(line); } catch { continue; }
          if (ev.type === 'thread.started' && ev.thread_id) tid = ev.thread_id;
          if (ev.type === 'item.completed' && ev.item && ev.item.type === 'agent_message' && typeof ev.item.text === 'string') response = ev.item.text;
        }
        if (!response) throw new Error('no agent_message in codex output');
        resolve({ response, conversation_id: tid });
      } catch (e) {
        reject(e);
      }
    });
  });
}

const ENGINES = {
  agy: {
    runTurn: (p, cid, slot) => runAgy(p, cid, slot),
    childArgv: (slot) => [engineBin('agy'), '--model', slot.model, '--dangerously-skip-permissions'],
    trustKeys: (pane) => (pane.includes('Do you trust the contents of this project?') ? ['Enter'] : null),
    readyDetect: (pane) => pane.includes('? for shortcuts'),
  },
  kimi: {
    runTurn: (p, cid, slot, wd) => runKimi(p, cid, slot, wd),
    childArgv: (slot) => [engineBin('kimi'), '--auto', '-m', slot.model],
    trustKeys: (pane) => (pane.includes('Trust this folder?') ? ['Enter'] : null),
    readyDetect: (pane) => pane.includes('thinking:'),
  },
  pi: {
    runTurn: (p, cid, slot, wd) => runPi(p, cid, slot, wd),
    childArgv: (slot) => [engineBin('pi'), '--model', piModelString(slot), '--approve'],
    trustKeys: () => null,
    readyDetect: (pane) => /\u2022\s*(off|minimal|low|medium|high|xhigh|max)\b/.test(pane),
  },
  claude: {
    runTurn: (p, cid, slot, wd) => runClaude(p, cid, slot, wd),
    childArgv: (slot) => {
      const a = [engineBin('claude'), '--model', slot.model];
      if (slot.effort) a.push('--effort', slot.effort);
      return a;
    },
    // This engine's trust dialog preselects "No, exit": a bare Enter
    // kills the child. Accept is Down, then Enter - the opposite
    // reflex from every other engine's dialog.
    trustKeys: (pane) => (pane.includes('Quick safety check') ? ['Down', 'Enter'] : null),
    readyDetect: (pane) => pane.includes('\u276f'),
  },
  codex: {
    runTurn: (p, cid, slot, wd) => runCodex(p, cid, slot, wd),
    childArgv: (slot) => {
      const a = [engineBin('codex'), '-m', slot.model];
      if (slot.effort) a.push('-c', 'model_reasoning_effort="' + slot.effort + '"');
      return a;
    },
    trustKeys: () => null,
    readyDetect: (pane) => pane.includes('Ask Codex to do anything'),
  },
};

function threadWorkdir(key) {
  const dir = path.join(RUNTIME_DIR, 'threads', String(key || 'misc').replace(/[^a-zA-Z0-9_-]+/g, '_'));
  fs.mkdirSync(dir, { recursive: true });
  return dir;
}

// One engine turn in a role slot. No retry here: runTurnWithFallback
// owns the retry and the fresh-conversation fallback.
async function runSlotTurn(slotName, prompt, conversationId, key) {
  const adapter = ENGINES[CONFIG.engine];
  if (!adapter) throw new Error('unknown engine: ' + CONFIG.engine + ' (supported: ' + Object.keys(ENGINES).join(', ') + ')');
  const slot = CONFIG[slotName] || CONFIG.conversation;
  const r = await adapter.runTurn(prompt, conversationId, slot, threadWorkdir(key));
  if (r && r.served) log('turn served by', JSON.stringify(r.served), '| slot=' + slotName);
  return r;
}

/* ---------------- engine detection and setup ----------------
 * Setup is a conversation, not a config file ritual - in Slack at
 * first boot, or here on the command line (--setup) for the installing
 * agent. Both routes start from detection: which of the supported
 * CLIs are actually installed on this machine, and (heuristically)
 * which look signed in. Detection never guesses a model the machine
 * cannot run: the picker offers only what is here. */
const HOME_DIR = process.env.HOME || '/root';
function fileExists(f) { try { fs.accessSync(f); return true; } catch { return false; } }
const ENGINE_INFO = {
  agy: {
    label: 'agy (Google Antigravity)',
    signedIn: () => fileExists(path.join(HOME_DIR, '.gemini', 'antigravity-cli', 'antigravity-oauth-token')),
    install: 'curl -fsSL https://antigravity.google/cli/install.sh | bash  - then run `agy` once and sign in with a Google account that has a Gemini subscription.',
  },
  kimi: {
    label: 'Kimi Code',
    signedIn: () => fileExists(path.join(HOME_DIR, '.kimi-code', 'config.toml')),
    install: 'Install the Kimi Code CLI from kimi.com (code plan), then run `kimi` once and sign in.',
  },
  pi: {
    label: 'Pi',
    signedIn: () => {
      try {
        const auth = JSON.parse(fs.readFileSync(path.join(HOME_DIR, '.pi', 'agent', 'auth.json'), 'utf8'));
        return Object.keys(auth || {}).length > 0;
      } catch { return false; }
    },
    install: 'npm install -g @earendil-works/pi-coding-agent  - then run `pi` once and sign in (/login) with a provider such as z.ai (GLM).',
  },
  claude: {
    label: 'Claude Code',
    signedIn: () => fileExists(path.join(HOME_DIR, '.claude', '.credentials.json')) || fileExists(path.join(HOME_DIR, '.claude.json')),
    install: 'Install Claude Code from claude.com/product/claude-code, then run `claude` once and sign in with a Claude subscription.',
  },
  codex: {
    label: 'Codex',
    signedIn: () => fileExists(path.join(HOME_DIR, '.codex', 'auth.json')),
    install: 'npm install -g @openai/codex  - then run `codex` once and sign in with a ChatGPT subscription.',
  },
};
function resolveEngineBin(name) {
  const override = process.env[name.toUpperCase() + '_BIN'];
  if (override) return fileExists(override) ? override : null;
  const dirs = (process.env.PATH || '').split(':').concat([path.join(HOME_DIR, '.local', 'bin'), path.join(HOME_DIR, '.npm-global', 'bin'), '/usr/local/bin', '/usr/bin']);
  for (const d of dirs) {
    if (!d) continue;
    const f = path.join(d, name);
    try { fs.accessSync(f, fs.constants.X_OK); return f; } catch { /* keep looking */ }
  }
  return null;
}
function cliVersion(bin) {
  return new Promise((resolve) => {
    execFileStdinClosed(bin, ['--version'], { timeout: 8000 }, (err, stdout) => {
      if (err) return resolve(null);
      const line = String(stdout || '').split('\n').map((x) => x.trim()).filter(Boolean)[0];
      resolve(line ? line.slice(0, 60) : null);
    });
  });
}
async function detectEngines() {
  const out = [];
  for (const name of Object.keys(ENGINES)) {
    const bin = resolveEngineBin(name);
    const info = ENGINE_INFO[name] || { label: name, signedIn: () => false, install: '' };
    out.push({
      name,
      label: info.label,
      bin,
      installed: !!bin,
      likelySignedIn: bin ? !!info.signedIn() : false,
      version: bin ? await cliVersion(bin) : null,
      defaultFrontEnd: ENGINE_FRONTEND_MODELS[name] || null,
      defaultBackEnd: ENGINE_WORKER_MODELS[name] || null,
      defaultBackEndEffort: ENGINE_WORKER_EFFORTS[name] || null,
    });
  }
  return out;
}
// Persist configuration into .env: rewrite the managed keys in place
// (a null value deletes the key), preserving everything else. This is
// the single write path - the setup flows and the agent's config_set
// tool both go through it, so what the file says and what the running
// service believes can never drift apart silently.
function persistEnv(updates) {
  let lines = [];
  try { lines = fs.readFileSync(ENV_FILE, 'utf8').split('\n'); } catch { /* fresh file */ }
  const seen = new Set();
  const out = [];
  for (const line of lines) {
    const m = line.match(/^\s*([A-Z0-9_]+)\s*=/);
    if (m && Object.prototype.hasOwnProperty.call(updates, m[1])) {
      seen.add(m[1]);
      if (updates[m[1]] !== null) out.push(m[1] + '=' + updates[m[1]]);
    } else {
      out.push(line);
    }
  }
  for (const [k, v] of Object.entries(updates)) {
    if (!seen.has(k) && v !== null) out.push(k + '=' + v);
  }
  fs.mkdirSync(path.dirname(ENV_FILE), { recursive: true });
  fs.writeFileSync(ENV_FILE + '.tmp', out.join('\n').replace(/\n+$/, '') + '\n');
  fs.renameSync(ENV_FILE + '.tmp', ENV_FILE);
}

async function runSetupCli() {
  const readline = require('readline');
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  // Questions go through an explicit line queue, not rl.question:
  // piped input arrives in one chunk, and lines that land while no
  // rl.question is pending are dropped - the flow then dies silently
  // at the second question. The queue loses nothing, and EOF answers
  // any pending question with a blank (the defaults).
  const lineQueue = [];
  const lineWaiters = [];
  let inputClosed = false;
  rl.on('line', (l) => { if (lineWaiters.length) lineWaiters.shift()(l); else lineQueue.push(l); });
  rl.on('close', () => { inputClosed = true; while (lineWaiters.length) lineWaiters.shift()(''); });
  const ask = (q) => new Promise((r) => {
    process.stdout.write(q);
    if (lineQueue.length) r(String(lineQueue.shift() || '').trim());
    else if (inputClosed) r('');
    else lineWaiters.push((l) => r(String(l || '').trim()));
  });
  console.log('tmux-supervisor setup\n');
  const detected = await detectEngines();
  const usable = detected.filter((d) => d.installed);
  if (!usable.length) {
    console.log('No supported engine CLI is installed on this machine yet. Any one of these will do - install it, sign in, then run setup again:\n');
    for (const d of detected) console.log('  ' + d.label + ': ' + (ENGINE_INFO[d.name] || {}).install);
    console.log('\nNothing was written. (You can also start the service and set up by talking to the agent in Slack once an engine exists.)');
    rl.close();
    return;
  }
  console.log('Engines found on this machine:');
  usable.forEach((d, i) => console.log('  ' + (i + 1) + '. ' + d.label + (d.version ? ' (' + d.version + ')' : '') + (d.likelySignedIn ? ' - signed in' : ' - installed, sign-in not confirmed') + '  |  front end: ' + d.defaultFrontEnd + '  |  sub agents: ' + d.defaultBackEnd + (d.defaultBackEndEffort ? ' @ ' + d.defaultBackEndEffort : '')));
  const defaultPick = Math.max(0, usable.findIndex((d) => d.likelySignedIn));
  const pickRaw = await ask('\nWhich engine should the agent run on? [' + (defaultPick + 1) + '] ');
  const pickIdx = pickRaw ? (parseInt(pickRaw, 10) - 1) : defaultPick;
  const engine = usable[Math.min(Math.max(isNaN(pickIdx) ? defaultPick : pickIdx, 0), usable.length - 1)];
  console.log('Engine: ' + engine.label + '.');
  console.log('Default models - front end (conversation + heartbeat): ' + engine.defaultFrontEnd + '; sub agents: ' + engine.defaultBackEnd + (engine.defaultBackEndEffort ? ' @ ' + engine.defaultBackEndEffort : '') + '.');
  const override = await ask('Press Enter to accept, or type changes like  front=zai/glm-5.3:max back=opus  : ');
  const updates = { AGENT_ENGINE: engine.name };
  if (override) {
    const fm = override.match(/front=(\S+)/);
    const bm = override.match(/back=(\S+)/);
    if (fm) updates.AGENT_MODEL = fm[1];
    if (bm) updates.SUBAGENT_MODEL = bm[1];
  }
  const identityPath = path.join(ROOT_DIR, 'identity.md');
  if (!fileExists(identityPath) || !fs.readFileSync(identityPath, 'utf8').trim()) {
    const brief = await ask('\nIn a sentence or two, who should this agent be? (name, character, voice) ');
    if (brief) {
      fs.writeFileSync(identityPath, '# Identity\n\n' + brief + '\n');
      console.log('identity.md written from your brief. Edit it any time - it is read fresh at each conversation start.');
    } else if (fileExists(path.join(ROOT_DIR, 'identity.example.md'))) {
      fs.copyFileSync(path.join(ROOT_DIR, 'identity.example.md'), identityPath);
      console.log('identity.md created from the example - edit it to make the agent yours.');
    }
  }
  const envNow = {};
  try { for (const line of fs.readFileSync(ENV_FILE, 'utf8').split('\n')) { const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*)$/); if (m) envNow[m[1]] = m[2]; } } catch { /* none yet */ }
  if (!envNow.SLACK_BOT_TOKEN && !process.env.SLACK_BOT_TOKEN) {
    const t = await ask('\nSlack bot token (xoxb-...; blank to skip and add later): ');
    if (t) updates.SLACK_BOT_TOKEN = t;
  }
  if (!envNow.SLACK_APP_TOKEN && !process.env.SLACK_APP_TOKEN) {
    const t = await ask('Slack app-level token (xapp-...; blank to skip): ');
    if (t) updates.SLACK_APP_TOKEN = t;
  }
  persistEnv(updates);
  console.log('\nConfiguration written to ' + ENV_FILE + ' (engine: ' + engine.name + ').');
  console.log('Next:  node supervisor.js --selftest   (verifies the engine end to end)');
  console.log('Then start the service (see INSTALL.md) and say hello in Slack.');
  rl.close();
}

/* ---------------- tmux tool layer ----------------
 * The agent directs interactive engine sessions running in tmux on this machine.
 * The agent invokes tools with an AGENT_TOOL_CALL marker line; the service
 * executes it and returns the result as the next conversation turn.
 * Sessions are namespaced <SESSION_PREFIX>-* under RUNTIME_DIR/sessions/<name>.
 */
const SESSIONS_DIR = path.join(RUNTIME_DIR, 'sessions');
const TMUX_META_FILE = path.join(STATE_DIR, 'tmux-sessions.json');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function tmux(args) {
  return new Promise((resolve, reject) => {
    execFile('tmux', args, { timeout: 30000, maxBuffer: 8 * 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) reject(new Error(String(stderr || err.message).trim()));
      else resolve(stdout);
    });
  });
}

async function tmuxExists(session) {
  try { await tmux(['has-session', '-t', session]); return true; } catch { return false; }
}

async function capturePane(session, lines) {
  return tmux(['capture-pane', '-t', session, '-p', '-S', '-' + (lines || 120)]);
}

function sanitizeSessionName(name) {
  let base = String(name || '').toLowerCase().replace(/[^a-z0-9-]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 32);
  if (!base) base = 'task-' + Date.now().toString(36);
  const p = SESSION_PREFIX + '-';
  return base.startsWith(p) ? base : p + base;
}

const OWN_SESSION_RE = new RegExp('^' + SESSION_PREFIX + '-[a-z0-9-]+$');
function assertOwnSession(session) {
  if (!OWN_SESSION_RE.test(String(session || ''))) {
    throw new Error('invalid session name (must be one of your own ' + SESSION_PREFIX + '-* sessions): ' + session);
  }
  return session;
}

function loadTmuxMeta() {
  return readJson(TMUX_META_FILE, {});
}

function saveTmuxMeta(meta) {
  writeJsonAtomic(TMUX_META_FILE, meta);
}

/* Supervision registry: threads with live agent-owned sessions that must
 * keep checking on a heartbeat until the work is done and reported.
 * { key: { channel, threadTs, sessions: [], taskSummary, lastCheck } } */
const SUPERVISION_FILE = path.join(STATE_DIR, 'supervision.json');

function loadSupervision() {
  return readJson(SUPERVISION_FILE, {});
}

function saveSupervision(reg) {
  writeJsonAtomic(SUPERVISION_FILE, reg);
}

function paneTail(text, lines, chars) {
  const arr = String(text || '').split('\n');
  return arr.slice(-(lines || 40)).join('\n').slice(-(chars || 3500));
}

const TOOL_IMPLS = {
  async tmux_create(args, ctx) {
    const name = sanitizeSessionName(args.name);
    if (await tmuxExists(name)) throw new Error('session already exists: ' + name);
    const dir = path.join(SESSIONS_DIR, name);
    fs.mkdirSync(dir, { recursive: true });
    const task = String(args.task || '').trim();
    if (!task) throw new Error('tmux_create requires a non-empty task');
    fs.writeFileSync(path.join(dir, 'TASK.md'), task + '\n');
    try { fs.unlinkSync(path.join(dir, 'RESULT.md')); } catch {}
    const meta = loadTmuxMeta();
    // Birth provenance: a session keeps the engine and model it is
    // created with for its whole life — later configuration changes
    // never migrate a running session. Recorded here so supervision
    // (and the agent) can always tell which engine a session answers
    // to; without it, an agent whose own engine changed mid-flight
    // cannot distinguish a session's exhausted engine from its own.
    meta[name] = { createdBy: ctx.userId || null, channel: ctx.channel || null, createdAt: new Date().toISOString(), task: task.slice(0, 400), engine: CONFIG.subagentEngine || null, model: (CONFIG.subagents && CONFIG.subagents.model) || null, effort: (CONFIG.subagents && CONFIG.subagents.effort) || null };
    saveTmuxMeta(meta);
    // The child runs the subagent slot's engine and model. Each engine's
    // adapter supplies its launch arguments, its first-run trust handling
    // and its ready signal: the TUIs differ in all three (one engine's
    // trust dialog even defaults to "No, exit"). Children run
    // unattended: an interactive child that stalls at a prompt stalls
    // the whole supervision loop, so adapters pre-approve what they can.
    const childEngine = ENGINES[CONFIG.subagentEngine];
    if (!childEngine) throw new Error('unknown subagent engine: ' + CONFIG.subagentEngine);
    await tmux(['new-session', '-d', '-s', name, '-c', dir, ...childEngine.childArgv(CONFIG.subagents)]);
    // Bring the TUI up: accept the trust prompt if shown, wait for ready.
    let trustAccepted = false;
    let ready = false;
    for (let i = 0; i < 25 && !ready; i++) {
      await sleep(1000);
      const pane = await capturePane(name, 40).catch(() => '');
      const trustKeys = childEngine.trustKeys ? childEngine.trustKeys(pane) : null;
      if (trustKeys) {
        for (const k of trustKeys) { await tmux(['send-keys', '-t', name, k]); await sleep(250); }
        trustAccepted = true;
        await sleep(1500);
        continue;
      }
      if (childEngine.readyDetect(pane)) ready = true;
    }
    const resPath = path.join(dir, 'RESULT.md');
    const instruction = 'Read TASK.md in this directory and carry out the task it contains. Write your final message as markdown to ' + resPath + ' (including a small results table of files changed, checks run, and status where applicable; if long, lead with a standalone summary), and finish your reply with the line TASK_COMPLETE.';
    await tmux(['send-keys', '-t', name, '-l', '--', instruction]);
    await sleep(700);
    await tmux(['send-keys', '-t', name, 'Enter']);
    await sleep(2500);
    // The first Enter occasionally lands before the composer is live and the
    // instruction sits unsubmitted (observed 2026-10-23). If the composer
    // region at the bottom of the pane still holds it, submit again.
    let nudged = false;
    const bottom = await capturePane(name, 14).catch(() => '');
    if (bottom.includes('Read TASK.md in this directory')) {
      await tmux(['send-keys', '-t', name, 'Enter']);
      nudged = true;
      await sleep(2500);
    }
    const pane = await capturePane(name, 80).catch(() => '');
    return { session: name, workdir: dir, engine: CONFIG.subagentEngine, model: (CONFIG.subagents && CONFIG.subagents.model) || null, trust_prompt_accepted: trustAccepted, tui_ready: ready, enter_nudged: nudged, status: 'task sent to the session', pane_tail: paneTail(pane, 40, 3000) };
  },

  async tmux_send(args) {
    const name = assertOwnSession(args.session);
    if (!(await tmuxExists(name))) throw new Error('no such session: ' + name);
    const meta = loadTmuxMeta();
    const hadCompleted = Boolean(meta[name] && meta[name].completedAt);
    if (hadCompleted) {
      delete meta[name].completedAt;
      saveTmuxMeta(meta);
    }
    if (args.text != null && String(args.text).length) {
      if (hadCompleted) {
        try { fs.unlinkSync(path.join(SESSIONS_DIR, name, 'RESULT.md')); } catch {}
      }
      let text = String(args.text);
      if (text.length > 1800) {
        // Long text garbles in a TUI composer; deliver it as a file instead.
        const dir = path.join(SESSIONS_DIR, name);
        fs.mkdirSync(dir, { recursive: true });
        const fname = 'INPUT-' + Date.now().toString(36) + '.md';
        fs.writeFileSync(path.join(dir, fname), text + '\n');
        text = 'Read ' + fname + ' in this directory and respond to its contents.';
      }
      await tmux(['send-keys', '-t', name, '-l', '--', text]);
      await sleep(700);
      if (args.submit !== false) await tmux(['send-keys', '-t', name, 'Enter']);
    }
    if (Array.isArray(args.keys)) {
      for (const key of args.keys) {
        if (!/^[A-Za-z0-9-]{1,16}$/.test(String(key))) throw new Error('invalid key name: ' + key);
        await tmux(['send-keys', '-t', name, String(key)]);
        await sleep(250);
      }
    }
    await sleep(1200);
    const pane = await capturePane(name, 80).catch(() => '');
    return { session: name, sent: true, pane_tail: paneTail(pane, 40, 3000) };
  },

  async tmux_read(args) {
    const name = assertOwnSession(args.session);
    if (!(await tmuxExists(name))) throw new Error('no such session: ' + name);
    const lines = Math.max(10, Math.min(400, Number(args.lines) || 120));
    const wait = Math.max(0, Math.min(120, Number(args.wait_seconds) || 0));
    let pane = await capturePane(name, lines);
    if (wait > 0) {
      const deadline = Date.now() + wait * 1000;
      let prev = pane;
      while (Date.now() < deadline) {
        await sleep(2500);
        const cur = await capturePane(name, lines);
        if (cur === prev) { pane = cur; break; }
        prev = cur;
        pane = cur;
      }
    }
    const resFile = path.join(SESSIONS_DIR, name, 'RESULT.md');
    let resultText = '';
    try { resultText = fs.readFileSync(resFile, 'utf8').trim(); } catch {}
    if (resultText) {
      return {
        session: name,
        task_complete: true,
        result_file: true,
        result_length: resultText.length,
        result: resultText.length <= 6000
          ? resultText
          : resultText.slice(0, 6000) + '\n…[truncated in preview; full RESULT.md (' + resultText.length + ' chars) will be used by tmux_complete]',
        pane: pane.slice(-6000),
      };
    }
    if (/^\s*(?:[●•◆▸❯>*]\s*)?(?:\*\*|__|`)*TASK_COMPLETE(?:\*\*|__|`)?\.?\s*$/m.test(pane)) {
      return {
        session: name,
        task_complete: true,
        result: extractPaneResult(pane).slice(0, 6000),
        pane: pane.slice(-8000),
      };
    }
    return { session: name, pane: pane.slice(-12000) };
  },

  async tmux_list() {
    let out = '';
    try { out = await tmux(['list-sessions', '-F', '#{session_name}|#{session_created_string}|#{session_windows}']); }
    catch { return { sessions: [] }; }
    const meta = loadTmuxMeta();
    const sessions = out.split('\n').filter(Boolean)
      .map((l) => { const [n, c, w] = l.split('|'); return { name: n, created: c, windows: Number(w) }; })
      .filter((s) => s.name.startsWith(SESSION_PREFIX + '-'))
      .map((s) => ({ ...s, task: (meta[s.name] || {}).task || null, createdBy: (meta[s.name] || {}).createdBy || null, engine: (meta[s.name] || {}).engine || null, model: (meta[s.name] || {}).model || null, awaitingDecision: Boolean((meta[s.name] || {}).completedAt) }));
    return { sessions };
  },

  async tmux_complete() {
    // Intercepted by the tool loop, which holds the conversation
    // context (channel, thread, key) needed to post the completion
    // summary and the Keep / Discard choice buttons.
    throw new Error('tmux_complete is only available inside a conversation');
  },

  async tmux_kill(args) {
    const name = assertOwnSession(args.session);
    if (!(await tmuxExists(name))) throw new Error('no such session: ' + name);
    await tmux(['kill-session', '-t', name]);
    const meta = loadTmuxMeta();
    delete meta[name];
    saveTmuxMeta(meta);
    return { session: name, killed: true };
  },

  async config_get() {
    let detected = detectCache.engines;
    if (!detected || Date.now() - detectCache.at > 60000) {
      detected = await detectEngines();
      detectCache = { at: Date.now(), engines: detected };
    }
    return {
      configuration: slotSummary(),
      engine: CONFIG.engine,
      subagentEngine: CONFIG.subagentEngine,
      frontEnd: { ...CONFIG.conversation, serves: 'conversation + heartbeat' },
      subAgents: { ...CONFIG.subagents },
      heartbeat: (CONFIG.heartbeat.model === CONFIG.conversation.model && CONFIG.heartbeat.effort === CONFIG.conversation.effort)
        ? { inheritsFrontEnd: true }
        : { ...CONFIG.heartbeat, inheritsFrontEnd: false },
      availableEngines: detected.map((d) => ({ name: d.name, label: d.label, installed: d.installed, likelySignedIn: d.likelySignedIn, defaultFrontEnd: d.defaultFrontEnd, defaultBackEnd: d.defaultBackEnd })),
    };
  },

  async config_set(args) {
    const slot = String(args.slot || '');
    if (!['front', 'subagents', 'heartbeat'].includes(slot)) throw new Error('config_set: slot must be front, subagents or heartbeat');
    const updates = {};
    const notes = [];
    const setModel = (key, target) => {
      const m = String(args.model);
      if (!/^[A-Za-z0-9][A-Za-z0-9._:\/-]{0,119}$/.test(m)) throw new Error('config_set: implausible model id: ' + m.slice(0, 40));
      target.model = m;
      updates[key] = m;
    };
    const setEffort = (key, target) => {
      const e = String(args.effort || '');
      if (!/^[a-z0-9-]{0,24}$/i.test(e)) throw new Error('config_set: implausible effort: ' + e.slice(0, 40));
      target.effort = e;
      updates[key] = e === '' ? null : e;
    };
    const setEngine = (which) => {
      const e = String(args.engine || '').toLowerCase();
      if (!ENGINES[e]) throw new Error('config_set: unknown engine ' + e + ' (supported: ' + Object.keys(ENGINES).join(', ') + ')');
      if (which === 'front') {
        CONFIG.engine = e;
        updates.AGENT_ENGINE = e;
        notes.push('existing conversations keep their history where the new engine can resume them; any that cannot resume restart fresh with a recap');
      } else {
        CONFIG.subagentEngine = e;
        updates.SUBAGENT_ENGINE = e;
        notes.push('applies to sessions created after this change; running sessions are untouched');
      }
    };
    if (slot === 'front') {
      if (args.engine) setEngine('front');
      if (args.model) setModel('AGENT_MODEL', CONFIG.conversation);
      if (args.effort !== undefined) setEffort('AGENT_EFFORT', CONFIG.conversation);
      if (!args.engine && !args.model && args.effort === undefined) throw new Error('config_set: nothing to change');
    } else if (slot === 'subagents') {
      if (args.engine) setEngine('subagents');
      if (args.model) setModel('SUBAGENT_MODEL', CONFIG.subagents);
      if (args.effort !== undefined) setEffort('SUBAGENT_EFFORT', CONFIG.subagents);
      if (!args.engine && !args.model && args.effort === undefined) throw new Error('config_set: nothing to change');
    } else {
      if (args.engine) throw new Error('config_set: the heartbeat shares the front-end engine; change the front slot instead');
      if (args.model) setModel('HEARTBEAT_MODEL', CONFIG.heartbeat);
      if (args.effort !== undefined) setEffort('HEARTBEAT_EFFORT', CONFIG.heartbeat);
      if (!args.model && args.effort === undefined) throw new Error('config_set: nothing to change');
      notes.push('the heartbeat now runs on its own model; to rejoin the front end, set the heartbeat model and effort back to the front-end values');
    }
    if (Object.keys(updates).length) persistEnv(updates);
    return { changed: slot, configuration: slotSummary(), notes };
  },

  async present_choices() {
    // Intercepted by the tool loop, which holds the conversation
    // context (channel, thread, key) that posting the buttons needs.
    // Reaching this stub means the call arrived outside a conversation.
    throw new Error('present_choices is only available inside a conversation');
  },
};

// Detection is mildly expensive (a version probe per engine); the
// agent may ask more than once in a conversation. Cache briefly.
let detectCache = { at: 0, engines: null };

async function executeTool(call, ctx) {
  const impl = TOOL_IMPLS[call.tool];
  if (!impl) return { error: 'unknown tool: ' + call.tool };
  return impl(call.args || {}, ctx);
}

// Extract the balanced {...} object starting at or after `from`, respecting
// string literals. Returns { json, end } or null.
function extractJsonObject(t, from) {
  const i = t.indexOf('{', from);
  if (i < 0) return null;
  let depth = 0;
  let inStr = false;
  let esc = false;
  for (let j = i; j < t.length; j++) {
    const ch = t[j];
    if (inStr) {
      if (esc) esc = false;
      else if (ch === '\\') esc = true;
      else if (ch === '"') inStr = false;
      continue;
    }
    if (ch === '"') inStr = true;
    else if (ch === '{') depth++;
    else if (ch === '}') {
      depth--;
      if (depth === 0) return { json: t.slice(i, j + 1), end: j + 1 };
    }
  }
  return null;
}

// Three outcomes: a tool call, plain prose (null), or { error } — the
// marker was present but the directive could not be extracted or
// parsed. The third outcome matters: treating a malformed directive as
// prose is how raw tool markup reaches users.
function parseToolCall(text) {
  let t = String(text || '').trim();
  t = t.replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/, '').trim();
  // Current wire format: AGENT_TOOL_CALL {json}. The marker keeps the tool
  // calls distinct from agy's native function-call machinery, which
  // otherwise mangles them in conversation history (observed 2026-10-23).
  // The agent may precede the marker line with one brief sentence for the user
  // (posted immediately as its acknowledgment) — and it sometimes appends
  // its report AFTER the JSON in the same reply. Both prose parts are
  // captured separately; a mixed reply must never be posted raw (that is
  // exactly how a raw tool call leaked to a user on 2026-10-23: the old
  // parser JSON.parse'd the whole remainder, failed on the trailing prose,
  // and the loop posted the unparsed response verbatim).
  let prose = '';
  let obj = null;
  const idx = t.indexOf('AGENT_TOOL_CALL');
  if (idx >= 0) {
    prose = t.slice(0, idx).trim();
    obj = extractJsonObject(t, idx);
  } else if (t.startsWith('{')) {
    obj = extractJsonObject(t, 0);
  }
  if (!obj) return idx >= 0 ? { error: 'malformed tool directive' } : null;
  try {
    const parsed = JSON.parse(obj.json);
    if (parsed && typeof parsed.tool === 'string' && TOOL_IMPLS[parsed.tool]) {
      if (prose.length > 700 || prose.startsWith('{')) prose = '';
      const trailing = t.slice(obj.end).trim();
      return {
        tool: parsed.tool,
        args: parsed.args || {},
        prose,
        trailingProse: trailing.length <= 4000 ? trailing : '',
      };
    }
  } catch {}
  return idx >= 0 ? { error: 'malformed tool directive' } : null;
}

/* The prose before a tool-call marker is posted to the user immediately
 * as the agent's acknowledgment — but only when it actually reads as
 * one: a single finished sentence or two, in one line, ending in
 * terminal punctuation. Strong models write exactly that. Weaker ones
 * put their working notes there — drafting that runs into the marker
 * mid-sentence ("Let me check both sessions and see where ") or raw
 * reasoning ("Draft: ...") — and posting that verbatim puts the
 * model's scratchpad in front of the user (observed in production on
 * the pi/GLM engine, 2026-10-24). Withheld prose is not an error: the
 * agent is corrected in-band and the tool still executes. */
function isPostableAck(prose) {
  const p = String(prose || '').trim();
  if (!p || p.length > 220) return false;
  if (p.includes('\n')) return false;
  if (!/[.!?…]["'”’)\]]*$/.test(p)) return false;
  if (((p.match(/[.!?…]+/g)) || []).length > 2) return false;
  if (/^(draft|thinking|reasoning|analysis|note to self|let me think)\b/i.test(p)) return false;
  return true;
}

// --- Slack rendering ---------------------------------------------------
// Agents write GitHub markdown; Slack renders its own dialect (mrkdwn)
// and shows the markdown literally — **double asterisks**, ## hashes,
// [label](url) spelled out, tables as pipe rubble (observed in
// production, 2026-10-25). The conversion is deterministic and lives in
// the outbound path, so it holds no matter what the model emits. Code
// spans and fenced blocks are never touched: what is code stays literal.

function hasMarkdownTable(text) {
  const lines = String(text || '').split('\n');
  for (let i = 0; i + 1 < lines.length; i++) {
    if (/^\s*\|.*\|\s*$/.test(lines[i]) && /^\s*\|?[\s:|-]+\|?\s*$/.test(lines[i + 1]) && lines[i + 1].includes('-')) return true;
  }
  return false;
}

function flattenMarkdownTables(text) {
  const lines = String(text || '').split('\n');
  const out = [];
  const cells = (line) => line.trim().replace(/^\||\|$/g, '').split('|').map((c) => c.trim());
  for (let i = 0; i < lines.length; i++) {
    if (/^\s*\|.*\|\s*$/.test(lines[i]) && i + 1 < lines.length && /^\s*\|?[\s:|-]+\|?\s*$/.test(lines[i + 1]) && lines[i + 1].includes('-')) {
      out.push('*' + cells(lines[i]).join(' — ') + '*');
      i += 2;
      while (i < lines.length && /^\s*\|.*\|\s*$/.test(lines[i])) {
        out.push(cells(lines[i]).join(' — '));
        i++;
      }
      i--;
      continue;
    }
    out.push(lines[i]);
  }
  return out.join('\n');
}

function convertProseChunk(t) {
  // Headings have no mrkdwn form; a bold line is the house style.
  t = t.replace(/^#{1,6}\s+(.+)$/gm, '*$1*');
  // Horizontal rules.
  t = t.replace(/^\s*(?:-{3,}|\*{3,}|_{3,})\s*$/gm, '──────────');
  // Task lists.
  t = t.replace(/^(\s*)- \[ \]\s+/gm, '$1☐ ');
  t = t.replace(/^(\s*)- \[[xX]\]\s+/gm, '$1☑ ');
  // Bold-italic, then bold, then strikethrough.
  t = t.replace(/\*\*\*([^\n*]+)\*\*\*/g, '*_$1_*');
  t = t.replace(/\*\*([^\n*]+)\*\*/g, '*$1*');
  t = t.replace(/(^|[^\w])__([^\n_]+)__(?=[^\w]|$)/g, '$1*$2*');
  t = t.replace(/~~([^\n~]+)~~/g, '~$1~');
  // Images and links.
  t = t.replace(/!\[([^\]]*)\]\((https?:[^)\s]+)\)/g, '<$2|$1>');
  t = t.replace(/\[([^\]]+)\]\((https?:[^)\s]+)\)/g, '<$2|$1>');
  t = t.replace(/<br\s*\/?>/gi, '\n');
  return t;
}

function toSlackMrkdwn(text) {
  let t = String(text || '');
  const held = [];
  const hold = (m) => { held.push(m); return '\u0001' + (held.length - 1) + '\u0002'; };
  // Fenced code blocks are literal.
  t = t.replace(/```[\s\S]*?(?:```|$)/g, hold);
  t = flattenMarkdownTables(t);
  // Inline code is literal.
  t = t.replace(/`[^`\n]+`/g, hold);
  t = convertProseChunk(t);
  t = t.replace(/\u0001(\d+)\u0002/g, (m, i) => held[Number(i)]);
  return t;
}

// Button choices (present_choices): the blocks are built by a pure
// function so the shape is testable without a live conversation. The
// conversation key and the chosen option travel in each button's value;
// the click is routed by them, not by session state.
const CHOICES_FILE = path.join(STATE_DIR, 'choices.json');
function loadChoices() { return readJson(CHOICES_FILE, {}); }
function saveChoices(store) { writeJsonAtomic(CHOICES_FILE, store); }
function choicesBlocks(question, options, key) {
  return [
    { type: 'section', text: { type: 'mrkdwn', text: toSlackMrkdwn(question).slice(0, 2900) } },
    {
      type: 'actions',
      block_id: 'agent_choices',
      elements: options.map((o) => ({
        type: 'button',
        action_id: 'agent_choice',
        text: { type: 'plain_text', text: String(o).slice(0, 70) },
        value: JSON.stringify({ k: key, o: String(o) }),
      })),
    },
  ];
}

// Last line of defense: strip any tool markup from text bound for a user.
// Removes marker tokens and any balanced {...} span that parses as a tool
// call, keeping the surrounding prose. Applied to every posted reply.
function stripToolMarkup(text) {
  let t = String(text || '');
  if (!/AGENT_TOOL_CALL|\{\s*"tool"\s*:/.test(t)) return t;
  t = t.split('AGENT_TOOL_CALL').join('');
  let out = '';
  let i = 0;
  while (i < t.length) {
    if (t[i] === '{') {
      const obj = extractJsonObject(t, i);
      if (obj) {
        try {
          const p = JSON.parse(obj.json);
          if (p && typeof p.tool === 'string') { i = obj.end; continue; }
        } catch {}
      } else if (t.slice(i).includes('"tool"')) {
        // An unbalanced fragment of a tool directive (e.g. a truncated
        // AGENT_TOOL_CALL payload): drop it and everything after it
        // rather than leak raw markup into a user-facing reply.
        break;
      }
    }
    out += t[i];
    i++;
  }
  return out.replace(/\n{3,}/g, '\n\n').trim();
}

// Everything bound for a user passes through both defenses: tool markup
// stripped, then GitHub markdown converted to the mrkdwn Slack renders.
// Conversion is idempotent (posts are sometimes sanitized twice — once
// by the caller, once by the posting path), so a second pass is a no-op.
function sanitizeForUser(text) {
  return toSlackMrkdwn(stripToolMarkup(text));
}

function chunkText(text) {
  const chunks = [];
  let rest = String(text || '').trim();
  if (!rest) return ['(empty reply)'];
  while (rest.length > MAX_SLACK_TEXT) {
    let cut = rest.lastIndexOf('\n', MAX_SLACK_TEXT);
    if (cut < MAX_SLACK_TEXT * 0.4) cut = MAX_SLACK_TEXT;
    chunks.push(rest.slice(0, cut).trim());
    rest = rest.slice(cut).trim();
  }
  if (rest) chunks.push(rest);
  return chunks;
}

const COMPLETION_QUESTION = 'Keep or discard this work?';
const COMPLETION_OPTIONS = ['Keep', 'Discard'];

// Clean a sub-agent's final message for user presentation: strip tool
// markup and standalone TASK_COMPLETE sentinels outside fenced code,
// leaving the markdown (tables, headings, code spans) intact.
function cleanSubagentResult(text) {
  let t = stripToolMarkup(String(text || ''));
  const held = [];
  t = t.replace(/```[\s\S]*?(?:```|$)/g, (m) => { held.push(m); return '\u0001' + (held.length - 1) + '\u0002'; });
  t = t.replace(/^\s*(?:\*\*|__|`)*TASK_COMPLETE(?:\*\*|__|`)?\.?\s*$/gm, '');
  t = t.replace(/\u0001(\d+)\u0002/g, (m, i) => held[Number(i)]);
  return t.replace(/\n{3,}/g, '\n\n').trim();
}

function extractPaneResult(pane) {
  const lines = String(pane || '').split('\n');
  let end = lines.length;
  for (let i = lines.length - 1; i >= 0; i--) {
    if (/^\s*(?:[●•◆▸❯>*]\s*)?(?:\*\*|__|`)*TASK_COMPLETE(?:\*\*|__|`)?\.?\s*$/.test(lines[i])) {
      end = i;
      break;
    }
  }
  let start = 0;
  for (let i = end - 1; i >= 0; i--) {
    if (lines[i].includes('finish your reply with the line TASK_COMPLETE') || lines[i].includes('line TASK_COMPLETE.')) {
      start = i + 1;
      break;
    }
  }
  return cleanSubagentResult(lines.slice(start, end).join('\n'));
}

function extractLastMarkdownTable(text) {
  const withoutCode = String(text || '').replace(/```[\s\S]*?(?:```|$)/g, '');
  const lines = withoutCode.split('\n');
  let last = null;
  for (let i = 0; i + 1 < lines.length; i++) {
    if (/^\s*\|.*\|\s*$/.test(lines[i]) && /^\s*\|?[\s:|-]+\|?\s*$/.test(lines[i + 1]) && lines[i + 1].includes('-')) {
      const start = i;
      i += 2;
      while (i < lines.length && /^\s*\|.*\|\s*$/.test(lines[i])) i++;
      last = lines.slice(start, i).join('\n').trim();
      i--;
    }
  }
  return last && last.length <= 3000 ? last : null;
}

function splitTrailingMarkdownTable(text) {
  const held = [];
  const masked = String(text || '').trim().replace(/```[\s\S]*?(?:```|$)/g, (m) => {
    held.push(m);
    return '\u0001' + (held.length - 1) + '\u0002';
  });
  const restore = (s) => s.replace(/\u0001(\d+)\u0002/g, (m, i) => held[Number(i)]);
  const lines = masked.split('\n');
  let end = lines.length - 1;
  while (end >= 0 && !lines[end].trim()) end--;
  if (end < 2 || !/^\s*\|.*\|\s*$/.test(lines[end])) return null;
  let sep = end - 1;
  while (sep >= 1 && /^\s*\|.*\|\s*$/.test(lines[sep]) && !(/^\s*\|?[\s:|-]+\|?\s*$/.test(lines[sep]) && lines[sep].includes('-'))) {
    sep--;
  }
  if (sep < 1 || !(/^\s*\|?[\s:|-]+\|?\s*$/.test(lines[sep]) && lines[sep].includes('-'))) return null;
  const header = sep - 1;
  if (!/^\s*\|.*\|\s*$/.test(lines[header])) return null;
  let tableStart = header;
  let above = header - 1;
  if (above >= 0 && !lines[above].trim()) above--;
  if (above >= 0 && /^#{1,6}\s+.+$/.test(lines[above])) tableStart = above;
  const body = restore(lines.slice(0, tableStart).join('\n')).trim();
  const table = restore(lines.slice(tableStart, end + 1).join('\n')).trim();
  if (!body || !table || table.length > 3000) return null;
  return { body, table };
}

// Replace the interactive actions block with the user's recorded choice,
// sanitizing any server-expanded table column_settings (Slack emits null
// entries for default columns, which chat.update rejects if echoed raw).
function blocksAfterChoice(origBlocks, chooserName, chosenOption) {
  const blocks = (origBlocks || [])
    .filter((b) => b && b.type !== 'actions')
    .map((b) => (b.type === 'table' && Array.isArray(b.column_settings))
      ? { ...b, column_settings: b.column_settings.map((c) => c || {}) }
      : b);
  blocks.push({
    type: 'context',
    elements: [{ type: 'mrkdwn', text: '✓ *' + chooserName + '* chose: *' + String(chosenOption).replace(/\*/g, '') + '*' }],
  });
  return blocks;
}

// Sub-agent completion post: composes the native markdown block (which
// renders the sub-agent's markdown and results table directly) with
// choicesBlocks (Keep / Discard buttons) when the result fits in one
// Slack message, and splits long results onto the postText file/chunk
// path followed by the choice card (surfacing any trailing summary
// table natively right above the buttons).
function completionPost(resultText, key, question, options) {
  const stripped = cleanSubagentResult(resultText);
  const clean = toSlackMrkdwn(stripped);
  const q = String(question || '').trim() || COMPLETION_QUESTION;
  const rawOpts = Array.isArray(options) ? options.map((o) => String(o).trim()).filter(Boolean) : [];
  const deduped = [...new Set(rawOpts)].slice(0, 5);
  const opts = deduped.length >= 2 ? deduped : [...COMPLETION_OPTIONS];
  const choicePart = choicesBlocks(q, opts, key);
  if (!stripped) {
    return { mode: 'single', stripped: '', clean: '', bodyText: '', text: toSlackMrkdwn(q), blocks: choicePart, question: q, options: opts, choiceBlocks: choicePart, trailingTable: null };
  }
  if (clean.length <= MAX_SLACK_TEXT && stripped.length <= 12000) {
    return {
      mode: 'single',
      stripped,
      clean,
      bodyText: stripped,
      text: (clean + '\n\n' + toSlackMrkdwn(q)).slice(0, MAX_SLACK_TEXT),
      blocks: [{ type: 'markdown', text: stripped }, { type: 'divider' }, ...choicePart],
      question: q,
      options: opts,
      choiceBlocks: choicePart,
      trailingTable: null,
    };
  }
  const chunks = chunkText(clean);
  let bodyText = stripped;
  let trailingTable = null;
  if (chunks.length >= 3) {
    trailingTable = !hasMarkdownTable(stripped.slice(0, MAX_SLACK_TEXT))
      ? extractLastMarkdownTable(stripped)
      : null;
  } else {
    const split = splitTrailingMarkdownTable(stripped);
    if (split) {
      bodyText = split.body;
      trailingTable = split.table;
    }
  }
  return {
    mode: 'split',
    stripped,
    clean,
    bodyText,
    chunks,
    question: q,
    options: opts,
    choiceBlocks: choicePart,
    trailingTable,
  };
}

// A usage-limit failure is not a transient error: asking again changes
// nothing until the window resets, so the user is told exactly that
// instead of being invited to retry into the same wall.
function isQuotaError(e) {
  return /usage limit|quota exceeded|\b429\b/i.test(String((e && e.message) || '') + ' ' + String((e && e.stderrTail) || ''));
}

async function main() {
  const BOT_TOKEN = process.env.SLACK_BOT_TOKEN;
  const APP_TOKEN = process.env.SLACK_APP_TOKEN;
  if (!BOT_TOKEN || !APP_TOKEN) {
    console.error('Missing SLACK_BOT_TOKEN or SLACK_APP_TOKEN (environment or ' + ENV_FILE + ')');
    process.exit(1);
  }

  const state = loadState();
  const queues = new Map(); // conversation key -> promise chain
  const userNames = new Map();
  // Optional display-name overrides (state/user-names.json): Slack's
  // users.info returns user_not_found for some accounts (e.g. the owner).
  try {
    const overrides = JSON.parse(fs.readFileSync(path.join(STATE_DIR, 'user-names.json'), 'utf8'));
    for (const [id, name] of Object.entries(overrides)) userNames.set(id, name);
  } catch {}

  async function slackApi(method, body, token) {
    const res = await fetch('https://slack.com/api/' + method, {
      method: 'POST',
      headers: {
        'Authorization': 'Bearer ' + (token || BOT_TOKEN),
        'Content-Type': 'application/json; charset=utf-8',
      },
      body: JSON.stringify(body || {}),
    });
    const data = await res.json();
    if (!data.ok) {
      if (data.error === 'ratelimited' && !body.__retried) {
        const waitS = Math.min(Number(res.headers.get('retry-after') || 1), 10);
        await new Promise((r) => setTimeout(r, waitS * 1000));
        return slackApi(method, { ...body, __retried: true }, token);
      }
      throw new Error(method + ' failed: ' + data.error);
    }
    return data;
  }

  const auth = await slackApi('auth.test', {});
  const botUserId = auth.user_id;
  log('Authenticated as', auth.user, botUserId, 'team', auth.team);

  async function userName(userId) {
    if (!userId) return 'someone';
    if (userNames.has(userId)) return userNames.get(userId);
    let name = userId;
    try {
      const info = await slackApi('users.info', { user: userId });
      name = (info.user.profile && (info.user.profile.display_name || info.user.profile.real_name)) || info.user.name || userId;
    } catch (e) {
      log('users.info failed for', userId, e.message);
    }
    userNames.set(userId, name);
    return name;
  }

  function enqueue(key, job) {
    const prev = queues.get(key) || Promise.resolve();
    const next = prev.then(job, job).catch((e) => log('queue job error', key, e.message));
    queues.set(key, next);
    return next;
  }

  // A resumed conversation can be poisoned (agy history validation rejects
  // a malformed entry and every resume then fails — observed 2026-10-23).
  // Fall back to a fresh conversation with a recap rather than dead-ending.
  async function runTurnWithFallback(promptText, convId, recapBody, key, slotName) {
    const slot = slotName || 'conversation';
    try {
      return await runSlotTurn(slot, promptText, convId, key);
    } catch (e) {
      // One retry on transient engine failures. A failed turn does not
      // append to the conversation, so re-issuing the prompt is safe.
      log('engine turn failed, retrying once:', e.message);
      await sleep(4000);
      try {
        return await runSlotTurn(slot, promptText, convId, key);
      } catch (e2) {
        if (!convId) throw e2;
        log('resumed conversation failed; restarting fresh:', e2.message);
        const rebuilt = getPersona() +
          '\n\n[System note: the earlier conversation history was lost; this is a fresh start. The user message you are answering is: "' + (recapBody || '') + '"]\n' +
          promptText;
        return runSlotTurn(slot, rebuilt, null, key);
      }
    }
  }

  async function postText(channel, threadTs, text) {
    const stripped = stripToolMarkup(text);
    const clean = toSlackMrkdwn(stripped);
    if (!clean.trim()) return;
    // A reply carrying a markdown table goes out as a markdown block,
    // which Slack renders natively (tables included), with the
    // converted text as the fallback every client and notification
    // shows. Longer or mixed replies take the text path, where the
    // converter has already flattened any table into readable lines.
    if (hasMarkdownTable(stripped) && clean.length <= MAX_SLACK_TEXT) {
      try {
        const msg = { channel, text: clean, blocks: [{ type: 'markdown', text: stripped.trim().slice(0, 12000) }] };
        if (threadTs) msg.thread_ts = threadTs;
        await slackApi('chat.postMessage', msg);
        return;
      } catch (e) {
        log('markdown block post failed, falling back to text:', e.message);
      }
    }
    const chunks = chunkText(clean);
    if (chunks.length >= 3) {
      // A wall of chunks reads badly and buries the thread; the full
      // reply travels as a file and the opening chunk is the message.
      // Needs the files:write scope — without it the upload fails and
      // the plain chunk path below carries the reply, as before.
      try {
        await uploadTextFile(channel, threadTs, stripped.trim(), chunks[0]);
        return;
      } catch (e) {
        log('file attach failed, falling back to chunks:', e.message);
      }
    }
    const maxChunks = 6;
    for (const c of chunks.slice(0, maxChunks)) {
      const msg = { channel, text: c };
      if (threadTs) msg.thread_ts = threadTs;
      await slackApi('chat.postMessage', msg);
    }
    if (chunks.length > maxChunks) {
      const restCount = chunks.length - maxChunks;
      const msg = { channel, text: '_(…' + restCount + ' more section' + (restCount === 1 ? '' : 's') + ' omitted; add the files:write scope to receive very long outputs as an attached file.)_' };
      if (threadTs) msg.thread_ts = threadTs;
      await slackApi('chat.postMessage', msg);
    }
  }

  async function uploadTextFile(channel, threadTs, fullText, leadChunk) {
    const name = 'reply-' + new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-') + '.md';
    const form = new FormData();
    form.append('file', new Blob([fullText], { type: 'text/markdown' }), name);
    form.append('filename', name);
    form.append('channels', channel);
    if (threadTs) form.append('thread_ts', threadTs);
    form.append('initial_comment', leadChunk + '\n\n_(The full reply is attached as a file.)_');
    const res = await fetch('https://slack.com/api/files.uploadV2', {
      method: 'POST',
      headers: { Authorization: 'Bearer ' + BOT_TOKEN },
      body: form,
    });
    const data = await res.json();
    if (!data.ok) throw new Error('files.uploadV2 failed: ' + data.error);
  }

  function recordChoice(ts, entry) {
    const store = loadChoices();
    store[ts] = { ...entry, postedAt: Date.now() };
    for (const k of Object.keys(store)) {
      if (Date.now() - (store[k].postedAt || 0) > 7 * 24 * 3600 * 1000) delete store[k];
    }
    saveChoices(store);
  }

  // present_choices: the question is posted as a section + actions
  // block; the pending record is persisted so a click still routes
  // after a service restart. The tool result tells the agent to end
  // its turn — the answer arrives as the user's next message, by tap
  // (handleBlockAction) or by typing, which counts the same.
  async function presentChoices(args, ctx) {
    if (args && (args.result || args.summary)) {
      return postCompletion({ ...args, result: args.result || args.summary }, ctx);
    }
    const question = String((args && args.question) || '').trim();
    if (!question) throw new Error('present_choices requires a question');
    let options = Array.isArray(args && args.options) ? args.options.map((o) => String(o).trim()).filter(Boolean) : [];
    options = [...new Set(options)].slice(0, 5);
    if (options.length < 2) throw new Error('present_choices requires at least two distinct options');
    if (!ctx._rawChoice && (hasMarkdownTable(question) || question.length > 2900)) {
      const splitIdx = question.lastIndexOf('\n\n');
      const tail = splitIdx > 0 ? question.slice(splitIdx + 2).trim() : '';
      const isKeepDiscard = options.some((o) => /\bkeep\b/i.test(o)) && options.some((o) => /\bdiscard\b/i.test(o));
      const fallbackQ = isKeepDiscard ? COMPLETION_QUESTION : 'Choose an option:';
      const qPart = tail && tail.length <= 300 && !hasMarkdownTable(tail) ? tail : fallbackQ;
      const bodyPart = tail === qPart ? question.slice(0, splitIdx).trim() : question;
      return postCompletion({ result: bodyPart, question: qPart, options }, ctx);
    }
    const msg = { channel: ctx.channel, text: toSlackMrkdwn(question).slice(0, MAX_SLACK_TEXT), blocks: choicesBlocks(question, options, ctx.key) };
    if (ctx.threadTs) msg.thread_ts = ctx.threadTs;
    const res = await slackApi('chat.postMessage', msg);
    recordChoice(res.ts, { key: ctx.key, channel: ctx.channel, threadRoot: ctx.threadRoot || null, question: question.slice(0, 300) });
    return {
      presented: true,
      options,
      note: 'The question and its options are now in front of the user as buttons. End your turn with one brief line (for example, that you are awaiting their choice) and nothing more — do not repeat the question or the options in prose. Their tap, or a typed answer, arrives as their next message.',
    };
  }

  async function resolveCompletionResult(sessionName, explicitResult) {
    const argResult = String(explicitResult || '').trim();
    let fileResult = '';
    if (sessionName) {
      try { fileResult = fs.readFileSync(path.join(SESSIONS_DIR, sessionName, 'RESULT.md'), 'utf8').trim(); } catch {}
    }
    if (fileResult && (!argResult || argResult.includes('[truncated in preview;') || (fileResult.length > 6000 && argResult.length < fileResult.length * 0.8))) {
      return fileResult;
    }
    if (argResult) return argResult;
    if (fileResult) return fileResult;
    if (sessionName && (await tmuxExists(sessionName))) {
      const pane = await tmux(['capture-pane', '-t', sessionName, '-p', '-J', '-S', '-400']).catch(() => '');
      return extractPaneResult(pane);
    }
    return '';
  }

  // tmux_complete: posts the sub-agent's markdown completion summary
  // alongside an actionable Keep / Discard choice, reusing the native
  // markdown block when it fits one message, postText's file/chunk
  // path when the result is very long, and choicesBlocks + choices.json
  // so handleBlockAction routes the user's decision back into the turn.
  async function postCompletion(args, ctx) {
    const sessionName = args && args.session ? assertOwnSession(args.session) : null;
    const rawResult = await resolveCompletionResult(sessionName, args && args.result);
    const plan = completionPost(rawResult, ctx.key, args && args.question, args && args.options);
    if (!plan.stripped) {
      throw new Error('tmux_complete requires non-empty result text (pass result or a session with output)');
    }
    const rawChoiceCtx = { ...ctx, _rawChoice: true };
    if (plan.mode === 'single') {
      try {
        const msg = { channel: ctx.channel, text: plan.text, blocks: plan.blocks };
        if (ctx.threadTs) msg.thread_ts = ctx.threadTs;
        const res = await slackApi('chat.postMessage', msg);
        recordChoice(res.ts, {
          key: ctx.key,
          channel: ctx.channel,
          threadRoot: ctx.threadRoot || null,
          question: plan.question.slice(0, 300),
          session: sessionName,
          fallbackBlocks: plan.blocks.filter((b) => b.type !== 'actions'),
        });
      } catch (e) {
        log('completion markdown block failed, falling back to postText + presentChoices:', e.message);
        await postText(ctx.channel, ctx.threadTs, plan.stripped);
        await presentChoices({ question: plan.question, options: plan.options }, rawChoiceCtx);
      }
    } else {
      await postText(ctx.channel, ctx.threadTs, plan.bodyText);
      if (plan.trailingTable) {
        try {
          const cardBlocks = [{ type: 'markdown', text: plan.trailingTable }, { type: 'divider' }, ...plan.choiceBlocks];
          const cardText = (toSlackMrkdwn(plan.trailingTable) + '\n\n' + toSlackMrkdwn(plan.question)).slice(0, MAX_SLACK_TEXT);
          const msg = { channel: ctx.channel, text: cardText, blocks: cardBlocks };
          if (ctx.threadTs) msg.thread_ts = ctx.threadTs;
          const res = await slackApi('chat.postMessage', msg);
          recordChoice(res.ts, {
            key: ctx.key,
            channel: ctx.channel,
            threadRoot: ctx.threadRoot || null,
            question: plan.question.slice(0, 300),
            session: sessionName,
            fallbackBlocks: cardBlocks.filter((b) => b.type !== 'actions'),
          });
        } catch (e) {
          log('trailing table block failed, falling back to presentChoices:', e.message);
          if (plan.bodyText !== plan.stripped) await postText(ctx.channel, ctx.threadTs, plan.trailingTable);
          await presentChoices({ question: plan.question, options: plan.options }, rawChoiceCtx);
        }
      } else {
        await presentChoices({ question: plan.question, options: plan.options }, rawChoiceCtx);
      }
    }
    if (sessionName) {
      const meta = loadTmuxMeta();
      if (meta[sessionName]) {
        meta[sessionName] = { ...meta[sessionName], completedAt: new Date().toISOString() };
        saveTmuxMeta(meta);
      }
    }
    return {
      completed: true,
      session: sessionName,
      mode: plan.mode,
      options: plan.options,
      note: 'The completion summary and the Keep / Discard choice buttons are now in front of the user. Leave the session alive until the user answers so you can act on their choice (keep or discard). End your turn now with NO_UPDATE and nothing more — do not repeat the summary or the options.',
    };
  }

  // A button click on a present_choices question. The click is the
  // user's answer: the buttons are replaced by the verdict on the
  // original message, and the choice is injected into the conversation
  // as the user's next message, so the engine simply continues.
  async function handleBlockAction(payload) {
    const action = (payload.actions || [])[0];
    if (!action || action.action_id !== 'agent_choice') return;
    let enc = null;
    try { enc = JSON.parse(action.value || ''); } catch { return; }
    if (!enc || !enc.o) return;
    const userId = payload.user && payload.user.id;
    const channel = payload.channel && payload.channel.id;
    const msgTs = payload.message && payload.message.ts;
    if (!userId || userId === botUserId || !channel || !msgTs) return;
    const store = loadChoices();
    const rec = store[msgTs];
    if (rec) { delete store[msgTs]; saveChoices(store); }
    const key = (rec && rec.key) || enc.k;
    if (!key) return;
    const name = await userName(userId);
    const updateText = (payload.message && payload.message.text) || 'Choice recorded';
    try {
      const blocks = blocksAfterChoice((payload.message && payload.message.blocks) || [], name, enc.o);
      await slackApi('chat.update', { channel, ts: msgTs, text: updateText, blocks });
    } catch (e) {
      if (rec && Array.isArray(rec.fallbackBlocks)) {
        try {
          await slackApi('chat.update', { channel, ts: msgTs, text: updateText, blocks: blocksAfterChoice(rec.fallbackBlocks, name, enc.o) });
        } catch (e2) {
          log('choice update failed', e2.message);
        }
      } else {
        log('choice update failed', e.message);
      }
    }
    const isDm = channel.startsWith('D');
    const evt = {
      user: userId,
      channel,
      channel_type: isDm ? 'im' : 'channel',
      thread_ts: (rec && rec.threadRoot) || (payload.message && payload.message.thread_ts) || undefined,
      ts: msgTs,
      text: String(enc.o),
    };
    log('choice received', key, JSON.stringify(enc.o));
    handleMessage(evt, !isDm);
  }

  // Assistant thread status (assistant.threads.setStatus): Slack's
  // typing-indicator analogue for agent apps. Pure presentation -
  // best effort, fire-and-forget, never fails a turn. Slack clears the
  // indicator automatically when the app posts a reply, so paths that
  // post mid-work re-apply it while supervision continues.
  const STATUS_LOADING = {
    thinking: ['is thinking...', 'is reviewing the data...', 'is considering the variables...', 'is formulating a response...'],
    working: ['is working on it...', 'is gathering the relevant data...', 'is verifying the details...', 'is assembling the results...'],
  };
  /* Instance flavor: the loading phrases are part of the agent's
   * persona, so they are data, not code — an optional status-lines.json
   * next to identity.md, shaped {thinking: [...], working: [...]}.
   * Read fresh at each use (the file is tiny) and applied over the
   * neutral built-ins above; absent or malformed means the defaults.
   * (The generic build originally hardcoded the neutral lines and
   * silently flattened two production agents' persona phrases when
   * they were migrated onto it — 2026-10-24.) */
  const STATUS_LINES_FILE = path.join(ROOT_DIR, 'status-lines.json');
  function statusLines(phase) {
    try {
      const parsed = JSON.parse(fs.readFileSync(STATUS_LINES_FILE, 'utf8'));
      const arr = parsed && parsed[phase];
      if (Array.isArray(arr) && arr.length && arr.every((x) => typeof x === 'string' && x)) return arr;
    } catch { /* fall through to the built-in defaults */ }
    return STATUS_LOADING[phase] || STATUS_LOADING.thinking;
  }
  const threadStatus = new Map();
  function applyThreadStatus(key) {
    const s = threadStatus.get(key);
    if (!s) return;
    // The status line is where a waiting user looks. While sub agents
    // (the agent's tmux sessions) are running, say so — with the count —
    // even when the agent itself is idle-waiting on them: a supervised
    // thread must never look dead while work is alive.
    const suffix = s.count > 0 ? ' · ' + s.count + ' sub agent' + (s.count === 1 ? '' : 's') : '';
    slackApi('assistant.threads.setStatus', {
      channel_id: s.channel, thread_ts: s.threadTs,
      status: s.status + suffix, loading_messages: s.loading,
    }).catch((e) => log('setStatus failed', key, e.message));
  }
  function setThreadStatus(key, channel, threadTs, phase, count) {
    if (!channel || !threadTs) return;
    const loading = statusLines(phase);
    const prev = threadStatus.get(key);
    threadStatus.set(key, {
      channel, threadTs, status: loading[0], loading,
      count: typeof count === 'number' ? count : (prev ? prev.count || 0 : 0),
    });
    applyThreadStatus(key);
  }
  function clearThreadStatus(key) {
    const s = threadStatus.get(key);
    threadStatus.delete(key);
    if (!s) return;
    slackApi('assistant.threads.setStatus', { channel_id: s.channel, thread_ts: s.threadTs, status: '' }).catch(() => {});
  }

  async function liveAmong(names) {
    const live = [];
    for (const s of names || []) { if (await tmuxExists(s)) live.push(s); }
    return live;
  }

  async function supervisedAmong(names) {
    const live = await liveAmong(names);
    const meta = loadTmuxMeta();
    return live.filter((s) => !(meta[s] && meta[s].completedAt));
  }

  // Supervision efficiency: most heartbeat checks during long work find
  // screens that have not changed since the last model check — spending
  // a full engine turn to learn that burns the subscription for a
  // NO_UPDATE. The service therefore hashes each supervised session's
  // visible screen (footer excluded: it holds clocks and counters) and
  // skips the model turn while nothing has changed, with a forced model
  // check every third cycle as the backstop. A session ending always
  // runs the turn: finished work must be collected and reported.
  async function paneHash(name) {
    try {
      const out = await tmux(['capture-pane', '-t', name, '-p']);
      const lines = String(out).split('\n');
      let body = lines.slice(0, Math.max(0, lines.length - 3)).join('\n');
      try {
        const st = fs.statSync(path.join(SESSIONS_DIR, name, 'RESULT.md'));
        body += '\nresult:' + st.size + ':' + st.mtimeMs;
      } catch {}
      return crypto.createHash('sha1').update(body).digest('hex');
    } catch { return null; }
  }
  async function paneHashesFor(names) {
    const hashes = {};
    for (const n of names || []) hashes[n] = await paneHash(n);
    return hashes;
  }


  // The shared tool loop for user turns and heartbeat turns. Handles the
  // prose acknowledgment (posted via opts.onProse on the first tool call),
  // tracks sessions created during the turn, and applies the soft limit:
  // a turn that has run for several minutes with live sessions wraps up
  // with a brief word to the user, and the heartbeat takes over.
  async function runToolLoop(key, result, opts) {
    const createdSessions = [];
    const resumedSessions = [];
    const userProse = [];
    const loopStart = Date.now();
    let ackPosted = false;
    let ackNoteGiven = false;
    let trailingPosted = false;
    let completionPosted = false;
    let pendingNote = '';
    let protocolErrors = 0;
    for (let i = 0; i < MAX_TOOL_CALLS_PER_TURN; i++) {
      const call = parseToolCall(result.response);
      if (!call) break;
      if (call.error) {
        // A malformed directive is never posted and never executed:
        // correct the agent in-band and let it re-issue, bounded.
        protocolErrors++;
        log('protocol error', key, 'attempt', protocolErrors);
        if (protocolErrors >= 3) break;
        result = await opts.runTurn('[System: your previous reply contained a malformed AGENT_TOOL_CALL directive that could not be executed. Reply again: either exactly one well-formed AGENT_TOOL_CALL line, or your final answer in plain prose with no marker.]', state[key] || null);
        if (result.conversation_id) {
          state[key] = result.conversation_id;
          saveState(state);
        }
        continue;
      }
      log('tool', key, call.tool, JSON.stringify(call.args).slice(0, 200));
      if (!ackPosted && call.prose && opts.onProse) {
        if (isPostableAck(call.prose)) {
          ackPosted = true;
          try { await opts.onProse(call.prose); } catch (e) { log('ack post failed', e.message); }
        } else if (!ackNoteGiven) {
          ackNoteGiven = true;
          log('ack prose withheld', key, JSON.stringify(call.prose).slice(0, 120));
          pendingNote += '\n[Note: the text before your tool call was not shown to the user — it did not read as a finished acknowledgment. Before a tool call, write either nothing at all or one brief finished sentence.]';
        }
      }
      if (call.trailingProse) {
        // The agent combined a tool call with a message to the user. Post the
        // message, execute the call, and correct it in-band — never let
        // the combined raw reply reach the user.
        userProse.push(call.trailingProse);
        if (!trailingPosted && opts.onProse) {
          trailingPosted = true;
          try { await opts.onProse(call.trailingProse); } catch (e) { log('prose post failed', e.message); }
        }
        pendingNote += '\n[Note: your previous reply combined a tool call with a message to the user. That message has been posted. Do not repeat it, and never combine the two again.]';
      }
      let toolResult;
      try {
        const convCtx = {
          key,
          channel: opts.channel,
          threadTs: opts.replyThreadTs || null,
          threadRoot: opts.threadRoot || null,
        };
        if (call.tool === 'present_choices') {
          toolResult = await presentChoices(call.args, convCtx);
        } else if (call.tool === 'tmux_complete') {
          toolResult = await postCompletion(call.args, convCtx);
        } else {
          toolResult = await executeTool(call, { userId: opts.userId, channel: opts.channel });
        }
      } catch (e) {
        toolResult = { error: e.message };
      }
      if (toolResult && toolResult.completed) completionPosted = true;
      if (call.tool === 'tmux_create' && toolResult && toolResult.session) createdSessions.push(toolResult.session);
      if (call.tool === 'tmux_send' && toolResult && toolResult.session && !createdSessions.includes(toolResult.session) && !resumedSessions.includes(toolResult.session)) {
        resumedSessions.push(toolResult.session);
      }
      log('tool result', key, call.tool, JSON.stringify(toolResult).slice(0, 200));
      if (opts.onTool) { try { await opts.onTool(call.tool); } catch (e) { /* status is decoration */ } }
      if ((call.tool === 'tmux_create' || call.tool === 'tmux_send' || call.tool === 'tmux_kill' || call.tool === 'tmux_complete') && opts.onSubAgents) {
        const watchedNow = [...new Set([...createdSessions, ...resumedSessions, ...((opts.knownSessions) || [])])];
        try { opts.onSubAgents((await supervisedAmong(watchedNow)).length); } catch (e) { /* status is decoration */ }
      }
      let wrapUp = false;
      const watched = [...new Set([...createdSessions, ...resumedSessions, ...((opts.knownSessions) || [])])];
      if (Date.now() - loopStart > TURN_SOFT_LIMIT_MS && watched.length) {
        if ((await supervisedAmong(watched)).length) wrapUp = true;
      }
      const afterToolPrompt = wrapUp
        ? '\nYou have been working on this for several minutes and the user has had no word from you. End this turn NOW with a brief message to the user, in your own words, that the work is under way and what you are attending to. Do not call a tool this turn. You will be prompted again in five minutes to check progress, steer, and report.'
        : (call.tool === 'tmux_complete' && toolResult && toolResult.completed)
          ? '\nIf another session still requires a tmux action right now, reply with exactly one AGENT_TOOL_CALL line and nothing else. Otherwise, reply with NO_UPDATE and nothing else — the completion summary and Keep / Discard buttons have already been posted.'
          : '\nIf another tmux action is required, reply with exactly one AGENT_TOOL_CALL line and nothing else. Otherwise, reply with your final answer to the user.';
      const followup = '[Tool result: ' + call.tool + ']\n' + JSON.stringify(toolResult).slice(0, TOOL_RESULT_CAP) +
        afterToolPrompt +
        pendingNote;
      pendingNote = '';
      result = await opts.runTurn(followup, state[key] || null);
      if (result.conversation_id) {
        state[key] = result.conversation_id;
        saveState(state);
      }
      if (wrapUp) break;
    }
    return { result, createdSessions, resumedSessions, userProse, completionPosted };
  }

  async function registerSupervision(key, target, sessionNames, taskSummary) {
    // Merge with whatever the registry already holds for this thread: a
    // follow-up turn that creates no session must not strand the work
    // already running under supervision (found in review, 2026-10-23).
    const existingReg = loadSupervision();
    const prevSessions = (existingReg[key] && existingReg[key].sessions) || [];
    const live = await supervisedAmong([...new Set([...prevSessions, ...(sessionNames || [])])]);
    const reg = loadSupervision();
    if (!live.length) {
      if (reg[key]) { delete reg[key]; saveSupervision(reg); }
      return live;
    }
    reg[key] = {
      channel: target.channel,
      threadTs: target.threadTs || null,
      statusThreadTs: target.statusThreadTs || target.threadTs || null,
      sessions: live,
      taskSummary: taskSummary || (reg[key] || {}).taskSummary || '',
      lastCheck: Date.now(),
      paneHashes: await paneHashesFor(live),
      skips: 0,
    };
    saveSupervision(reg);
    log('supervision registered', key, live.join(','));
    return live;
  }

  async function heartbeatTurn(key, entry) {
    const live = await supervisedAmong(entry.sessions);
    const ended = (entry.sessions || []).filter((s) => !live.includes(s));
    const existing = state[key];
    // Annotate each session with the engine it was BORN with (from the
    // tmux metadata written at creation). After a configuration change
    // the agent's own engine and a session's engine can differ, and a
    // session stalled on its engine's usage limit reads exactly like
    // the agent itself being limited — the conflation this prevents
    // (observed in production 2026-10-24).
    const meta = loadTmuxMeta();
    const describe = (s) => {
      const m = meta[s] || {};
      return m.engine ? s + ' (created on ' + m.engine + (m.model ? ' / ' + m.model : '') + ')' : s;
    };
    const listText = live.length ? live.map(describe).join(', ') : 'none — all sessions for this task have ended';
    const endedNote = ended.length ? '\nSessions no longer running since last check: ' + ended.map(describe).join(', ') + '.' : '';
    const foreign = live.filter((s) => (meta[s] || {}).engine && meta[s].engine !== CONFIG.subagentEngine);
    const foreignNote = foreign.length
      ? '\nNote: ' + foreign.map(describe).join(', ') + ' — sessions keep the engine they were created with; your current sub-agent engine is ' + CONFIG.subagentEngine + '. If one of those sessions is stuck on a usage limit, that is its own engine\'s limit, not yours: do not keep re-trying it. Either leave it parked until its limit resets, or preserve what it has gathered and move its work to a fresh session on your current engine.'
      : '';
    const hb = '[Heartbeat]\nSessions still running for this task: ' + listText + '.' + endedNote + foreignNote + '\n' +
      'Check on the work now: read each running session, steer any that are stuck or asking something (a numbered permission menu takes Enter alone), and when a session has finished its task (TASK_COMPLETE), call tmux_complete to post its completion summary and ask the user whether to keep or discard the work, leaving the session ready until they choose. ' +
      'If there is meaningful interim progress or a question the user must answer, reply with that message for the user, in your own words and with no mention of the machinery. ' +
      'If you have posted completion via tmux_complete or the work is simply still in progress with nothing new worth reporting, reply with exactly NO_UPDATE and nothing else.';
    const prompt = existing ? hb : getPersona() + '\n\n' + hb;
    log('heartbeat turn', key, 'live=' + live.length);
    if (live.length) setThreadStatus(key, entry.channel, entry.statusThreadTs || entry.threadTs, 'working');
    try {
      let result = await runTurnWithFallback(prompt, existing || null, entry.taskSummary || '', key, 'heartbeat');
      if (result.conversation_id) {
        state[key] = result.conversation_id;
        saveState(state);
      }
      const out = await runToolLoop(key, result, {
        userId: null,
        channel: entry.channel,
        replyThreadTs: entry.threadTs || null,
        threadRoot: entry.statusThreadTs || entry.threadTs || null,
        knownSessions: entry.sessions || [],
        onSubAgents: (n) => setThreadStatus(key, entry.channel, entry.statusThreadTs || entry.threadTs, 'working', n),
        runTurn: (pt, cid) => runTurnWithFallback(pt, cid, entry.taskSummary || '', key, 'heartbeat'),
      });
      result = out.result;
      let reply = sanitizeForUser(String(result.response || '').trim());
      const extras = (out.userProse || []).map(sanitizeForUser).filter(Boolean);
      if (reply === 'NO_UPDATE' && extras.length) reply = extras.join('\n\n');
      else if (reply && reply !== 'NO_UPDATE' && extras.length) reply = extras.join('\n\n') + '\n\n' + reply;
      if (reply && reply !== 'NO_UPDATE') {
        await postText(entry.channel, entry.threadTs, reply);
        log('heartbeat update posted', key);
        applyThreadStatus(key);
      } else {
        log('heartbeat no update', key);
      }
      const reg = loadSupervision();
      const current = reg[key] || entry;
      const stillLive = await supervisedAmong([...(current.sessions || []), ...out.createdSessions, ...out.resumedSessions]);
      if (stillLive.length) {
        reg[key] = { ...current, sessions: stillLive, lastCheck: Date.now(), paneHashes: await paneHashesFor(stillLive), skips: 0 };
        saveSupervision(reg);
        setThreadStatus(key, entry.channel, entry.statusThreadTs || entry.threadTs, 'working', stillLive.length);
      } else if (reg[key]) {
        delete reg[key];
        saveSupervision(reg);
        log('supervision complete', key);
        clearThreadStatus(key);
      }
    } catch (e) {
      log('heartbeat turn failed', key, e.message);
      if (isQuotaError(e)) {
        // The engine's window is exhausted; the child is not at
        // fault, and its screen was observed this cycle. Seed the
        // pane hashes anyway, so the deterministic check can skip
        // subsequent cycles silently instead of spending an attempt
        // against a dead quota every five minutes. When the pane
        // changes - or the every-third-cycle forced check arrives
        // after the window resets - a turn runs again and real
        // supervision resumes.
        try {
          const reg = loadSupervision();
          const cur = reg[key];
          if (cur && (cur.sessions || []).length) {
            reg[key] = { ...cur, paneHashes: await paneHashesFor(cur.sessions), lastCheck: Date.now() };
            saveSupervision(reg);
            log('heartbeat hashes seeded despite quota (deterministic skips engaged)', key);
          }
        } catch { /* best effort */ }
      }
    }
  }

  function startHeartbeat() {
    setInterval(() => {
      const reg = loadSupervision();
      const now = Date.now();
      for (const key of Object.keys(reg)) {
        const entry = reg[key];
        // Waiting is not dead: re-apply the (count-bearing) status on
        // supervised threads between turns so the indicator persists.
        if (threadStatus.has(key)) applyThreadStatus(key);
        if (now - (entry.lastCheck || 0) < HEARTBEAT_MS) continue;
        entry.lastCheck = now;
        saveSupervision(reg);
        enqueue(key, async () => {
          const curEntry = loadSupervision()[key];
          if (!curEntry) return;
          const liveNow = await supervisedAmong(curEntry.sessions || []);
          const sameSet = liveNow.length === (curEntry.sessions || []).length &&
            liveNow.every((s) => (curEntry.sessions || []).includes(s));
          if (sameSet && liveNow.length && curEntry.paneHashes && (curEntry.skips || 0) < 2) {
            const nowHashes = await paneHashesFor(liveNow);
            if (liveNow.every((s) => nowHashes[s] && curEntry.paneHashes[s] === nowHashes[s])) {
              const reg2 = loadSupervision();
              if (reg2[key]) {
                reg2[key] = { ...reg2[key], skips: (reg2[key].skips || 0) + 1, lastCheck: Date.now() };
                saveSupervision(reg2);
              }
              log('heartbeat skipped (no change)', key);
              return;
            }
          }
          await heartbeatTurn(key, curEntry);
        });
      }
    }, HEARTBEAT_TICK_MS);
    log('heartbeat armed (5m cycle)');
  }

  /* ---- first-boot setup conversation ----
   * Until the agent has an identity and a working engine, DMs run a
   * short deterministic conversation instead of a model turn: pick an
   * engine from what detection finds on this machine, accept or
   * adjust its default model pair, give the persona brief. Choices
   * persist through persistEnv (the one write path) and apply live;
   * the next message after setup bootstraps a normal conversation -
   * getPersona reads identity.md fresh every time, so no restart or
   * cache handling is needed. Setup belongs to DMs; a channel mention
   * during setup gets a pointer, not a half-finished flow. */
  const SETUP_FILE = path.join(STATE_DIR, 'setup.json');
  function loadSetup() { try { return JSON.parse(fs.readFileSync(SETUP_FILE, 'utf8')); } catch { return null; } }
  function saveSetup(x) { try { writeJsonAtomic(SETUP_FILE, x); } catch (e) { log('setup state save failed:', e.message); } }
  let setupChecked = false;
  let setupState = null;
  async function setupActive() {
    if (setupChecked) return !!setupState;
    setupChecked = true;
    const prior = loadSetup();
    if (prior && prior.done) return false;
    if (prior && prior.step) { setupState = prior; return true; }
    let identityMissing = true;
    try { identityMissing = !fs.readFileSync(IDENTITY_FILE, 'utf8').trim(); } catch { /* missing */ }
    const engineMissing = !resolveEngineBin(CONFIG.engine);
    if (identityMissing || engineMissing) {
      setupState = { step: 'engine' };
      saveSetup(setupState);
      return true;
    }
    saveSetup({ done: true });
    return false;
  }
  function parseEnginePick(body, usable) {
    const n = parseInt(body, 10);
    if (!isNaN(n) && usable[n - 1]) return usable[n - 1];
    const low = String(body || '').toLowerCase();
    if (!low) return null;
    return usable.find((d) => d.name === low || d.label.toLowerCase().includes(low)) || null;
  }
  function modelsPrompt(d) {
    return 'Engine: ' + d.label + '.\n\nSecond, the models. My defaults for this engine:\n- Front end (conversation + heartbeat): ' + d.defaultFrontEnd + '\n- Sub agents (the heavy lifting): ' + d.defaultBackEnd + (d.defaultBackEndEffort ? ' @ ' + d.defaultBackEndEffort : '') + '\n\nReply OK to accept - you can change either later just by asking me - or tell me changes like "front <model>" / "back <model>".';
  }
  async function setupTurn(channel, threadTs, rawBody) {
    const body = String(rawBody || '').trim();
    const post = (t) => postText(channel, threadTs, t);
    if (!setupState) setupState = { step: 'engine' };
    if (setupState.step === 'engine') {
      const detected = await detectEngines();
      const usable = detected.filter((d) => d.installed);
      if (!usable.length) {
        await post('Welcome. Before I can be anyone, I need an engine - one of the agent CLIs - and this machine has none installed yet. Any of these will do:\n' + detected.map((d) => '- ' + d.label + ': ' + (ENGINE_INFO[d.name] || {}).install).join('\n') + '\n\nInstall one, sign in, and message me again.');
        return;
      }
      const pick = parseEnginePick(body, usable);
      if (pick) {
        setupState.engine = pick.name;
        setupState.step = 'models';
        saveSetup(setupState);
        await post(modelsPrompt(pick));
        return;
      }
      await post('Welcome - let\'s set me up; three short steps.\n\nFirst, my engine. I found these on this machine:\n' + usable.map((d, i) => (i + 1) + '. ' + d.label + (d.likelySignedIn ? ' (signed in)' : ' (installed; sign-in not confirmed)') + ' - front end ' + d.defaultFrontEnd + ', sub agents ' + d.defaultBackEnd + (d.defaultBackEndEffort ? ' @ ' + d.defaultBackEndEffort : '')).join('\n') + '\n\nReply with a number.');
      return;
    }
    if (setupState.step === 'models') {
      const detected = await detectEngines();
      const d = detected.find((x) => x.name === setupState.engine) || { label: setupState.engine, defaultFrontEnd: ENGINE_FRONTEND_MODELS[setupState.engine], defaultBackEnd: ENGINE_WORKER_MODELS[setupState.engine], defaultBackEndEffort: ENGINE_WORKER_EFFORTS[setupState.engine] };
      const low = body.toLowerCase();
      if (low === 'ok' || low === 'okay' || low === 'yes' || low === '') {
        setupState.front = d.defaultFrontEnd;
        setupState.back = d.defaultBackEnd;
        setupState.backEffort = d.defaultBackEndEffort || '';
      } else {
        const fm = body.match(/front[=:\s]+(\S+)/i);
        const bm = body.match(/back[=:\s]+(\S+)/i);
        if (!fm && !bm) { await post('Reply OK to accept the defaults, or tell me changes like "front <model>" / "back <model>".'); return; }
        setupState.front = fm ? fm[1] : d.defaultFrontEnd;
        setupState.back = bm ? bm[1] : d.defaultBackEnd;
        setupState.backEffort = d.defaultBackEndEffort || '';
      }
      setupState.step = 'persona';
      saveSetup(setupState);
      await post('Engine: ' + d.label + '. Front end: ' + setupState.front + '. Sub agents: ' + setupState.back + (setupState.backEffort ? ' @ ' + setupState.backEffort : '') + '.\n\nLast step: in a sentence or two, who should I be? A name, a character, a voice - this becomes my identity, and you can refine it any time.');
      return;
    }
    if (setupState.step === 'persona') {
      if (body.length < 3) { await post('Give me at least a short brief - a name and a sentence about how I should come across.'); return; }
      fs.writeFileSync(IDENTITY_FILE, '# Identity\n\n' + body + '\n');
      const updates = { AGENT_ENGINE: setupState.engine };
      if (setupState.front && setupState.front !== ENGINE_FRONTEND_MODELS[setupState.engine]) updates.AGENT_MODEL = setupState.front;
      if (setupState.back && setupState.back !== ENGINE_WORKER_MODELS[setupState.engine]) updates.SUBAGENT_MODEL = setupState.back;
      if (Object.keys(updates).length) persistEnv(updates);
      CONFIG.engine = setupState.engine;
      CONFIG.conversation.model = setupState.front || CONFIG.conversation.model;
      CONFIG.subagents.model = setupState.back || CONFIG.subagents.model;
      if (setupState.backEffort) CONFIG.subagents.effort = setupState.backEffort;
      setupState = null;
      saveSetup({ done: true });
      detectCache = { at: 0, engines: null };
      log('setup conversation completed:', slotSummary());
      await post('Setup complete - I\'m yours. Engine: ' + CONFIG.engine + '; front end: ' + CONFIG.conversation.model + '; sub agents: ' + CONFIG.subagents.model + '.\n\nSay hello and I\'ll introduce myself properly.');
      return;
    }
  }

  async function handleMessage(evt, isMention) {
    if (!evt || !evt.user || evt.user === botUserId) return;
    if (evt.bot_id) return; // ignore other bots and our own posts
    if (evt.subtype) return; // edits, joins, etc.
    const channelType = evt.channel_type || '';
    const isDm = channelType === 'im' || String(evt.channel || '').startsWith('D');
    // A mention inside a DM arrives twice — as message.im and as
    // app_mention, under two different conversation keys. The message
    // event owns DMs; drop the mention copy.
    if (isMention && isDm) return;
    if (!isDm && !isMention) return; // channels: mentions only

    const threadRoot = evt.thread_ts || evt.ts;
    // The single reply-target rule for this turn: thread the reply,
    // except a top-level DM, which Slack shows as a plain message.
    const replyThreadTs = (!isDm || evt.thread_ts || isMention) ? threadRoot : null;
    const key = isDm ? 'dm:' + evt.channel : evt.channel + ':' + threadRoot;
    const rawText = String(evt.text || '');
    const clean = rawText.replace(new RegExp('<@' + botUserId + '>', 'g'), '').trim();
    if (await setupActive()) {
      if (isDm) {
        enqueue(key, async () => { await setupTurn(evt.channel, replyThreadTs, clean); });
      } else {
        enqueue(key, async () => { await postText(evt.channel, replyThreadTs, 'I am still being set up - send me a direct message and we will finish it there.'); });
      }
      return;
    }

    enqueue(key, async () => {
      const name = await userName(evt.user);
      const body = clean || '(mentioned you with no message text — greet them briefly and ask what they need)';
      const existing = state[key];
      const prompt = existing
        ? '[' + name + ']\n' + body
        : getPersona() + '\n\n[' + name + ']\n' + body;
      log('turn', key, 'resume=' + Boolean(existing), 'chars=' + body.length);
      setThreadStatus(key, evt.channel, threadRoot, 'thinking');
      const runTurn = (pt, cid) => runTurnWithFallback(pt, cid, body, key, 'conversation');
      try {
        let result = await runTurn(prompt, existing || null);
        if (result.conversation_id) {
          state[key] = result.conversation_id;
          saveState(state);
        }
        // Tool loop: the agent directs tmux sessions; the service executes.
        const loopOpts = {
          userId: evt.user,
          channel: evt.channel,
          replyThreadTs,
          threadRoot,
          runTurn,
          onProse: async (prose) => {
            await postText(evt.channel, replyThreadTs, prose);
            log('ack posted', key);
            setThreadStatus(key, evt.channel, threadRoot, 'working');
          },
          onTool: async (tool) => {
            if (tool === 'tmux_create') setThreadStatus(key, evt.channel, threadRoot, 'working');
          },
          onSubAgents: (n) => setThreadStatus(key, evt.channel, threadRoot, 'working', n),
        };
        let out = await runToolLoop(key, result, loopOpts);
        result = out.result;
        if (!out.completionPosted && !String(result.response || '').trim()) {
          // The engine returned an empty final reply (seen in
          // production when a model reaches for a native tool
          // instead of the text protocol and produces no text at
          // all). One nudged retry beats posting a placeholder.
          log('empty final reply; retrying with a nudge', key);
          const retrySeed = await runTurn('[System note: your previous reply was empty. Answer the user now, in plain text, with what they asked for.]', state[key] || null);
          if (retrySeed.conversation_id) { state[key] = retrySeed.conversation_id; saveState(state); }
          out = await runToolLoop(key, retrySeed, loopOpts);
          result = out.result;
        }
        // Sessions still running at the end of the turn pass to the
        // heartbeat for continued supervision and reporting.
        const liveSupervised = await registerSupervision(key,
          { channel: evt.channel, threadTs: replyThreadTs, statusThreadTs: threadRoot },
          [...out.createdSessions, ...out.resumedSessions], body);
        const supervised = liveSupervised.length > 0;
        const rawReply = String(result.response || '').trim();
        let reply = sanitizeForUser(rawReply);
        if (out.completionPosted && (!reply || reply === 'NO_UPDATE')) {
          log('completion summary posted', key);
        } else {
          if (!reply) reply = rawReply ? 'Acknowledged. I will attend to it.' : '(no response)';
          else if (reply !== rawReply) log('sanitized reply before posting', key);
          await postText(evt.channel, replyThreadTs, reply);
          log('replied', key);
        }
        if (supervised) setThreadStatus(key, evt.channel, threadRoot, 'working', liveSupervised.length);
        else clearThreadStatus(key);
      } catch (e) {
        clearThreadStatus(key);
        log('engine turn failed', key, e.message, e.stderrTail || '');
        try {
          await postText(evt.channel, replyThreadTs, isQuotaError(e)
            ? 'I have reached the usage limit on the service that powers me, so I cannot complete that right now — and asking again will not change that until the limit resets. My operator can see the exact reset time and the options.'
            : 'My apologies — I was unable to complete that. The failure has been recorded. Ask me to try again and I will.');
        } catch (e2) {
          log('error reply failed', e2.message);
        }
      }
    });
  }

  let backoff = 5000;
  let stopped = false;
  let activeWs = null;

  async function connect() {
    while (!stopped) {
      try {
        const open = await slackApi('apps.connections.open', {}, APP_TOKEN);
        log('socket connecting');
        const ws = new WebSocket(open.url);
        activeWs = ws;
        backoff = 5000;
        await new Promise((resolve) => {
          ws.addEventListener('open', () => log('socket open'));
          ws.addEventListener('message', (msg) => {
            let data;
            try { data = JSON.parse(String(msg.data)); } catch { return; }
            if (data.type === 'hello') {
              log('hello from Slack, num_connections=' + (data.num_connections || '?'));
              return;
            }
            if (data.type === 'disconnect') {
              log('Slack requested disconnect:', data.reason || '');
              try { ws.close(); } catch {}
              return;
            }
            if (data.envelope_id) {
              try { ws.send(JSON.stringify({ envelope_id: data.envelope_id })); } catch {}
            }
            if (data.type === 'block_actions' && data.payload) {
              handleBlockAction(data.payload).catch((e) => log('block action failed', e.message));
              return;
            }
            const evt = data.payload && data.payload.event;
            if (!evt) return;
            if (evt.type === 'app_mention') handleMessage(evt, true);
            else if (evt.type === 'message') handleMessage(evt, false);
          });
          ws.addEventListener('close', () => { log('socket closed'); resolve(); });
          ws.addEventListener('error', (e) => { log('socket error', e.message || e.type || ''); });
        });
      } catch (e) {
        log('connect failed', e.message);
      }
      if (!stopped) {
        await new Promise((r) => setTimeout(r, backoff));
        backoff = Math.min(backoff * 2, 60000);
      }
    }
  }

  const shutdown = () => {
    stopped = true;
    try { if (activeWs) activeWs.close(); } catch {}
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  startHeartbeat();
  connect();
}

if (process.argv.includes('--detect')) {
  (async () => {
    const engines = await detectEngines();
    console.log(JSON.stringify({ configuration: slotSummary(), engines }, null, 2));
  })().catch((e) => { console.error('detect failed:', e.message); process.exit(1); });
} else if (process.argv.includes('--setup')) {
  runSetupCli().catch((e) => { console.error('setup failed:', e.message); process.exit(1); });
} else if (process.argv.includes('--selftest')) {
  (async () => {
    // Offline regression checks for the tool-call protocol — the pure
    // functions where production incidents have actually happened.
    const assert = (cond, msg) => { if (!cond) throw new Error('parser check failed: ' + msg); };
    let c = parseToolCall('AGENT_TOOL_CALL {"tool":"tmux_list","args":{}}');
    assert(c && c.tool === 'tmux_list', 'bare marker parses');
    c = parseToolCall('On it.\nAGENT_TOOL_CALL {"tool":"tmux_list","args":{}}');
    assert(c && c.tool === 'tmux_list' && c.prose === 'On it.', 'prose-before captured');
    c = parseToolCall('AGENT_TOOL_CALL {"tool":"tmux_list","args":{}}\nHere is the report.');
    assert(c && c.trailingProse.includes('report'), 'trailing prose captured');
    c = parseToolCall('AGENT_TOOL_CALL {"tool":"tmux_create","args":');
    assert(c && c.error, 'truncated directive is a protocol error, not prose');
    assert(parseToolCall('Just a normal answer.') === null, 'plain prose is not a call');
    assert(!sanitizeForUser('AGENT_TOOL_CALL {"tool":"tmux_create","args":').includes('"tool"'), 'sanitizer drops a dangling directive');
    assert(!sanitizeForUser('Answer {"tool":"tmux_list","args":{}} done').includes('"tool"'), 'sanitizer strips an embedded directive');
    assert(toSlackMrkdwn('**bold** and __strong__') === '*bold* and *strong*', 'mrkdwn: bold converts');
    assert(toSlackMrkdwn('## Heading') === '*Heading*', 'mrkdwn: heading becomes a bold line');
    assert(toSlackMrkdwn('see [the docs](https://example.com/x)') === 'see <https://example.com/x|the docs>', 'mrkdwn: link converts');
    assert(toSlackMrkdwn('run `**not bold**` now') === 'run `**not bold**` now', 'mrkdwn: inline code untouched');
    assert(toSlackMrkdwn('```\n**code**\n```') === '```\n**code**\n```', 'mrkdwn: fenced code untouched');
    assert(toSlackMrkdwn('~~gone~~') === '~gone~', 'mrkdwn: strikethrough converts');
    assert(hasMarkdownTable('| a | b |\n| --- | --- |\n| 1 | 2 |'), 'mrkdwn: table detected');
    assert(!hasMarkdownTable('just | a pipe in prose'), 'mrkdwn: a lone pipe is not a table');
    assert(!sanitizeForUser('| a | b |\n| --- | --- |\n| 1 | 2 |').includes('---'), 'mrkdwn: table flattened for plain text');
    assert(sanitizeForUser(sanitizeForUser('**twice** [x](https://e.dev)')) === '*twice* <https://e.dev|x>', 'mrkdwn: conversion is idempotent');
    assert(toSlackMrkdwn('- [ ] ship it').startsWith('☐'), 'mrkdwn: task list converts');
    const cb = choicesBlocks('Proceed?', ['Yes', 'No'], 'dm:C1');
    assert(cb.length === 2 && cb[1].elements.length === 2 && JSON.parse(cb[1].elements[0].value).o === 'Yes', 'choices: blocks encode the options');
    c = parseToolCall('AGENT_TOOL_CALL {"tool":"tmux_complete","args":{"session":"agent-fix","result":"Done."}}');
    assert(c && c.tool === 'tmux_complete' && c.args.session === 'agent-fix', 'tmux_complete parses');
    const sampleResult = '## Summary\nUpdated `auth.js`.\n\n| Files changed | Checks run | Status |\n| --- | --- | --- |\n| `auth.js` | `npm test` | pass |\n\nTASK_COMPLETE';
    const cp = completionPost(sampleResult, 'C1:1700.1');
    assert(cp.mode === 'single', 'completion: short markdown uses single post');
    assert(cp.blocks[0].type === 'markdown' && cp.blocks[0].text.includes('| Files changed |') && !cp.blocks[0].text.includes('TASK_COMPLETE'), 'completion: markdown block preserves table and strips TASK_COMPLETE');
    const cpActions = cp.blocks[cp.blocks.length - 1];
    assert(cpActions.type === 'actions' && cpActions.block_id === 'agent_choices' && cpActions.elements.length === 2, 'completion: reuses agent_choices block');
    assert(cpActions.elements[0].action_id === 'agent_choice' && JSON.parse(cpActions.elements[0].value).o === 'Keep' && JSON.parse(cpActions.elements[1].value).o === 'Discard', 'completion: Keep and Discard buttons route through agent_choice');
    assert(!cp.text.includes('---'), 'completion: fallback text flattens table');
    assert(cleanSubagentResult('```\nTASK_COMPLETE\n```\nTASK_COMPLETE') === '```\nTASK_COMPLETE\n```', 'completion: fenced code TASK_COMPLETE untouched');
    const extracted = extractPaneResult('❯ Read TASK.md in this directory and finish your reply with the line TASK_COMPLETE.\nFixed bug.\nTASK_COMPLETE\n❯ ');
    assert(extracted === 'Fixed bug.', 'completion: pane extractor isolates final message');
    const mediumResult = '# Module Review\n\n' + ('Verified intermediate checks across subsystem boundaries.\n').repeat(90) + '\n### Results\n\n| Files changed | Checks run | Status |\n| --- | --- | --- |\n| `worker.js` | `npm test` | pass |\n\nTASK_COMPLETE';
    const cpMedium = completionPost(mediumResult, 'C1:1700.1');
    assert(cpMedium.mode === 'split' && cpMedium.chunks.length === 2, 'completion: two-chunk result uses split path');
    assert(cpMedium.trailingTable && cpMedium.trailingTable.includes('| `worker.js` |') && !cpMedium.bodyText.includes('| `worker.js` |'), 'completion: two-chunk result separates trailing table onto choice card without duplication');
    const longResult = '# Detailed Report\n\n' + ('Reviewed module output and verified behavior.\n').repeat(220) + '\n| Files changed | Checks run | Status |\n| --- | --- | --- |\n| `supervisor.js` | `selftest` | pass |\n\nTASK_COMPLETE';
    const cpLong = completionPost(longResult, 'C1:1700.1');
    assert(cpLong.mode === 'split' && cpLong.chunks.length >= 3, 'completion: very long result takes split file-attach path');
    assert(cpLong.bodyText.includes('| `supervisor.js` |') && cpLong.trailingTable && cpLong.trailingTable.includes('| `supervisor.js` |'), 'completion: very long result keeps full markdown in attached file and surfaces trailing table with buttons');
    assert(cpLong.choiceBlocks[1].elements.length === 2, 'completion: long result retains Keep / Discard buttons');
    const updatedBlocks = blocksAfterChoice([
      { type: 'table', column_settings: [null, { align: 'right' }], rows: [] },
      ...cp.choiceBlocks,
    ], 'Ada', 'Keep');
    assert(!updatedBlocks.some((b) => b.type === 'actions') && updatedBlocks[0].column_settings[0] && typeof updatedBlocks[0].column_settings[0] === 'object' && updatedBlocks[updatedBlocks.length - 1].type === 'context', 'completion: chat.update helper sanitizes table column_settings and records choice');
    log('selftest: formatting checks passed');
    assert(isPostableAck('On it — checking both sessions now.'), 'clean one-sentence ack posts');
    assert(isPostableAck('Acknowledged. I will attend to it.'), 'two-sentence ack posts');
    assert(!isPostableAck('Let me check both sessions and see where '), 'dangling fragment is withheld');
    assert(!isPostableAck('Draft: first list the sessions, then read each one and compare against the findings file before summarizing.'), 'drafting preamble is withheld');
    assert(!isPostableAck('Checking now.\nFirst the sessions, then the files.'), 'multi-line preamble is withheld');
    log('selftest: parser checks passed');
    // Preflight: tmux present, identity present (warning is enough).
    const tmuxVersion = await new Promise((resolve, reject) => {
      execFile('tmux', ['-V'], (err, stdout) => (err ? reject(new Error('tmux not found on PATH')) : resolve(String(stdout).trim())));
    });
    loadIdentity();
    log('selftest: preflight passed (' + tmuxVersion + ')');
    log('selftest configuration:', slotSummary());
    const r = await runSlotTurn('conversation', 'Reply with exactly AGENT_SELFTEST_OK and nothing else.', null, 'selftest');
    if (r.response.trim() !== 'AGENT_SELFTEST_OK') {
      throw new Error('unexpected selftest response: ' + r.response.trim().slice(0, 80));
    }
    console.log(JSON.stringify({ conversation_id: r.conversation_id, response: 'AGENT_SELFTEST_OK' }));
  })().catch((e) => { console.error('selftest failed:', e.message, e.stderrTail || ''); process.exit(1); });
} else {
  main().catch((e) => { console.error('fatal', e); process.exit(1); });
}
