// End-to-end test suite exercising the compiled `pi-mcp` binary against real Pi
// (`@earendil-works/pi-coding-agent`) and the local `fake-llm.mjs` server.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import readline from "node:readline";

const PI_MCP_BIN = process.env.PI_MCP_BIN_PATH || "pi-mcp";
const AGENT_DIR = process.env.PI_CODING_AGENT_DIR;
assert.ok(AGENT_DIR, "PI_CODING_AGENT_DIR must be set");

const META_2026 = {
  "io.modelcontextprotocol/protocolVersion": "2026-07-28",
  "io.modelcontextprotocol/clientCapabilities": {},
};

class StdioMcpClient {
  constructor(extraEnv = {}) {
    this.child = spawn(PI_MCP_BIN, [], {
      env: { ...process.env, PI_MCP_DAEMON: "off", ...extraEnv },
      stdio: ["pipe", "pipe", "inherit"],
    });
    this.nextId = 1;
    this.pending = new Map();
    this.rl = readline.createInterface({ input: this.child.stdout, crlfDelay: Infinity });
    this.rl.on("line", (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      const msg = JSON.parse(trimmed);
      if (msg.id !== undefined && this.pending.has(msg.id)) {
        const { resolve } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        resolve(msg);
      }
    });
  }

  request(method, params = {}, timeoutMs = 45000) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`timeout waiting for response to ${method} (id=${id})`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (msg) => {
          clearTimeout(timer);
          resolve(msg);
        },
      });
      this.child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    });
  }

  notify(method, params) {
    const payload = params === undefined ? { jsonrpc: "2.0", method } : { jsonrpc: "2.0", method, params };
    this.child.stdin.write(`${JSON.stringify(payload)}\n`);
  }

  async callTool(name, args) {
    const resp = await this.request("tools/call", {
      name,
      arguments: args,
      _meta: META_2026,
    });
    assert.equal(resp.error, undefined, `tool ${name} JSON-RPC error: ${JSON.stringify(resp)}`);
    assert.notEqual(resp.result?.isError, true, `tool ${name} isError=true: ${JSON.stringify(resp)}`);
    const text = resp.result?.content?.[0]?.text;
    assert.equal(typeof text, "string", `missing text block for ${name}: ${JSON.stringify(resp)}`);
    return text;
  }

  async close() {
    this.child.stdin.end();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("pi-mcp stdio did not exit cleanly")), 10000);
      this.child.once("exit", (code) => {
        clearTimeout(timer);
        assert.equal(code, 0, `pi-mcp stdio exited with code ${code}`);
        resolve();
      });
    });
  }
}

async function testStdioRealPi() {
  console.log("[1/2] Testing stdio MCP + real Pi + fake-LLM...");

  // 1a. Verify 2025-11-25 legacy version isolation.
  {
    const legacy = new StdioMcpClient();
    const init = await legacy.request("initialize", {
      protocolVersion: "2025-11-25",
      capabilities: {},
      clientInfo: { name: "docker-e2e-legacy", version: "0.1.0" },
    });
    assert.equal(init.result.protocolVersion, "2025-11-25");
    assert.equal(init.result.capabilities?.extensions?.["io.modelcontextprotocol/events"], undefined);
    legacy.notify("notifications/initialized");
    const evErr = await legacy.request("events/list", {});
    assert.equal(evErr.error?.code, -32601);
    await legacy.close();
  }

  // 1b. Full 2026-07-28 stdio flow.
  const client = new StdioMcpClient();
  const discover = await client.request("server/discover", { _meta: META_2026 });
  assert.ok(
    discover.result?.capabilities?.extensions?.["io.modelcontextprotocol/events"],
    `expected SEP-3415 events capability: ${JSON.stringify(discover)}`,
  );

  const toolsResp = await client.request("tools/list", { _meta: META_2026 });
  const toolNames = toolsResp.result.tools.map((t) => t.name).sort();
  assert.deepEqual(toolNames, ["pi_cli", "pi_config", "pi_rpc", "pi_session"]);

  // Resources: pi://version and pi://docs
  const verResp = await client.request("resources/read", {
    uri: "pi://version",
    _meta: META_2026,
  });
  const verText = verResp.result.contents[0].text;
  assert.equal(verText, process.env.EXPECTED_PI_VERSION, "pi://version");

  const docsResp = await client.request("resources/read", {
    uri: "pi://docs",
    _meta: META_2026,
  });
  const docsText = docsResp.result.contents[0].text;
  const docMatch = docsText.match(/([a-zA-Z0-9._-]+\.md)/);
  assert.ok(docMatch, `expected at least one .md doc in pi://docs, got: ${docsText}`);
  const firstDoc = docMatch[1];

  const docContentResp = await client.request("resources/read", {
    uri: `pi://docs/${firstDoc}`,
    _meta: META_2026,
  });
  assert.ok(
    docContentResp.result.contents[0].text.length > 0,
    `expected non-empty content for pi://docs/${firstDoc}`,
  );

  // Real Pi RPC session start + prompt + get_state.
  const startOut = await client.callTool("pi_session", {
    action: "start",
    name: "real-pi-1",
    model: "fake/fake-model",
    noSession: true,
    args: ["--no-extensions", "--no-mcp", "-xt", "bash", "--models", "fake/fake-model,fake/limited"],
    startTimeoutMs: 30000,
  });
  assert.ok(startOut.includes("real-pi-1"), `unexpected start output: ${startOut}`);

  const promptOut = await client.callTool("pi_rpc", {
    session: "real-pi-1",
    action: "prompt",
    message: "SAY hello from real pi",
    waitMs: 30000,
  });
  assert.ok(
    promptOut.includes("hello from real pi"),
    `expected fake-LLM reply in prompt output, got: ${promptOut}`,
  );

  const stateOut = await client.callTool("pi_rpc", {
    session: "real-pi-1",
    action: "get_state",
  });
  assert.ok(stateOut.includes("fake-model"), `expected fake-model in state: ${stateOut}`);

  const limited = await client.callTool("pi_rpc", {
    session: "real-pi-1",
    action: "set_model",
    provider: "fake",
    modelId: "limited",
    thinkingLevel: "off",
  });
  assert.match(limited, /^.*model=fake\/limited thinking=low\b/);

  const cycled = await client.callTool("pi_rpc", {
    session: "real-pi-1",
    action: "raw_rpc",
    payload: { type: "cycle_model" },
  });
  assert.match(cycled, /^.*model=fake\/fake-model thinking=off\b/);

  // pi_config write / read / edit / delete.
  await client.callTool("pi_config", {
    action: "write",
    path: "e2e-check.txt",
    content: "alpha beta\n",
  });
  const cfgRead1 = await client.callTool("pi_config", {
    action: "read",
    path: "e2e-check.txt",
  });
  assert.ok(cfgRead1.includes("alpha beta"), `pi_config read1: ${cfgRead1}`);

  await client.callTool("pi_config", {
    action: "edit",
    path: "e2e-check.txt",
    edits: [{ oldText: "beta", newText: "gamma" }],
  });
  const cfgRead2 = await client.callTool("pi_config", {
    action: "read",
    path: "e2e-check.txt",
  });
  assert.ok(cfgRead2.includes("alpha gamma"), `pi_config read2: ${cfgRead2}`);

  await client.callTool("pi_config", {
    action: "delete",
    path: "e2e-check.txt",
  });

  await client.callTool("pi_session", {
    action: "close",
    session: "real-pi-1",
  });

  await client.close();
  console.log("  -> stdio real Pi E2E passed.");
}

async function testHttpSep3415RealPi() {
  console.log("[2/2] Testing HTTP + SEP-3415 events with real Pi...");

  const token = "docker-e2e-bearer-token-0123456789";
  const namespace = `docker-e2e-http-${process.pid}`;
  const daemonEnv = {
    ...process.env,
    PI_MCP_HTTP_TOKEN: token,
    PI_MCP_NAMESPACE: namespace,
  };

  const daemon = spawn(PI_MCP_BIN, ["daemon", "run", "--http", "127.0.0.1:0"], {
    env: daemonEnv,
    stdio: ["ignore", "ignore", "pipe"],
  });

  const stopDaemon = async () => {
    spawnSync(PI_MCP_BIN, ["daemon", "stop"], { env: daemonEnv, stdio: "ignore" });
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        daemon.kill("SIGTERM");
        resolve();
      }, 5000);
      daemon.once("exit", () => {
        clearTimeout(timer);
        resolve();
      });
    });
  };

  try {
    const baseUrl = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("timeout waiting for HTTP listen URL")), 10000);
      const rl = readline.createInterface({ input: daemon.stderr, crlfDelay: Infinity });
      rl.on("line", (line) => {
        const match = line.match(/(http:\/\/127\.0\.0\.1:\d+)\/mcp/);
        if (match) {
          clearTimeout(timer);
          resolve(match[1]);
        }
      });
      daemon.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`daemon exited early with code ${code}`));
      });
    });

    // /healthz without auth
    const healthResp = await fetch(`${baseUrl}/healthz`);
    assert.equal(healthResp.status, 200);

    // /mcp without auth -> 401
    const unauthResp = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "server/discover",
        params: { _meta: META_2026 },
      }),
    });
    assert.equal(unauthResp.status, 401);

    const postMcp = async (method, params, mcpName = null) => {
      const headers = {
        authorization: `Bearer ${token}`,
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        "mcp-protocol-version": "2026-07-28",
        "mcp-method": method,
      };
      if (mcpName) headers["mcp-name"] = mcpName;
      const resp = await fetch(`${baseUrl}/mcp`, {
        method: "POST",
        headers,
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: Math.floor(Math.random() * 100000) + 10,
          method,
          params: { ...params, _meta: META_2026 },
        }),
      });
      const raw = await resp.text();
      assert.equal(resp.status, 200, `${method} returned HTTP ${resp.status}: ${raw}`);
      return JSON.parse(raw);
    };

    // events/list
    const evList = await postMcp("events/list", {});
    const evNames = evList.result.events.map((e) => e.name);
    assert.ok(evNames.includes("pi.turn_settled"), `events/list missing pi.turn_settled: ${JSON.stringify(evList)}`);

    // Initial cursor
    const initPoll = await postMcp("events/poll", { name: "pi.turn_settled" }, "pi.turn_settled");
    const cursor = initPoll.result.cursor;
    assert.equal(typeof cursor, "string");

    // Start real Pi session with one-call prompt to emit pi.turn_settled
    const callResp = await postMcp(
      "tools/call",
      {
        name: "pi_session",
        arguments: {
          action: "start",
          name: "http-real-pi",
          model: "fake/fake-model",
          noSession: true,
          args: ["--no-extensions", "--no-mcp"],
          prompt: "SAY sep3415 event verified",
          waitMs: 30000,
        },
      },
      "pi_session",
    );
    const callText = callResp.result.content[0].text;
    assert.ok(callText.includes("sep3415 event verified"), `unexpected HTTP prompt output: ${callText}`);

    // Poll events and assert pi.turn_settled arrived
    const pollResp = await postMcp(
      "events/poll",
      { name: "pi.turn_settled", cursor, maxAgeMs: 60000 },
      "pi.turn_settled",
    );
    const events = pollResp.result.events;
    assert.ok(events.length >= 1, `expected >= 1 pi.turn_settled event, got: ${JSON.stringify(pollResp)}`);
    assert.ok(
      JSON.stringify(events).includes("http-real-pi"),
      `expected http-real-pi in polled events: ${JSON.stringify(events)}`,
    );

    console.log("  -> HTTP + SEP-3415 real Pi E2E passed.");
  } finally {
    await stopDaemon();
  }
}

await testStdioRealPi();
await testHttpSep3415RealPi();
console.log("ALL DOCKER REAL PI E2E CHECKS PASSED!");
