// Minimal deterministic OpenAI-compatible SSE mock LLM server for Docker E2E tests.
// Zero external API key or network access required.
import fs from "node:fs";
import http from "node:http";

const [logPath = "/tmp/fake-llm-requests.jsonl", portArg = "18787"] = process.argv.slice(2);
const port = Number(portArg);

const extractText = (msg) => {
  if (!msg) return "";
  if (typeof msg.content === "string") return msg.content;
  if (Array.isArray(msg.content)) {
    return msg.content.map((part) => (typeof part === "string" ? part : part.text || "")).join("");
  }
  return "";
};

const computeReply = (body) => {
  const messages = Array.isArray(body.messages) ? body.messages : [];
  const lastUser = [...messages].reverse().find((m) => m.role === "user");
  const prompt = extractText(lastUser).trim();
  if (prompt.startsWith("SAY ")) {
    return prompt.slice(4);
  }
  return `fake-llm-reply: ${prompt || "empty"}`;
};

const server = http.createServer((req, res) => {
  if (req.method === "GET" && req.url === "/healthz") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  let raw = "";
  req.on("data", (chunk) => {
    raw += chunk;
  });
  req.on("end", () => {
    let body = {};
    if (raw) {
      try {
        body = JSON.parse(raw);
      } catch {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: { message: "invalid json" } }));
        return;
      }
    }

    if (logPath) {
      fs.appendFileSync(logPath, `${JSON.stringify({ url: req.url, body })}\n`);
    }

    if (!req.url || !req.url.endsWith("/chat/completions")) {
      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: "not found" } }));
      return;
    }

    const content = computeReply(body);
    const model = body.model || "fake-model";
    const id = `chatcmpl-fake-${Date.now()}`;

    if (body.stream === false) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id,
          object: "chat.completion",
          created: Math.floor(Date.now() / 1000),
          model,
          choices: [
            {
              index: 0,
              message: { role: "assistant", content },
              finish_reason: "stop",
            },
          ],
          usage: { prompt_tokens: 100, completion_tokens: 20, total_tokens: 120 },
        }),
      );
      return;
    }

    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });

    const writeChunk = (choices, extra = {}) => {
      res.write(
        `data: ${JSON.stringify({
          id,
          object: "chat.completion.chunk",
          created: Math.floor(Date.now() / 1000),
          model,
          choices,
          ...extra,
        })}\n\n`,
      );
    };

    writeChunk([{ index: 0, delta: { role: "assistant", content }, finish_reason: null }]);
    writeChunk([{ index: 0, delta: {}, finish_reason: "stop" }]);
    writeChunk([], {
      usage: {
        prompt_tokens: 100,
        completion_tokens: 20,
        total_tokens: 120,
        prompt_tokens_details: { cached_tokens: 0 },
      },
    });
    res.end("data: [DONE]\n\n");
  });
});

server.listen(port, "127.0.0.1", () => {
  process.stdout.write(`fake-llm listening on http://127.0.0.1:${port}/v1\n`);
});
