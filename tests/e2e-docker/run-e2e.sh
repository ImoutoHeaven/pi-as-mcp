#!/usr/bin/env bash
set -euo pipefail

TMP_DIR="$(mktemp -d)"
export PI_CODING_AGENT_DIR="${TMP_DIR}/agent"
export PI_MCP_AGENT_DIR="${PI_CODING_AGENT_DIR}"
export PI_OFFLINE=1
export PI_SKIP_VERSION_CHECK=1
REQUESTS_LOG="${TMP_DIR}/fake-llm-requests.jsonl"
FAKE_PORT=18787

mkdir -p "${PI_CODING_AGENT_DIR}"

cat > "${PI_CODING_AGENT_DIR}/models.json" <<EOF
{
  "providers": {
    "fake": {
      "baseUrl": "http://127.0.0.1:${FAKE_PORT}/v1",
      "api": "openai-completions",
      "apiKey": "fake-e2e-key",
      "models": [
        {
          "id": "limited",
          "reasoning": true,
          "thinkingLevelMap": { "off": null, "minimal": null }
        },
        {
          "id": "fake-model",
          "reasoning": false,
          "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }
        }
      ]
    }
  }
}
EOF

node /e2e/fake-llm.mjs "${REQUESTS_LOG}" "${FAKE_PORT}" &
FAKE_PID=$!
trap 'kill "${FAKE_PID}" 2>/dev/null || true; rm -rf "${TMP_DIR}"' EXIT

# Wait for fake-llm to listen.
for _ in $(seq 1 30); do
  if node -e "fetch('http://127.0.0.1:${FAKE_PORT}/healthz').then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))" 2>/dev/null; then
    break
  fi
  sleep 0.2
done

echo "pi version: $(pi --version)"
echo "pi-mcp version: $(pi-mcp --version)"

node /e2e/run-e2e.mjs
