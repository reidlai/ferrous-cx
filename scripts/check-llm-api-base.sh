#!/usr/bin/env bash
# Reject a Compose default that rewrites a blank LLM_API_BASE to the Ollama host.
set -eu
set -o pipefail 2>/dev/null || true

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CX_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE="${CX_ROOT}/docker-compose.yml"

if grep -q 'LLM_API_BASE:-http://host.docker.internal:11434' "$COMPOSE"; then
  echo "ERROR: docker-compose.yml still defaults a blank LLM_API_BASE to the Ollama host" >&2
  exit 1
fi

if ! grep -q 'LLM_API_BASE=${LLM_API_BASE-}' "$COMPOSE"; then
  echo "ERROR: docker-compose.yml must pass LLM_API_BASE=\${LLM_API_BASE-} so a blank value stays blank" >&2
  exit 1
fi

for example in "${CX_ROOT}/.env.example" "${CX_ROOT}/docker/.env.example"; do
  if ! grep -q 'LLM_API_BASE=http://host.docker.internal:11434' "$example"; then
    echo "ERROR: ${example} must keep the Ollama host URL" >&2
    exit 1
  fi
  if ! grep -q 'blank value means the provider default' "$example"; then
    echo "ERROR: ${example} must comment that a blank value means the provider default" >&2
    exit 1
  fi
done

# Render the Compose file from the ferrous-cx root. A blank LLM_API_BASE must stay blank
# on ferrous-agent after interpolation, not fall back to the Ollama host.
(
  cd "$CX_ROOT"
  LLM_API_BASE= docker compose config --format json | python3 -c '
import json, sys
data = json.load(sys.stdin)
env = data.get("services", {}).get("ferrous-agent", {}).get("environment")
value = None
found = False
if isinstance(env, dict):
    found = "LLM_API_BASE" in env
    value = env.get("LLM_API_BASE")
elif isinstance(env, list):
    for item in env:
        if isinstance(item, str) and item.startswith("LLM_API_BASE="):
            found = True
            value = item.split("=", 1)[1]
            break
if not found:
    sys.stderr.write("ERROR: rendered ferrous-agent config has no LLM_API_BASE\n")
    sys.exit(1)
if value not in (None, ""):
    sys.stderr.write(
        "ERROR: rendered ferrous-agent LLM_API_BASE must be empty when LLM_API_BASE is blank, got: %s\n"
        % value
    )
    sys.exit(1)
'
)

echo "LLM_API_BASE blank-stays-blank check passed."
exit 0
