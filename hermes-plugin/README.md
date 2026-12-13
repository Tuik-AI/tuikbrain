# Tuik Brain for Hermes Agent

Connect **Tuik Brain** — a fast, multimodal, local-first second brain built on plain Markdown files and PostgreSQL (`pgvector` + `pg_trgm`) — directly into Hermes Agent over MCP.

This package is a configuration-only **Portable Agent Plugins v1** bundle (`plugin.json` + `mcp.json` + `skills/tuikbrain/SKILL.md`) with zero Python code installed into Hermes's environment.

## What You Get

- **38 `brain_*` MCP tools** for hybrid semantic + exact search, multi-note synthesis (`brain_think`), voice memo & screenshot capture, surgical edits, one-command undo (`brain_undo`), follow-up tracking (`brain_loops`), knowledge graph inspection, plain-English schema customization, and contact enrichment.
- **10 connected apps via Composio:** Gmail, Google Calendar, Outlook (Microsoft 365), Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies — with multi-account labels (`work`, `personal`) and 1-click OAuth links.
- **Approval-gated external writes:** Draft/send email, create/update calendar events, manage HubSpot CRM records and ClickUp tasks, post to Slack, edit Notion pages, and create/share Drive files — every write stages a full preview first and requires explicit approval.
- **Bundled `tuikbrain` skill:** Teaches your Hermes agent when and how to search, capture, edit safely, and respect approval gates.

## Quick Setup (Local stdio)

### 1. Start PostgreSQL + `pgvector` (Docker — 1 command)

Works on macOS, Windows, and Linux (binds strictly to `127.0.0.1:5432`):

```bash
curl -fsSLO https://raw.githubusercontent.com/Tuik-AI/tuikbrain/v0.2.0/docker-compose.yml
TUIKBRAIN_PG_PASSWORD=pick_a_strong_password docker compose up -d
```

*(Prefer native PostgreSQL on Ubuntu/Debian? See the [main README](https://github.com/Tuik-AI/tuikbrain#readme).)*

### 2. Install the `tuikbrain` CLI as an isolated tool

```bash
uv tool install "git+https://github.com/Tuik-AI/tuikbrain.git@v0.2.0"
```

### 3. Save your keys and initialize your vault

```bash
mkdir -p ~/.tuikbrain
cat > ~/.tuikbrain/.env <<'EOF'
TUIKBRAIN_DB_URL=postgresql://tuikbrain:pick_a_strong_password@127.0.0.1:5432/tuikbrain
OPENROUTER_API_KEY=sk-or-v1-...
COMPOSIO_API_KEY=ck_...
# TREG_TOKEN=treg_...
EOF
chmod 600 ~/.tuikbrain/.env

tuikbrain init --vault ~/brain
tuikbrain doctor
```

### 4. Install and enable the Hermes plugin

```bash
hermes plugins install tuikbrain
hermes plugins enable tuikbrain
```

Make sure `tuikbrain` is on your `PATH` (typically `~/.local/bin`). If your desktop app does not inherit `~/.local/bin`, point `mcp_servers.tuikbrain.command` in `~/.hermes/config.yaml` to the full output of `which tuikbrain`.

## Remote Setup (VPS over HTTPS OAuth)

If you host Tuik Brain on a remote server using `tuikbrain serve --public-url https://brain.yourdomain.com`, register the remote Streamable HTTP MCP server in Hermes instead of running local stdio:

```bash
hermes mcp add tuikbrain --url https://brain.yourdomain.com/mcp --auth oauth
hermes mcp login tuikbrain
```

Your explicit `config.yaml` entry replaces the stdio command while keeping this package's `tuikbrain` skill and `trust: untrusted` safety gate.

## Disclosure & Security Notes

- **Local process:** Runs the `tuikbrain mcp` stdio server installed separately on your machine (outside Hermes's venv) under your user account. Forwarded env vars (`TUIKBRAIN_HOME`, `TUIKBRAIN_VAULT`, `TUIKBRAIN_DB_URL`, `OPENROUTER_API_KEY`, `COMPOSIO_API_KEY`, `TREG_TOKEN`) are optional pass-throughs; unset variables are omitted and `tuikbrain` reads `~/.tuikbrain/.env` directly.
- **Local storage:** Reads and writes Markdown/media files in your vault (`~/brain` by default), configuration/state in `~/.tuikbrain/`, and indexed chunks/graph rows in your configured PostgreSQL database.
- **External network calls:** `tuikbrain` calls OpenRouter (for embeddings, query synthesis, vision captioning, reranking, and voice transcription), optional Composio (for syncing and acting across your connected apps), and optional `treg.to` (only on explicit contact lookup/enrichment, capped at `$0.25` per lookup by default).
- **Write & spend gates:** This package marks the `tuikbrain` MCP server `trust: untrusted`, so Hermes prompts for approval before calls (and fails closed in cron/unattended runs). In addition, all external app write tools (`brain_*_action`) enforce Tuik Brain's own two-step preview + one-shot token confirmation (`brain_approve_action`).
- **No telemetry, no self-updating:** This package contains no telemetry and never updates itself.
