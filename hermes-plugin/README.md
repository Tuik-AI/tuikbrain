# Tuik Brain for Hermes Agent

**A fast, multimodal second brain with zero headaches.**
Your notes, emails, calls, voice memos, photos, and follow-ups in one private place you actually own — plugged straight into Hermes Agent.

Did you ever try setting up an AI "second brain" and realize ten minutes later that you were spending more time babysitting developer settings and separate API bills than actually taking notes? We built **Tuik Brain** at [tuik.ai](https://tuik.ai) to keep what works without the setup tax.

Your notes stay as plain Markdown files in a folder you own (you can open them in Obsidian anytime), you only need **2 to 3 keys** to run the whole thing, and you can connect the same brain to **Hermes Agent, Claude, ChatGPT, Cursor, or Telegram**.

---

## Why Use Tuik Brain

- **2 to 3 keys instead of ten:** [OpenRouter](https://openrouter.ai/settings/keys) handles chat, smart search, image reading, voice transcription, and reranking under one key. [Composio](https://app.composio.dev) handles app connections, and [treg.to](https://treg.to) is optional for deep contact research.
- **1-click app connections with multiple accounts:** Link work Gmail, personal Gmail, Outlook, Google Calendar, Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies from clickable sign-in links — no manual Google Cloud setup.
- **Organize it in plain English:** Start with 8 clean folders (**People, Companies, Meetings, Projects, Ideas, Research, Notes, Media**) and add, remove, or adjust categories anytime just by asking Hermes.
- **Voice notes and screenshots work out of the box:** Drop a voice memo, whiteboard photo, or screenshot and search inside them later alongside your regular notes.
- **Mistakes are reversible:** Every edit saves a snapshot first, so one request puts your last change right back or restores a deleted note from trash.

---

## What Tuik Brain Can Do in Hermes

Once enabled, just chat naturally with Hermes:

### Save, edit, and organize without losing anything
- **Save anything quickly:** Tell Hermes to remember a note, person, company, project, meeting, idea, or research topic, and it files it cleanly as a plain Markdown file in `~/brain`.
- **Small edits without rewrites:** Ask it to update one line or add bullets under a specific heading without scrambling the rest of your note.
- **Automatic undo & trash:** Every edit saves a snapshot beforehand. Ask Hermes to undo your last save, edit, archive, or follow-up update, or restore older versions and deleted files from trash anytime.
- **Custom categories in plain English:** Ask Hermes to add your own folders — like *Deals*, *Clients*, *Candidates*, or *Podcasts* — whenever your workflow changes.

### Smart search + exact lookup
- **Search by meaning:** Ask *"that pricing call where we talked about enterprise tiers"* and Tuik Brain pulls together notes, emails, meeting recaps, and screenshots that match the idea.
- **Exact character-for-character search:** Need a specific invoice number, phone number, email address, or URL? Ask for an exact match so nothing gets guessed or missed.
- **Multi-note answers with gaps flagged:** Ask a broader question across everything you've saved and get a clear answer with sources, plus a plain note of what information is still missing.

### Voice memos & photos
- **Voice notes become structured notes:** Share a voice recording and Tuik Brain transcribes it, pulls out the main points, links the people mentioned, and turns `- [ ]` to-dos straight into follow-ups.
- **Screenshots & whiteboard photos are searchable:** Drop an image and Tuik Brain reads what's on it, files it in `media/`, and brings the actual picture back when you search for it later.

### Follow-ups & relationship map
- **Track what you owe and what you're waiting on:** Open commitments stay in one clean list separated into *your promises* and *waiting on others*, synced with checkboxes inside your notes.
- **See how everything connects:** Ask how a person connects to a company, project, or past meeting, or link notes together manually whenever you want.

### Contact & company research (with safety rails)
- **Look someone up before a call:** Ask for someone's LinkedIn, X handle, role, or recent posts without cluttering your notes until you ask to save them.
- **Enrich contacts on your terms:** Checks reliable identity anchors first (like LinkedIn URL, company, or work email) so it never mixes up two people with the same name, and **never** overwrites your own *Assessment*, *Private Notes*, or *Relationships* sections.

### 10 connected apps, 1-click sign-in & approval-gated actions
Connect **Gmail, Google Calendar, Outlook (Microsoft 365), Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies** using [Composio](https://app.composio.dev). You can link multiple accounts for the same app (like `work` and `personal`), check sync health anytime, or disconnect an account in one request.

- **Take action across your apps — only after you approve:** Send, draft, or reply to emails (Gmail & Outlook), schedule or update calendar events, update HubSpot contacts/companies/deals/notes, manage ClickUp tasks, post to Slack, edit Notion pages, and create or share Google Drive files. Every write action shows you a full preview first and waits for your explicit approval before anything is sent or modified.

---

## What You Need (Takes 3 Minutes)

1. **[OpenRouter](https://openrouter.ai/settings/keys) (Required):** One key that handles chat, smart search, voice transcription, screenshot reading, and note linking.
2. **[Composio](https://app.composio.dev) (Recommended):** One key for 1-click sign-in and syncing across your 10 apps.
3. **[treg.to](https://treg.to) (Optional):** Powers deep contact and company lookups with a built-in `$0.25` per-lookup cost cap. If you skip it, Tuik Brain falls back to web search through OpenRouter.

---

## 5-Minute Setup

Even if you're not a developer, you only have to run these commands once on macOS, Windows, or Linux.

### Step 1: Start your local database (Docker — 1 command)

Runs a private PostgreSQL + `pgvector` database strictly on your own machine (`127.0.0.1:5432`):

```bash
curl -fsSLO https://raw.githubusercontent.com/Tuik-AI/tuikbrain/v0.2.1/docker-compose.yml
TUIKBRAIN_PG_PASSWORD=pick_a_strong_password docker compose up -d
```

*(Prefer native PostgreSQL on an Ubuntu/Debian server? See the [full setup guide in the main README](https://github.com/Tuik-AI/tuikbrain#readme).)*

### Step 2: Install Tuik Brain

```bash
uv tool install "git+https://github.com/Tuik-AI/tuikbrain.git@v0.2.1"
```

*(Need `uv`? Install it in one line: `curl -LsSf https://astral.sh/uv/install.sh | sh`.)*

### Step 3: Save your keys and create your brain folder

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

### Step 4: Install and enable the Hermes plugin

```bash
hermes plugins install tuikbrain
hermes plugins enable tuikbrain
```

That's it — Hermes now has all 38 `brain_*` tools plus a built-in workflow guide that teaches it how to search, capture, edit safely, and wait for your approval before touching external apps.

*(Make sure `tuikbrain` is on your `PATH`, usually `~/.local/bin`. If a desktop app does not inherit `~/.local/bin`, point `mcp_servers.tuikbrain.command` in `~/.hermes/config.yaml` to the full output of `which tuikbrain`.)*

---

## Hosting 24/7 on a Server (Optional)

Want hourly app syncs, morning summaries, pre-meeting briefs 5 to 30 minutes before calls, overnight note linking, and slipping follow-up nudges even when your laptop is closed?

- **Connect Hermes to a remote Tuik Brain server:** Run `tuikbrain serve --public-url https://brain.yourdomain.com` on your VPS, then connect Hermes over HTTPS OAuth:

```bash
hermes mcp add tuikbrain --url https://brain.yourdomain.com/mcp --auth oauth
hermes mcp login tuikbrain
```

*(Your explicit `config.yaml` entry replaces the local stdio command while keeping this package's `tuikbrain` skill and `trust: untrusted` safety gate.)*

- **Want a free 24/7 Telegram assistant too?** Grab the pre-wired Telegram setup (with morning recaps, pre-meeting briefs, and one-tap commands) for free from the [tuik AI agent catalog](https://tuik.ai/agent-catalog), or see the [main README](https://github.com/Tuik-AI/tuikbrain#readme) for VPS hosting details and automatic background schedules.

---

## Security & Disclosure Notes

- **Configuration-only plugin:** This Hermes package (`plugin.json` + `mcp.json` + `skills/tuikbrain/SKILL.md`) installs zero Python code into Hermes's environment.
- **Local process:** Runs the `tuikbrain mcp` server installed separately on your machine (outside Hermes's venv) under your user account. Forwarded env vars (`TUIKBRAIN_HOME`, `TUIKBRAIN_VAULT`, `TUIKBRAIN_DB_URL`, `OPENROUTER_API_KEY`, `COMPOSIO_API_KEY`, `TREG_TOKEN`) are optional pass-throughs; unset variables are omitted and `tuikbrain` reads `~/.tuikbrain/.env` directly.
- **Your files and database:** Reads and writes plain Markdown and media files in your vault (`~/brain` by default), config/state in `~/.tuikbrain/`, and indexed search/graph rows in your configured PostgreSQL database.
- **External API calls:** `tuikbrain` calls OpenRouter (for embeddings, query synthesis, vision captioning, reranking, and voice transcription), optional Composio (for syncing and acting across your connected apps), and optional `treg.to` (only on explicit contact lookup/enrichment, capped at `$0.25` per lookup by default).
- **Mandatory approval gates:** This package marks the `tuikbrain` MCP server `trust: untrusted`, so Hermes prompts for approval before calls (and fails closed in cron/unattended runs). In addition, all external app write tools (`brain_*_action`) enforce Tuik Brain's own two-step preview + one-shot token confirmation (`brain_approve_action`).
- **No telemetry, no self-updating:** This package contains no telemetry and never updates itself.
