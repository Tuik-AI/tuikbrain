<p align="center">
  <img src="https://raw.githubusercontent.com/Tuik-AI/tuikbrain/main/assets/banner.png" alt="Tuik Brain: A new brain, with zero headaches." width="100%" />
</p>

<h1 align="center">🧠 Tuik Brain</h1>

<p align="center">
  <strong>A fast and multimodal second brain with zero headaches.</strong><br/>
  Your notes, emails, calls, photos, and follow-ups in one private place you actually own.
</p>

<p align="center">
  <a href="#-tuik-brain-vs-gbrain">Tuik Brain vs GBrain</a> •
  <a href="#-what-tuik-brain-can-do">What It Does</a> •
  <a href="#-what-runs-automatically">Automatic Schedule</a> •
  <a href="#-free-telegram-agent">Free Telegram Agent</a> •
  <a href="#-what-you-need-and-where-to-host-it">Setup &amp; Hosting</a>
</p>

---

Did you ever set up an AI "second brain" and realize ten minutes later that you were spending more time babysitting developer settings and separate API bills than actually taking notes? That is what happened when I tested [Garry Tan's GBrain](https://github.com/garrytan/gbrain).

GBrain is a solid open-source project, but the moment someone outside engineering has to register Google Cloud apps or wire up half a dozen keys, they stop and go back to Obsidian.

So we built **Tuik Brain** at [tuik.ai](https://tuik.ai) to keep what works without the setup tax. Your notes live as plain Markdown files in a folder you own, you can connect it to **Claude, ChatGPT, Cursor, Hermes Agent**, or the command line, and you only need 2 to 3 keys to run the whole thing.

---

## 🧭 Quick Navigation

| I want to... | Go here |
|---|---|
| See the main differences vs GBrain | [Tuik Brain vs GBrain](#-tuik-brain-vs-gbrain) |
| See everything the assistant can do for you | [What It Can Do](#-what-tuik-brain-can-do) |
| Check what happens automatically every day | [Automatic Schedule](#-what-runs-automatically) |
| Get a free Telegram agent connected to your brain | [Free Telegram Agent](#-free-telegram-agent) |
| Pick a cheap server and get your keys | [Setup & Hosting](#-what-you-need-and-where-to-host-it) |
| Install it step by step | [5-Minute Setup](#-5-minute-setup) |

---

## ⚔️ Tuik Brain vs GBrain

GBrain proved that keeping notes as plain Markdown files backed by a fast search database works well. Where it gets heavy is the setup around it: juggling separate AI keys and manual app integrations. Tuik Brain keeps the same Markdown + Postgres foundation, cuts the setup down to 2 or 3 keys, and adds 1-click app connections.

| What matters | 🧠 Tuik Brain | ⚡ GBrain |
|---|---|---|
| **Accounts &amp; keys needed** | **2 to 3 keys** ([OpenRouter](https://openrouter.ai/settings/keys) + [Composio](https://app.composio.dev), plus optional [treg.to](https://go.treg.to/marco)) | **6 to 10+ separate keys** across AI, search, reranking, and developer apps |
| **Connecting your apps** | **1-click sign-in links** for 10 apps, with **unlimited accounts** per app (`work`, `personal`, etc.) | Manual Google Cloud setup and custom scripts |
| **Categories &amp; structure** | Starts with 8 clean folders, **change or add categories anytime in plain English** | Large fixed schema configured in files |
| **Where you use it** | **Claude, ChatGPT, Cursor, Hermes Agent, Telegram, or CLI** via MCP | **Claude Code, Codex, OpenClaw, Cursor, or CLI** |
| **Voice notes &amp; screenshots** | Built in: drop a voice memo or photo and search inside them later | Mostly text-first out of the box |
| **Follow-ups &amp; promises** | Dedicated follow-up tracker (what you owe vs what you're waiting on) synced with note checkboxes | Manual checklists inside notes |
| **Proactive help** | Morning recaps, pre-call briefs 5 to 30 minutes before meetings, and nudges when things slip | Built around manual/cron skill runs |
| **Safe editing &amp; undo** | One-tap **Undo** on your last change plus full version history and trash restore | Relies on Git commits |
| **Contact &amp; company research** | Built-in lookup via [treg.to](https://go.treg.to/marco) that never touches your private notes | Requires custom scripts or extra subscriptions |

### Why use Tuik Brain

- **2 to 3 keys instead of ten:** [OpenRouter](https://openrouter.ai/settings/keys) handles chat, search, image reading, voice transcription, and reranking under one key, [Composio](https://app.composio.dev) handles app connections, and [treg.to](https://go.treg.to/marco) is optional for deep contact research.
- **1-click app connections with multiple accounts:** Link work Gmail, personal Gmail, Outlook, Google Calendar, Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies from clickable sign-in links.
- **Easy to customize:** Start with 8 clean folders (**People, Companies, Meetings, Projects, Ideas, Research, Notes, Media**) and add, remove, or adjust categories and contact fields anytime just by asking.
- **Voice and images work out of the box:** Send a voice memo or screenshot and search inside them later alongside your regular notes.
- **It reminds you before things slip:** Ten minutes before a call, you get a quick brief on who you're meeting and any open promises between you, plus nudges when follow-ups go quiet.
- **Mistakes are reversible:** Every edit saves a snapshot first, so one command puts your last change right back.

---

## ✨ What Tuik Brain Can Do

Every action below works by chatting naturally inside your connected AI app (Claude, ChatGPT, Cursor, Hermes Agent, or Telegram), or directly from the command line.

### 📝 Save, edit, and organize without losing anything
- **Save anything quickly:** Tell it to remember a note, person, company, project, meeting, idea, or research topic, and it files it cleanly as a plain Markdown file you can also open in Obsidian anytime.
- **Small edits without rewrites:** Ask it to update one line or add bullets under a specific heading without scrambling the rest of your note.
- **Automatic undo &amp; trash:** Every edit saves a snapshot beforehand. Tap **Undo** (or run `/undo`) to reverse your last save, edit, archive, or follow-up update, or restore any deleted note from trash later.
- **Custom categories in plain English:** Tuik Brain starts with 8 clean folders (**People, Companies, Meetings, Projects, Ideas, Research, Notes, Media**), and you can ask it anytime to add your own, like *Deals*, *Clients*, *Candidates*, or *Podcasts*.

### 🔍 Smart search + exact lookup
- **Search by meaning:** Ask *"that pricing call where we talked about enterprise tiers"* and it pulls together notes, emails, meeting recaps, and even screenshots that match the idea.
- **Exact character-for-character search:** Need a specific invoice number, phone number, email address, or URL? Ask for an exact match and it skips guessing so nothing gets missed.
- **Multi-note answers with gaps flagged:** Ask a broader question across everything you've saved and it writes a clear answer with sources, while telling you plainly what information is still missing.

### 🎙️ Voice memos &amp; photos
- **Voice notes become structured notes:** Send a voice message and Tuik Brain transcribes it, pulls out the main points, links the people mentioned, and adds your `- [ ]` to-dos straight to your follow-up list.
- **Screenshots &amp; whiteboard photos are searchable:** Drop an image in chat and it reads what's on it, files it in `media/`, and brings the actual picture back when you search for it later.

### ✅ Follow-ups &amp; relationship map
- **Track what you owe and what you're waiting on:** Open commitments stay in one clean list separated into *your promises* and *waiting on others*, synced with checkboxes inside your notes.
- **See how everything connects:** Ask how a person connects to a company, project, or past meeting, or link two items together manually whenever you want.

### 🕵️ Contact &amp; company research (with safety rails)
- **Look someone up before a call:** Ask for someone's LinkedIn, X handle, role, or recent posts without cluttering your notes until you ask to save them.
- **Enrich existing contacts on your terms:** It checks strict identity anchors first (like LinkedIn URL, company, or work email) so it never mixes up two people with the same name, and it **never** overwrites your own *Assessment*, *Private Notes*, or *Relationships* sections.

### 🔌 10 connected apps, 1-click sign-in &amp; approval-gated actions
Connect **Gmail, Google Calendar, Outlook (Microsoft 365), Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies** using [Composio](https://app.composio.dev). You can connect **multiple accounts** for the same app (like `work` Gmail and `personal` Gmail), check connection health anytime, or disconnect an account in one command.
- **Act across your apps with mandatory approval:** Send, draft, or reply to emails (Gmail &amp; Outlook), schedule or update calendar events, update HubSpot contacts/companies/deals/notes, manage ClickUp tasks, post to Slack, create or append Notion pages, and create or share Google Drive files. Every write action stages a full preview first and waits for your explicit approval (inline **Cancel / Approve** buttons on Telegram, or one-shot token confirmation over MCP/CLI) before anything is sent or modified.

---

## ⏰ What Runs Automatically

Tuik Brain supports **8 quiet background jobs** (pre-wired automatically in the optional Telegram Agent, or schedulable via cron/systemd using `tuikbrain ingest`, `maintain`, `digest`, `pre-meeting`, `check-connections`, `enrich-candidates`, `nudges`, and `weekly-review`) so it doesn't waste AI credits when nothing is happening, and only notifies you when something actually needs your attention.

| Schedule | Job | What it does for you |
|---|---|---|
| **Every 15 minutes** | **Pre-meeting prep** | Spots calls starting in the next 5 to 30 minutes and sends you a short brief with who you're meeting and any open promises. |
| **Every 60 minutes** | **App &amp; note sync** | Pulls new emails, calendar events, Slack messages, Notion pages, HubSpot updates, ClickUp tasks, and meeting notes quietly in the background. |
| **Daily at 02:00** | **Overnight cleanup &amp; linking** | Scans the last 7 days of notes, links people and companies you mentioned, spots contradictions, records timeline milestones, and fixes misfiled notes reversibly. |
| **Daily at 08:00** | **Morning summary** | Sends a plain-English recap of what synced in the last 24 hours, new captures, and your top open follow-ups. |
| **Daily at 09:00 &amp; 15:00** | **Connection check** | Verifies that your connected apps and AI credits are healthy, and alerts you with a 1-click sign-in link only if something expired or ran out. |
| **Every 2 days at 10:00** | **Contact research suggestions** | Lists contacts missing info and asks which ones you want researched, instead of spending credits behind your back. |
| **Mon &amp; Thu at 09:30** | **Slipping follow-up nudges** | Surfaces overdue commitments, items waiting on someone else for over 7 days, and key contacts you haven't touched in 30+ days. |
| **Friday at 17:00** | **Weekly review &amp; health check** | Summarizes your week, compares closed vs open follow-ups, flags possible duplicate contacts, and helps you tidy up. |

## 🤖 Free Telegram Agent (Optional)

If you want a private AI assistant running 24/7 on Telegram connected to your brain, you can get it set up **for free** through the [**tuik Second Brain Agent**](https://tuik.ai/agents/second-brain-agent) page or install it directly from the [**Tuik Agents Catalog**](https://github.com/Tuik-AI/tuik-agents-catalog). You keep full ownership of your server and API keys, with zero per-seat or subscription fee from tuik.

If you're using that optional Telegram setup, you also get one-tap shortcuts:

- `/summary`: Get today's recap of synced notes, meetings, and open follow-ups
- `/search`: Search across saved notes, meetings, contacts, and images
- `/loops`: See what you promised and what you're waiting on
- `/connect`: Link Gmail, Google Calendar, Outlook, Drive, Notion, Slack, HubSpot, ClickUp, Granola, or Fireflies
- `/labels`: Rename or organize labels across multiple connected accounts (e.g., `work`, `personal`)
- `/sync`: Pull fresh updates from your connected apps right now
- `/reminders`: View, pause, resume, or delete your personal reminders
- `/customize`: View or change your categories and contact research sections
- `/revert` (or `/undo`): Reverse your last save, edit, archive, or follow-up change
- `/credits` (or `/billing`): View AI usage and credit status
- `/new`: Start a fresh conversation
- `/help`: Show the quick command guide

---

## 🔑 What You Need (and Where to Host It)

### 1. Your accounts (takes 3 minutes)

You don't need ten separate subscriptions. Here is everything Tuik Brain uses:

1. **[OpenRouter](https://openrouter.ai/settings/keys) (Required):** One key that handles chat, smart search, voice transcription, screenshot reading, and overnight note linking.
2. **[Composio](https://app.composio.dev) (Recommended):** One key that handles 1-click sign-in and syncing for Gmail, Google Calendar, Outlook, Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies.
3. **[treg.to](https://go.treg.to/marco) (Optional):** Powers deep contact and company lookups (LinkedIn profiles, recent posts, X handles, and company details) with a built-in `$0.25` per-lookup cost cap. If you skip it, Tuik Brain falls back to web search through OpenRouter.

### 2. Where to host it (recommended VPS options)

You can run Tuik Brain on any Ubuntu or Debian Linux server, or keep it running 24/7 on an affordable **Contabo** VPS so your hourly syncs, pre-meeting briefs, and Telegram bot stay online even when your laptop is closed:

- **Starter setup (12 GB RAM, $9/month):** Plenty of room for Tuik Brain, PostgreSQL, and your Telegram assistant. [Get the Contabo 12 GB VPS offer](https://www.kqzyfj.com/click-101540368-17323474)
- **Heavy / multi-agent setup (24 GB RAM, $16.80/month):** Best if you run several AI agents or sync large archives of emails, docs, and screenshots. [Get the Contabo 24 GB VPS offer](https://www.dpbolvw.net/click-101540368-17165317)

---

## 🛠️ 5-Minute Setup

Even if you're not a developer, you only have to run these commands once on macOS, Windows, or Linux (Python 3.11 to 3.13 and Postgres 15+ with `pgvector`).

### Step 1: Prepare your database

#### Option A: Docker (1 command on macOS, Windows, or Linux)

Uses the bundled [`docker-compose.yml`](https://github.com/Tuik-AI/tuikbrain/blob/main/docker-compose.yml) (binds strictly to `127.0.0.1:5432` with `pgvector/pgvector:pg16` and persistent storage):

```bash
curl -fsSLO https://raw.githubusercontent.com/Tuik-AI/tuikbrain/main/docker-compose.yml
TUIKBRAIN_PG_PASSWORD=pick_a_strong_password docker compose up -d
```

*(Or run `docker compose up -d` inside a cloned repo, and omit `TUIKBRAIN_PG_PASSWORD` to use the local default `tuikbrain`. `tuikbrain init` enables `vector` and `pg_trgm` automatically.)*

#### Option B: Native PostgreSQL (Ubuntu / Debian VPS)

```bash
# Ubuntu 24.04 (PostgreSQL 16); on older Ubuntu/Debian, replace 16 with your Postgres version
sudo apt-get update && sudo apt-get install -y git curl postgresql postgresql-16-pgvector
sudo -u postgres psql -c "CREATE USER tuikbrain WITH PASSWORD 'pick_a_strong_password';"
sudo -u postgres psql -c "CREATE DATABASE tuikbrain OWNER tuikbrain;"
sudo -u postgres psql -d tuikbrain -c "CREATE EXTENSION IF NOT EXISTS vector; CREATE EXTENSION IF NOT EXISTS pg_trgm;"
```

### Step 2: Install `uv`, Tuik Brain, and save your keys

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"

uv tool install tuikbrain
# Or with pip: pip install tuikbrain
# Or from a local clone for development:
# git clone https://github.com/Tuik-AI/tuikbrain.git && cd tuikbrain && uv tool install --force --editable .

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

**Using Claude Code, Cursor, Codex, or Hermes Agent?** Paste this prompt so your coding agent handles setup for you:

> Install `tuikbrain` (`uv tool install tuikbrain`), start PostgreSQL with pgvector using `docker-compose.yml` from `https://github.com/Tuik-AI/tuikbrain`, run `tuikbrain init --vault ~/brain` and `tuikbrain doctor`, and register `tuikbrain mcp` as an MCP server.

### Step 3: Connect your apps &amp; test it

```bash
tuikbrain connect gmail --oauth
tuikbrain ingest
tuikbrain search "pricing call"
```

### Step 4: Connect Your AI Client (ChatGPT, Claude, Cursor, Hermes, or Telegram)

Tuik Brain works with web and mobile apps (**ChatGPT**, **Claude.ai**) over a secure web link, local desktop apps (**Claude Desktop**, **Cursor**, **ChatGPT Desktop**, **Hermes Agent**) directly on your computer, or 24/7 on **Telegram**:

#### Option A: ChatGPT Web or Claude Web (1 command, built-in sign-in)

Run `tuikbrain serve` on your server. It opens a private `/mcp` link protected by your own sign-in passphrase:

```bash
# Quick test with a temporary HTTPS URL (requires cloudflared: https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/):
tuikbrain serve --tunnel

# Permanent hosting behind your own domain (Caddy, Nginx, or Tailscale Funnel):
tuikbrain serve --public-url https://brain.yourdomain.com
```

Then connect it in **ChatGPT** or **Claude.ai**:

1. **In ChatGPT:** open **chatgpt.com/plugins** (or **Settings → Apps &amp; Connectors**) → **+** → **Add custom MCP server**.
   *(In **Claude.ai**: open **Settings → Connectors → Add custom connector**.)*
2. Paste the **Server URL** printed by `tuikbrain serve` (for example `https://....trycloudflare.com/mcp` or `https://brain.yourdomain.com/mcp`).
3. Leave **Authentication** on **OAuth** with **Client ID / Secret blank** (automatic sign-in setup is built in, or pass `--static-client` if an app asks for fixed credentials).
4. Click **Create / Connect**, enter your **Access Passphrase** on the **Authorize Tuik Brain** screen, and click **Approve Access**. Your connection refreshes automatically in the background (run `tuikbrain serve --reset-password` anytime to generate a new passphrase, pass `--show-secret` if running non-interactively and you want the passphrase printed, or set `TUIKBRAIN_MCP_PASSWORD` in `~/.tuikbrain/.env`).

> **Tip:** `--tunnel` generates a temporary `trycloudflare.com` URL for testing that resets when stopped. For everyday use, point a domain (via Caddy/Nginx) or Tailscale Funnel at `http://127.0.0.1:8788` and run `tuikbrain serve --public-url https://your-host`.

#### Option B: Local Desktop Clients (Claude Desktop, Cursor, ChatGPT Desktop, Hermes)

For **Hermes Agent**, install the official portable plugin bundle (includes `mcp.json` + the `tuikbrain` workflow skill):

```bash
hermes plugins install tuikbrain
hermes plugins enable tuikbrain
```

*(See [`hermes-plugin/README.md`](https://github.com/Tuik-AI/tuikbrain/blob/main/hermes-plugin/README.md) for local and remote Hermes setup details.)*

For **Claude Desktop**, **Cursor**, **ChatGPT Desktop**, or manual Hermes setup, point your app's MCP settings to `tuikbrain mcp` to give it access to all 38 brain tools:

```json
{
  "mcpServers": {
    "tuikbrain": {
      "command": "tuikbrain",
      "args": ["mcp"]
    }
  }
}
```

#### Option C: Free Telegram Agent

Want an always-on agent running on Telegram connected to your brain without setting it up yourself? Grab it for free from the [**tuik Second Brain Agent**](https://tuik.ai/agents/second-brain-agent) page, or explore all free Telegram and Slack agents in the [**Tuik Agents Catalog**](https://github.com/Tuik-AI/tuik-agents-catalog).

---

## 🧩 Open-Source Extensibility (Using More of Composio)

Right now, Tuik Brain includes dedicated background sync pipelines for **10 popular apps** (Gmail, Google Calendar, Outlook, Google Drive, Notion, Slack, HubSpot, ClickUp, Granola, and Fireflies) so incoming items turn cleanly into organized Markdown notes.

Because Tuik Brain is open source, adding a new app or letting your agent talk to any of Composio's hundreds of other tools (like Linear, Jira, Airtable, or Salesforce) is straightforward: look inside `src/tuikbrain/connectors/composio_ingest.py` to add a custom Markdown sync pipeline, or open a pull request with the app you use most.

---

## 👋 Wrap-Up

We built Tuik Brain at [tuik.ai](https://tuik.ai) to ensure our customers have a plug and play and open-source second brain solution that does more than reading markdowns. But at the same time it does not require a technical background to set it up.

<!-- mcp-name: io.github.Tuik-AI/tuikbrain -->
