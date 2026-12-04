# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in Tuik Brain, please report it privately before opening a public issue:

- **Email:** security@tuik.ai
- **What to include:** affected version or commit, reproduction steps, and impact assessment.

We will acknowledge receipt within 48 hours and work with you on a coordinated fix.

## Security Architecture & Deployment Guidelines

Tuik Brain is designed to run on infrastructure you control, keeping your notes as plain Markdown files and your search index in your own PostgreSQL database.

### Built-in Protections
- **OAuth 2.1 + PKCE on HTTP MCP (`tuikbrain serve`):**
  - Enforces HTTPS for non-localhost `--public-url`, DNS-rebinding host/origin checks, CSRF double-submit cookies, and `X-Frame-Options: DENY` / `Content-Security-Policy` / `Cache-Control: no-store` headers on the consent page.
  - Access passphrases are stored as salted `PBKDF2-SHA256` (200,000 iterations) hashes; bearer and refresh tokens are stored as `SHA-256` digests in `~/.tuikbrain/oauth_server.json` (`0600` permissions).
  - Per-transaction and global sliding-window rate limiting protect against passphrase brute-forcing; dynamic client registrations and in-memory auth state are bounded.
- **Vault & Media Containment:**
  - Note reads, writes, edits, archives, restores, and custom schema folders are strictly confined to the configured vault directory.
  - Remote image fetches block SSRF against loopback, RFC 1918 private networks, link-local / cloud metadata (`169.254.169.254`), and CGNAT (`100.64.0.0/10`) across redirect hops, with a 15 MB download limit and strict image decoding.
  - Local image and voice paths enforce media extension allowlists, size limits, and deny access to sensitive host directories (such as `~/.tuikbrain`, `~/.ssh`, `~/.aws`, `/etc`).
- **Secret Hygiene:**
  - External connector syncs pass through automatic secret redaction before writing notes to the vault.
  - MCP tool responses strip host filesystem paths, credential file locations, and internal framework metadata.

### Recommended Operator Practices
1. Keep `~/.tuikbrain/.env` and `~/.tuikbrain/credentials/*` at `0600` permissions (`chmod 600 ~/.tuikbrain/.env`).
2. Bind PostgreSQL to `127.0.0.1` and use a dedicated database role with a strong password.
3. For permanent remote access to `tuikbrain serve`, run behind a TLS reverse proxy (Caddy, Nginx, or Tailscale Funnel) pointing to `http://127.0.0.1:8788` and pass `--public-url https://your-domain`. Never expose `--no-auth` outside loopback.
4. Rotate your OAuth passphrase anytime with `tuikbrain serve --reset-password`.
