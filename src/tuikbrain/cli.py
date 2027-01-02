from __future__ import annotations

import argparse
import json
import shlex
import shutil
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any

from tuikbrain.config import APP_DIR, TEMPLATES_DIR, load_config, save_config
from tuikbrain.connectors.composio_ingest import (
    MANAGED_TOOLKITS,
    connect_composio_key,
    has_composio,
    list_all_composio_accounts,
    list_composio_accounts,
    remove_composio_account,
    rename_composio_account,
    start_composio_connect,
    wait_for_composio_connection,
)
from tuikbrain.connectors.creds import load_cred
from tuikbrain.connectors.fireflies_ingest import (
    _get_fireflies_key,
    connect_fireflies,
    finish_fireflies_oauth,
    has_fireflies_oauth,
    start_fireflies_oauth,
)
from tuikbrain.connectors.google_ingest import finish_google_paste, start_google_auth
from tuikbrain.connectors.granola_ingest import (
    _get_granola_key,
    connect_granola,
    finish_granola_oauth,
    has_granola_oauth,
    ingest_granola_cache,
    start_granola_oauth,
)
from tuikbrain.connectors.notion_ingest import (
    connect_notion,
    finish_notion_oauth,
    start_notion_oauth,
)
from tuikbrain.connectors.voice_ingest import capture_voice_note
from tuikbrain.db import init_db
from tuikbrain.dream import format_dream_markdown, run_dream
from tuikbrain.enrich import (
    enrich_entity,
    enrich_stale,
    format_enrichment_candidates_markdown,
    lookup_contact,
    suggest_enrichment_candidates,
)
from tuikbrain.indexer import sync_vault
from tuikbrain.maintain import generate_digest, run_doctor, run_ingest, run_maintain
from tuikbrain.proactive import (
    check_connection_health,
    run_pre_meeting_briefs,
    run_slipping_nudges,
    run_weekly_review,
)
from tuikbrain.schema import add_type_to_schema, customize_brain, load_schema
from tuikbrain.search import (
    add_link,
    append_page,
    clean_vault,
    edit_page,
    forget_page,
    get_graph,
    get_page,
    manage_loops,
    page_history,
    remember,
    restore_page,
    search,
    think,
)


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=2, default=str))


def cmd_init(args: argparse.Namespace) -> int:
    cfg = load_config()
    if args.vault:
        cfg.vault_path = Path(args.vault).expanduser().resolve()
    if args.db_url:
        cfg.db_url = args.db_url

    APP_DIR.mkdir(parents=True, exist_ok=True)
    schema_dst = APP_DIR / "schema.yaml"
    enrich_dst = APP_DIR / "enrichment.yaml"
    if not schema_dst.exists() or args.force_templates:
        shutil.copy2(TEMPLATES_DIR / "schema.yaml", schema_dst)
    if not enrich_dst.exists() or args.force_templates:
        shutil.copy2(TEMPLATES_DIR / "enrichment.yaml", enrich_dst)

    cfg.schema_path = schema_dst
    cfg.enrichment_path = enrich_dst
    save_config(cfg)

    schema = load_schema(cfg.schema_path)
    cfg.vault_path.mkdir(parents=True, exist_ok=True)
    for tdef in schema.types.values():
        (cfg.vault_path / tdef.folder.strip("/")).mkdir(parents=True, exist_ok=True)

    init_db(cfg)
    result: dict[str, Any] = {
        "status": "initialized",
        "config": str(cfg.config_file),
        "vault": str(cfg.vault_path),
        "schema": str(cfg.schema_path),
        "enrichment": str(cfg.enrichment_path),
        "types": list(schema.types.keys()),
    }

    if args.hermes:
        result["hermes"] = _wire_hermes(cfg, install_crons=args.crons)

    _print_json(result)
    return 0


def _wire_hermes(cfg: Any, *, install_crons: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {}
    hermes_bin = shutil.which("hermes")
    tuikbrain_bin = shutil.which("tuikbrain") or str(Path(sys.executable).parent / "tuikbrain")

    if hermes_bin:
        cmd = [
            hermes_bin,
            "mcp",
            "add",
            "tuikbrain",
            "--command",
            tuikbrain_bin,
            "--args",
            "mcp",
        ]
        res = subprocess.run(  # noqa: S603
            cmd, text=True, capture_output=True, input="y\ny\n", check=False
        )
        combined = f"{res.stdout}\n{res.stderr}"
        ok = (
            res.returncode == 0
            and "Failed to connect" not in combined
            and "Cancelled" not in combined
        )
        out["mcp_registered"] = ok
        if not ok:
            out["mcp_error"] = combined.strip()
    else:
        out["mcp_registered"] = False
        out["mcp_error"] = "hermes CLI not found in PATH"

    if install_crons and hermes_bin:
        scripts_dir = Path.home() / ".hermes" / "scripts"
        scripts_dir.mkdir(parents=True, exist_ok=True)
        ingest_sh = scripts_dir / "tuikbrain_ingest.sh"
        maintain_sh = scripts_dir / "tuikbrain_maintain.sh"
        quoted_bin = shlex.quote(tuikbrain_bin)
        ingest_sh.write_text(
            "#!/usr/bin/env bash\nset -euo pipefail\n"
            f'out="$({quoted_bin} ingest)"\n'
            'if echo "$out" | grep -q \'"errors": \\[\\]\' && ! echo "$out" | grep -qi \'"error":\'; then\n'
            "  exit 0\nfi\necho \"$out\"\n",
            encoding="utf-8",
        )
        maintain_sh.write_text(
            "#!/usr/bin/env bash\nset -euo pipefail\n"
            f'out="$({quoted_bin} maintain)"\n'
            'if echo "$out" | grep -q \'"healthy": true\'; then\n'
            "  exit 0\nfi\necho \"$out\"\n",
            encoding="utf-8",
        )
        ingest_sh.chmod(0o755)
        maintain_sh.chmod(0o755)

        existing = subprocess.run(  # noqa: S603
            [hermes_bin, "cron", "list"], text=True, capture_output=True, check=False
        ).stdout
        created: list[str] = []
        if "tuikbrain-ingest" not in existing:
            r1 = subprocess.run(  # noqa: S603
                [
                    hermes_bin,
                    "cron",
                    "create",
                    "every 1h",
                    "--name",
                    "tuikbrain-ingest",
                    "--script",
                    "tuikbrain_ingest.sh",
                    "--no-agent",
                    "--deliver",
                    "local",
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            if r1.returncode == 0:
                created.append("tuikbrain-ingest")
        if "tuikbrain-maintain" not in existing:
            r2 = subprocess.run(  # noqa: S603
                [
                    hermes_bin,
                    "cron",
                    "create",
                    "0 2 * * *",
                    "--name",
                    "tuikbrain-maintain",
                    "--script",
                    "tuikbrain_maintain.sh",
                    "--no-agent",
                    "--deliver",
                    "local",
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            if r2.returncode == 0:
                created.append("tuikbrain-maintain")
        out["crons_created"] = created

    return out


def cmd_setup(args: argparse.Namespace) -> int:
    return cmd_init(args)


def cmd_sync(args: argparse.Namespace) -> int:
    cfg = load_config()
    stats = sync_vault(cfg, embed=not args.no_embed, force=args.force)
    _print_json(asdict(stats))
    return 0


def cmd_search(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = search(
        cfg,
        query=args.query,
        image=args.image,
        page_type=args.type,
        modality=args.modality,
        exact=args.exact,
        limit=args.limit,
    )
    if args.json:
        _print_json(
            {
                "query": res.query,
                "image": res.image,
                "exact": res.exact,
                "reranked": res.reranked,
                "total_matches": res.total_matches,
                "complete": res.complete,
                "hits": [asdict(h) for h in res.hits],
            }
        )
        return 0
    if not res.hits:
        print("No matching results.")
        return 0
    for i, h in enumerate(res.hits, 1):
        img_tag = f" [img: {h.media_path}]" if h.media_path else ""
        print(f"{i}. [{h.page_type}] {h.title} ({h.slug}) — score {h.score}{img_tag}")
        if h.graph_context:
            print(f"   graph: {', '.join(h.graph_context)}")
        snippet = " ".join(h.snippet.split())[:180]
        print(f"   {snippet}")
    return 0


def cmd_think(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = think(cfg, args.question, image=args.image, fast=args.fast, limit=args.limit)
    if args.json:
        _print_json(res)
    else:
        print(res["answer"])
        print("\nSources:")
        for s in res["sources"]:
            print(f"- [{s['type']}] {s['title']} ({s['slug']})")
    return 0


def cmd_remember(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = remember(
        cfg,
        args.content,
        title=args.title,
        page_type=args.type,
        slug=args.slug,
        image_path=args.image,
        embed=not args.no_embed,
    )
    _print_json(res)
    return 0


def cmd_edit(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = edit_page(
        cfg,
        args.slug,
        args.old_text,
        args.new_text,
        replace_all=args.replace_all,
        reason=args.reason,
        embed=not args.no_embed,
    )
    _print_json(res)
    return 0


def cmd_append(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = append_page(
        cfg,
        args.slug,
        args.text,
        section=args.section,
        timestamp=args.timestamp,
        reason=args.reason,
        embed=not args.no_embed,
    )
    _print_json(res)
    return 0


def cmd_forget(args: argparse.Namespace) -> int:
    cfg = load_config()
    if getattr(args, "noisy_contacts", False):
        from tuikbrain.enrich import find_noisy_contacts

        noisy = find_noisy_contacts(cfg, limit=250)
        archived: list[str] = []
        for item in noisy:
            s = str(item.get("slug") or "")
            if not s:
                continue
            try:
                forget_page(cfg, s, reason=args.reason or "noisy_contact")
                archived.append(s)
            except Exception:
                continue
        _print_json({"status": "archived_bulk", "archived_count": len(archived), "archived_slugs": archived[:30]})
        return 0
    raw_slugs = str(getattr(args, "slugs", "") or "").strip()
    if raw_slugs:
        archived = []
        for s in [tok.strip() for tok in raw_slugs.split(",") if tok.strip()]:
            try:
                forget_page(cfg, s, reason=args.reason)
                archived.append(s)
            except Exception:
                continue
        _print_json({"status": "archived_bulk", "archived_count": len(archived), "archived_slugs": archived[:30]})
        return 0
    if not args.slug:
        print("Provide a slug, --slugs, or --noisy-contacts", file=sys.stderr)
        return 1
    _print_json(forget_page(cfg, args.slug, reason=args.reason))
    return 0


def cmd_clean_brain(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(clean_vault(cfg, reason=args.reason))
    return 0


def cmd_restore(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(restore_page(cfg, args.slug, embed=not args.no_embed))
    return 0


def cmd_history(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(
        page_history(
            cfg,
            args.slug,
            action=args.action,
            version_id=args.version_id,
            limit=args.limit,
            embed=not args.no_embed,
        )
    )
    return 0


def cmd_get(args: argparse.Namespace) -> int:
    cfg = load_config()
    page = get_page(cfg, args.slug)
    if not page:
        print(f"Not found: {args.slug}", file=sys.stderr)
        return 1
    _print_json(page)
    return 0


def cmd_link(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(add_link(cfg, args.source, args.target, args.relation, args.evidence))
    return 0


def cmd_graph(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(
        get_graph(
            cfg,
            args.slug,
            direction=args.direction,
            depth=args.depth,
            relation=args.relation,
            limit=args.limit,
        )
    )
    return 0


def cmd_loops(args: argparse.Namespace) -> int:
    cfg = load_config()
    parsed_ids: list[int] | None = None
    raw_ids = str(getattr(args, "ids", "") or "").strip()
    if raw_ids:
        parsed_ids = [int(tok.strip()) for tok in raw_ids.split(",") if tok.strip().isdigit()]
    _print_json(
        manage_loops(
            cfg,
            action=args.action,
            status=args.status,
            owner=args.owner,
            counterparty=args.counterparty,
            title=args.title,
            due_date=args.due_date,
            source_slug=args.source_slug,
            loop_id=args.id,
            limit=args.limit,
            scope=getattr(args, "scope", ""),
            older_than_days=int(getattr(args, "older_than_days", 0) or 0),
            loop_ids=parsed_ids,
        )
    )
    return 0


def cmd_enrich(args: argparse.Namespace) -> int:
    cfg = load_config()
    if args.stale:
        _print_json(enrich_stale(cfg, limit=args.limit))
        return 0
    if not args.target:
        print("Provide a slug/name or --stale", file=sys.stderr)
        return 1
    _print_json(
        enrich_entity(
            cfg,
            args.target,
            email=args.email,
            phone=args.phone,
            linkedin_url=args.linkedin,
            x_handle=args.x,
            domain=args.domain,
            company=args.company,
            include_phone=args.include_phone,
            include_personal_email=args.include_personal_email,
            deep=args.deep,
            force=args.force,
        )
    )
    return 0


def cmd_enrich_candidates(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = suggest_enrichment_candidates(
        cfg,
        limit=args.limit,
        page_type=args.category or None,
    )
    if args.text:
        print(format_enrichment_candidates_markdown(res))
    else:
        _print_json(res)
    return 0


def cmd_lookup(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(
        lookup_contact(
            cfg,
            args.name,
            company=args.company,
            email=args.email,
            phone=args.phone,
            linkedin_url=args.linkedin,
            x_handle=args.x,
            domain=args.domain,
            role=args.role,
            include_phone=args.include_phone,
            include_personal_email=args.include_personal_email,
            deep=args.deep,
            category=args.category,
        )
    )
    return 0


def _read_secret_arg(val: str | None) -> str:
    if val == "-":
        return sys.stdin.read().strip()
    if val:
        return val.strip()
    raise ValueError("Pass --key <value> or --key - (to read from stdin).")


def _connect_cli_oauth_provider(
    args: argparse.Namespace,
    *,
    composio_slug: str,
    clean_alias: str | None,
    finish_fn: Any,
    connect_fn: Any,
    start_fn: Any,
) -> None:
    if args.code:
        _print_json(finish_fn(args.code))
    elif args.key:
        _print_json(connect_fn(_read_secret_arg(args.key)))
    elif has_composio() and not args.paste:
        _print_json(start_composio_connect(composio_slug, alias=clean_alias))
    else:
        _print_json(start_fn(paste_mode=args.paste))


def _connect_cli_granola(args: argparse.Namespace, cfg: Any, clean_alias: str | None) -> None:
    if args.code:
        _print_json(finish_granola_oauth(args.code))
    elif args.cache:
        res = ingest_granola_cache(cfg, Path(args.cache).expanduser())
        sync_vault(cfg, embed=True)
        _print_json(res)
    elif args.key:
        _print_json(connect_granola(_read_secret_arg(args.key)))
    elif args.oauth or args.paste:
        _print_json(start_granola_oauth(paste_mode=args.paste))
    elif has_composio():
        _print_json(start_composio_connect("granola_mcp", alias=clean_alias))
    else:
        _print_json(
            {
                "provider": "granola",
                "options": [
                    "OAuth MCP (works on Free & Paid plans): tuikbrain connect granola --oauth --paste",
                    "Business/Enterprise API key: tuikbrain connect granola --key <grn_key>",
                    "macOS/desktop cache import: tuikbrain connect granola --cache /path/to/cache-v3.json",
                ],
            }
        )


def cmd_connect(args: argparse.Namespace) -> int:
    from tuikbrain.decision_router import resolve_provider_and_alias

    cfg = load_config()
    resolved = resolve_provider_and_alias(cfg, args.provider)
    provider = resolved["provider"] or args.provider.strip().lower()
    clean_alias = getattr(args, "alias", None) or resolved["alias"] or None
    if provider == "composio":
        _print_json(connect_composio_key(_read_secret_arg(args.key)))
        return 0
    if args.wait_composio:
        _print_json(wait_for_composio_connection(provider, account_id=args.account_id))
        return 0
    if provider in {"fireflies", "notion"}:
        specs = {
            "fireflies": ("fireflies", finish_fireflies_oauth, connect_fireflies, start_fireflies_oauth),
            "notion": ("notion", finish_notion_oauth, connect_notion, start_notion_oauth),
        }
        cslug, finish_fn, connect_fn, start_fn = specs[provider]
        _connect_cli_oauth_provider(
            args,
            composio_slug=cslug,
            clean_alias=clean_alias,
            finish_fn=finish_fn,
            connect_fn=connect_fn,
            start_fn=start_fn,
        )
        return 0
    if provider in ("granola", "granola_mcp"):
        _connect_cli_granola(args, cfg, clean_alias)
        return 0
    if provider in MANAGED_TOOLKITS:
        _print_json(start_composio_connect(provider, alias=clean_alias))
        return 0
    if provider == "google":
        if args.code:
            _print_json(finish_google_paste(args.code))
        elif has_composio() and not args.client_json:
            _print_json(
                {
                    "status": "awaiting_user_authorization",
                    "provider": "google",
                    "gmail": start_composio_connect("gmail", alias=clean_alias),
                    "googlecalendar": start_composio_connect("googlecalendar", alias=clean_alias),
                }
            )
        else:
            _print_json(start_google_auth(client_json_path=args.client_json, paste_mode=args.paste))
        return 0

    raise SystemExit(
        f"Unknown app '{args.provider}'. "
        f"Supported: composio, {', '.join(MANAGED_TOOLKITS)}, google, fireflies, granola."
    )


def _meeting_provider_mode(active: bool, key: str | None, has_oauth: bool) -> str | None:
    if active:
        return "managed_oauth"
    if key:
        return "api_key"
    if has_oauth:
        return "oauth_mcp"
    return None


def cmd_connections(args: argparse.Namespace) -> int:
    comp_accounts: dict[str, dict[str, Any]] = {}
    comp_all: dict[str, list[dict[str, Any]]] = {}
    if has_composio():
        try:
            comp_all = list_all_composio_accounts()
            comp_accounts = list_composio_accounts()
        except Exception:
            comp_accounts = {}
            comp_all = {}

    managed_apps = [
        ("gmail", ["gmail"]),
        ("googlecalendar", ["googlecalendar"]),
        ("outlook", ["outlook"]),
        ("googledrive", ["googledrive"]),
        ("notion", ["pages"]),
        ("slack", ["slack"]),
        ("hubspot", ["crm"]),
        ("clickup", ["tasks"]),
    ]
    native = []
    for slug, services in managed_apps:
        accs = comp_all.get(slug) or []
        active_accs = [a for a in accs if a.get("active")]
        active = bool(active_accs)
        native.append(
            {
                "provider": slug,
                "services": services,
                "connected": active,
                "active_count": len(active_accs),
                "accounts": accs,
                "mode": "managed_oauth" if active else None,
            }
        )
    ff_key = _get_fireflies_key()
    ff_active = bool((comp_accounts.get("fireflies") or {}).get("active"))
    ff_oauth = has_fireflies_oauth()
    gr_key = _get_granola_key()
    gr_active = bool((comp_accounts.get("granola_mcp") or {}).get("active"))
    gr_oauth = has_granola_oauth()
    google_connected = bool(
        load_cred("google")
        or (comp_accounts.get("gmail") or {}).get("active")
        or (comp_accounts.get("googlecalendar") or {}).get("active")
    )
    native.extend(
        [
            {
                "provider": "google",
                "services": ["gmail", "googlecalendar", "googlecontacts"],
                "connected": google_connected,
            },
            {
                "provider": "fireflies",
                "services": ["meetings"],
                "connected": bool(ff_active or ff_key or ff_oauth),
                "accounts": comp_all.get("fireflies") or [],
                "mode": _meeting_provider_mode(ff_active, ff_key, ff_oauth),
            },
            {
                "provider": "granola",
                "services": ["meetings"],
                "connected": bool(gr_active or gr_key or gr_oauth),
                "accounts": comp_all.get("granola_mcp") or [],
                "mode": _meeting_provider_mode(gr_active, gr_key, gr_oauth),
            },
        ]
    )
    _print_json({"managed_auth_ready": has_composio(), "native": native})
    return 0


def cmd_ingest(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(run_ingest(cfg, embed=not args.no_embed, force=args.force))
    return 0


def cmd_maintain(args: argparse.Namespace) -> int:
    cfg = load_config()
    _print_json(
        run_maintain(
            cfg,
            enrich_limit=args.enrich_limit,
            skip_enrich=not args.with_enrich,
            skip_dream=args.skip_dream,
        )
    )
    return 0


def cmd_dream(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = run_dream(
        cfg,
        days=args.days,
        limit=args.limit,
        apply=not args.dry_run,
        auto_fix_types=not args.no_auto_fix,
    )
    if args.text:
        print(format_dream_markdown(res))
    else:
        _print_json(res)
    return 0


def cmd_voice(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = capture_voice_note(
        cfg,
        audio_path=args.audio or None,
        transcript=args.transcript or "",
        title=args.title or "",
        category=args.category or "",
        language=args.language or "",
    )
    _print_json(res)
    return 0


def cmd_doctor(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = run_doctor(cfg, check_remote=args.remote)
    _print_json(res)
    return 0 if res.get("healthy") else 1


def cmd_schema(args: argparse.Namespace) -> int:
    cfg = load_config()
    if args.schema_cmd == "show":
        s = load_schema(cfg.schema_path)
        _print_json(
            {
                "name": s.name,
                "version": s.version,
                "types": {k: asdict(v) for k, v in s.types.items()},
                "relations": s.relations,
            }
        )
        return 0
    if args.schema_cmd == "validate":
        s = load_schema(cfg.schema_path)
        errs = s.validate()
        _print_json({"valid": not errs, "errors": errs})
        return 0 if not errs else 1
    if args.schema_cmd == "add-type":
        s = add_type_to_schema(
            cfg.schema_path,
            args.name,
            folder=args.folder,
            description=args.description,
            enrichable=args.enrichable,
            search_boost=args.boost,
        )
        (cfg.vault_path / s.folder_for(args.name.lower())).mkdir(parents=True, exist_ok=True)
        _print_json({"added": args.name.lower(), "types": list(s.types.keys())})
        return 0
    return 1


def cmd_customize(args: argparse.Namespace) -> int:
    cfg = load_config()
    aliases = [a.strip() for a in args.aliases.split(",") if a.strip()] if args.aliases else None
    sections = [s.strip() for s in args.sections.split(",") if s.strip()] if args.sections else None
    res = customize_brain(
        cfg.schema_path,
        cfg.enrichment_path,
        cfg.vault_path,
        action=args.action,
        category=args.category,
        folder=args.folder,
        description=args.description,
        aliases=aliases,
        enrichable=args.enrichable if args.enrichable else None,
        search_boost=args.boost,
        relation_name=args.relation,
        inverse_relation=args.inverse,
        frontmatter_field=args.field,
        enrichment_sections=sections,
    )
    _print_json(res)
    return 0


def cmd_digest(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = generate_digest(cfg, hours=args.hours, run_sync_first=args.sync)
    if args.text:
        print(res["summary_markdown"])
    else:
        _print_json(res)
    return 0


def cmd_pre_meeting(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = run_pre_meeting_briefs(
        cfg,
        min_ahead_minutes=args.min_ahead,
        max_ahead_minutes=args.max_ahead,
        alert_only=args.alert_only,
    )
    if args.text:
        if res["summary_markdown"]:
            print(res["summary_markdown"])
    else:
        _print_json(res)
    return 0


def cmd_weekly_review(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = run_weekly_review(cfg, days=args.days)
    if args.text:
        print(res["summary_markdown"])
    else:
        _print_json(res)
    return 0


def cmd_check_connections(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = check_connection_health(
        cfg,
        alert_only=args.alert_only,
        generate_reconnect_links=getattr(args, "reconnect_links", False),
    )
    if args.text:
        if res["summary_markdown"]:
            print(res["summary_markdown"])
    else:
        _print_json(res)
    return 0


def cmd_nudges(args: argparse.Namespace) -> int:
    cfg = load_config()
    res = run_slipping_nudges(cfg, alert_only=args.alert_only)
    if args.text:
        if res["summary_markdown"]:
            print(res["summary_markdown"])
    else:
        _print_json(res)
    return 0


def cmd_mcp(args: argparse.Namespace) -> int:
    from tuikbrain.mcp_server import main as mcp_main

    mcp_main()
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    from tuikbrain.oauth_server import run_http_server

    run_http_server(
        host=args.host,
        port=args.port,
        public_url=args.public_url or None,
        tunnel=args.tunnel,
        reset_password=args.reset_password,
        static_client=args.static_client,
        redirect_uris=list(args.redirect_uri) or None,
        no_auth=args.no_auth,
        show_secret=args.show_secret,
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="tuikbrain",
        description="Tuik Brain — plug-and-play multimodal second brain.",
    )
    sub = p.add_subparsers(dest="command", required=True)

    for name in ("init", "setup"):
        sp = sub.add_parser(name, help="Initialize vault, PostgreSQL+pgvector schema, and optional Hermes integration")
        sp.add_argument("--vault", help="Vault directory (default: ~/brain)")
        sp.add_argument("--db-url", help="PostgreSQL connection URL")
        sp.add_argument("--hermes", action="store_true", help="Register Tuik Brain MCP server in Hermes")
        sp.add_argument(
            "--crons",
            action="store_true",
            help="Also register hourly ingest + nightly maintain Hermes crons",
        )
        sp.add_argument(
            "--force-templates",
            action="store_true",
            help="Overwrite schema.yaml & enrichment.yaml with defaults",
        )
        sp.set_defaults(func=cmd_init if name == "init" else cmd_setup)

    sp = sub.add_parser("sync", help="Sync and embed Markdown files and images from vault")
    sp.add_argument("--no-embed", action="store_true")
    sp.add_argument("--force", action="store_true")
    sp.set_defaults(func=cmd_sync)

    sp = sub.add_parser(
        "search",
        help="Hybrid multimodal search or exact literal search across text, images, and graph",
    )
    sp.add_argument("query", nargs="?", default=None, help="Text query")
    sp.add_argument("--image", help="Image path or URL for visual/multimodal search")
    sp.add_argument("--type", help="Filter by schema page type")
    sp.add_argument("--modality", choices=["text", "image"], help="Filter by modality")
    sp.add_argument(
        "--exact",
        action="store_true",
        help="Exhaustive literal search (emails, phones, IDs, exact quotes)",
    )
    sp.add_argument("--limit", type=int, default=8)
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_search)

    sp = sub.add_parser("think", help="Retrieve evidence and synthesize a cited answer")
    sp.add_argument("question")
    sp.add_argument("--image", help="Optional image context")
    sp.add_argument("--fast", action="store_true", help="Use fast query model instead of deep synthesis model")
    sp.add_argument("--limit", type=int, default=8)
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_think)

    sp = sub.add_parser("remember", help="Write a note (plus optional image) into vault and index it")
    sp.add_argument("content")
    sp.add_argument("--title")
    sp.add_argument("--type", default="note")
    sp.add_argument("--slug")
    sp.add_argument("--image", help="Attach image path into vault/media and link it")
    sp.add_argument("--no-embed", action="store_true")
    sp.set_defaults(func=cmd_remember)

    sp = sub.add_parser("edit", help="Surgically replace text inside an existing page (auto-snapshots version)")
    sp.add_argument("slug")
    sp.add_argument("old_text")
    sp.add_argument("new_text")
    sp.add_argument("--replace-all", action="store_true")
    sp.add_argument("--reason", default="edit")
    sp.add_argument("--no-embed", action="store_true")
    sp.set_defaults(func=cmd_edit)

    sp = sub.add_parser("append", help="Append text to an existing page or ## Section (auto-snapshots version)")
    sp.add_argument("slug")
    sp.add_argument("text")
    sp.add_argument("--section", default="")
    sp.add_argument("--timestamp", action="store_true")
    sp.add_argument("--reason", default="append")
    sp.add_argument("--no-embed", action="store_true")
    sp.set_defaults(func=cmd_append)

    sp = sub.add_parser("forget", help="Soft-delete a page (or noisy contacts) to .trash (reversible via restore)")
    sp.add_argument("slug", nargs="?", default="")
    sp.add_argument("--reason", default="archived")
    sp.add_argument("--slugs", default="", help="Comma-separated slugs to archive in bulk")
    sp.add_argument("--noisy-contacts", action="store_true", help="Archive all detected newsletter/sponsor/automated contacts")
    sp.set_defaults(func=cmd_forget)

    sp_cb = sub.add_parser("clean-brain", help="Archive all active notes and open follow-ups to .trash")
    sp_cb.add_argument("--reason", default="clean_brain")
    sp_cb.set_defaults(func=cmd_clean_brain)

    sp = sub.add_parser("restore", help="Restore a soft-deleted page from .trash or version history")
    sp.add_argument("slug")
    sp.add_argument("--no-embed", action="store_true")
    sp.set_defaults(func=cmd_restore)

    sp = sub.add_parser("history", help="List, view, or revert page version history")
    sp.add_argument("slug")
    sp.add_argument("--action", choices=["list", "view", "revert"], default="list")
    sp.add_argument("--version-id", type=int, default=0)
    sp.add_argument("--limit", type=int, default=15)
    sp.add_argument("--no-embed", action="store_true")
    sp.set_defaults(func=cmd_history)

    sp = sub.add_parser("get", help="Get full page and graph edges by slug or title")
    sp.add_argument("slug")
    sp.set_defaults(func=cmd_get)

    sp = sub.add_parser("link", help="Create a typed relationship between two slugs")
    sp.add_argument("source")
    sp.add_argument("target")
    sp.add_argument("--relation", default="related_to")
    sp.add_argument("--evidence", default="manual")
    sp.set_defaults(func=cmd_link)

    sp = sub.add_parser("graph", help="Explore backlinks, outgoing links, and multi-hop graph connections")
    sp.add_argument("slug")
    sp.add_argument("--direction", choices=["both", "in", "out"], default="both")
    sp.add_argument("--depth", type=int, default=2)
    sp.add_argument("--relation", default="")
    sp.add_argument("--limit", type=int, default=40)
    sp.set_defaults(func=cmd_graph)

    sp = sub.add_parser("loops", help="Manage open commitments, action items, and waiting-on follow-ups")
    sp.add_argument(
        "--action",
        choices=["list", "add", "done", "dismiss", "reopen", "dismiss_all", "done_all"],
        default="list",
    )
    sp.add_argument("--status", default="open")
    sp.add_argument("--owner", default="")
    sp.add_argument("--counterparty", default="")
    sp.add_argument("--title", default="")
    sp.add_argument("--due-date", default="")
    sp.add_argument("--source-slug", default="")
    sp.add_argument("--id", type=int, default=0)
    sp.add_argument("--limit", type=int, default=30)
    sp.add_argument("--scope", default="")
    sp.add_argument("--older-than-days", type=int, default=0)
    sp.add_argument("--ids", default="")
    sp.set_defaults(func=cmd_loops)

    sp = sub.add_parser("enrich", help="Enrich a person or company via treg.to + gemini-4-hydrogen")
    sp.add_argument("target", nargs="?")
    sp.add_argument("--email")
    sp.add_argument("--phone")
    sp.add_argument("--linkedin")
    sp.add_argument("--x")
    sp.add_argument("--domain")
    sp.add_argument("--company")
    sp.add_argument("--include-phone", action="store_true", help="Opt in to treg phone lookup")
    sp.add_argument("--include-personal-email", action="store_true", help="Opt in to treg personal email lookup")
    sp.add_argument(
        "--deep",
        action="store_true",
        help="Enable all optional treg people-search/phone/personal-email steps",
    )
    sp.add_argument("--force", action="store_true")
    sp.add_argument("--stale", action="store_true", help="Enrich stale/new contacts")
    sp.add_argument("--limit", type=int, default=5)
    sp.set_defaults(func=cmd_enrich)

    sp_ec = sub.add_parser(
        "enrich-candidates",
        help="List contacts/companies missing info with suggested enrichment strategies",
    )
    sp_ec.add_argument("--limit", type=int, default=10)
    sp_ec.add_argument("--category", choices=["person", "company", ""], default="")
    sp_ec.add_argument("--text", action="store_true", help="Print plain-English Telegram Markdown")
    sp_ec.set_defaults(func=cmd_enrich_candidates)

    sp_lk = sub.add_parser(
        "lookup",
        help="Ad-hoc contact/company LinkedIn & profile lookup without saving to the vault",
    )
    sp_lk.add_argument("name")
    sp_lk.add_argument("--company")
    sp_lk.add_argument("--email")
    sp_lk.add_argument("--phone")
    sp_lk.add_argument("--linkedin")
    sp_lk.add_argument("--x")
    sp_lk.add_argument("--domain")
    sp_lk.add_argument("--role")
    sp_lk.add_argument("--include-phone", action="store_true", help="Opt in to treg phone lookup")
    sp_lk.add_argument("--include-personal-email", action="store_true", help="Opt in to treg personal email lookup")
    sp_lk.add_argument(
        "--deep",
        action="store_true",
        help="Enable all optional treg people-search/phone/personal-email steps",
    )
    sp_lk.add_argument("--category", choices=["person", "company"], default="person")
    sp_lk.set_defaults(func=cmd_lookup)

    sp = sub.add_parser("connect", help="Connect sources (gmail, googlecalendar, outlook, notion, ...)")
    sp.add_argument("provider", help="App slug (e.g. gmail, googlecalendar, outlook, notion, fireflies, granola)")
    sp.add_argument("--alias", help="Optional label for multi-account connections (e.g. work, personal)")
    sp.add_argument("--client-json", help="Google OAuth client_secret_*.json path")
    sp.add_argument("--paste", action="store_true", help="Headless OAuth paste-back mode")
    sp.add_argument("--wait-composio", action="store_true", help=argparse.SUPPRESS)
    sp.add_argument("--account-id", help=argparse.SUPPRESS)
    sp.add_argument("--code", help="Redirect URL or code for OAuth completion")
    sp.add_argument("--key", help="API key/token (use '-' to read from stdin)")
    sp.add_argument("--cache", help="Path to local Granola cache-v3.json")
    sp.add_argument("--oauth", action="store_true", help="Connect via OAuth 2.0 MCP")
    sp.set_defaults(func=cmd_connect)

    def _cmd_disconnect(dargs: argparse.Namespace) -> int:
        from tuikbrain.connectors.composio_ingest import _normalize_toolkit

        slug = _normalize_toolkit(dargs.provider)
        aid = str(dargs.account_id or "").strip()
        if not aid:
            accs = list_all_composio_accounts().get(slug) or []
            needle = str(getattr(dargs, "target", "") or "").strip().lower()
            if needle:
                for field in ("id", "email", "alias", "account_name"):
                    exact = [a for a in accs if str(a.get(field) or "").strip().lower() == needle]
                    if len(exact) == 1:
                        aid = str(exact[0].get("id") or "")
                        break
                if not aid:
                    partial = [
                        a
                        for a in accs
                        if needle in str(a.get("email") or "").lower()
                        or needle in str(a.get("account_name") or "").lower()
                        or needle in str(a.get("alias") or "").lower()
                    ]
                    if len(partial) == 1:
                        aid = str(partial[0].get("id") or "")
            elif len(accs) == 1:
                aid = str(accs[0].get("id") or "")
            else:
                active = [a for a in accs if a.get("active")]
                if len(active) == 1:
                    aid = str(active[0].get("id") or "")
        if not aid:
            _print_json({"error": f"Could not uniquely identify {slug} account to disconnect."})
            return 1
        _print_json(remove_composio_account(slug, aid))
        return 0

    sp_dc = sub.add_parser("disconnect", help="Disconnect a specific Composio-connected account")
    sp_dc.add_argument("provider", help="App slug (e.g. gmail, googlecalendar, outlook)")
    sp_dc.add_argument("--account-id", default="", help="Account ID from `tuikbrain connections`")
    sp_dc.add_argument("--target", default="", help="Account email, display name, or current label")
    sp_dc.set_defaults(func=_cmd_disconnect)

    def _cmd_rename_account(rargs: argparse.Namespace) -> int:
        from tuikbrain.connectors.composio_ingest import _normalize_toolkit

        slug = _normalize_toolkit(rargs.provider)
        aid = str(rargs.account_id or "").strip()
        if not aid and rargs.target:
            needle = rargs.target.strip().lower()
            accs = list_all_composio_accounts().get(slug) or []
            for field in ("id", "email", "alias", "account_name"):
                matched = [a for a in accs if str(a.get(field) or "").strip().lower() == needle]
                if len(matched) == 1:
                    aid = str(matched[0].get("id") or "")
                    break
        if not aid:
            accs = list_all_composio_accounts().get(slug) or []
            if len(accs) == 1:
                aid = str(accs[0].get("id") or "")
            else:
                raise SystemExit(
                    json.dumps(
                        {"error": f"Could not uniquely identify {slug} account; pass --account-id."},
                        ensure_ascii=False,
                    )
                )
        _print_json(rename_composio_account(slug, aid, rargs.alias))
        return 0

    sp_rn = sub.add_parser("rename-account", help="Edit the label (alias) on an existing connected account")
    sp_rn.add_argument("provider", help="App slug (e.g. gmail, googlecalendar, outlook)")
    sp_rn.add_argument("--account-id", default="", help="Account ID from `tuikbrain connections`")
    sp_rn.add_argument("--target", default="", help="Account email, display name, or current label")
    sp_rn.add_argument("--alias", required=True, help="New label to set on the account")
    sp_rn.set_defaults(func=_cmd_rename_account)

    sp = sub.add_parser("connections", help="List connector status")
    sp.set_defaults(func=cmd_connections)

    sp = sub.add_parser("ingest", help="Run incremental connector + vault ingestion (Cron 1)")
    sp.add_argument("--no-embed", action="store_true")
    sp.add_argument("--force", action="store_true")
    sp.set_defaults(func=cmd_ingest)

    sp = sub.add_parser("maintain", help="Run nightly maintenance, synthesis, and doctor check (Cron 2)")
    sp.add_argument("--enrich-limit", type=int, default=5)
    sp.add_argument("--with-enrich", action="store_true", help="Also auto-enrich stale contacts (off by default)")
    sp.add_argument(
        "--skip-enrich",
        action="store_true",
        help="Deprecated no-op; enrichment is already skipped by default",
    )
    sp.add_argument("--skip-dream", action="store_true")
    sp.set_defaults(func=cmd_maintain)

    sp_dr = sub.add_parser("dream", help="Run overnight knowledge synthesis, link extraction, and type-drift fixes")
    sp_dr.add_argument("--days", type=int, default=7)
    sp_dr.add_argument("--limit", type=int, default=15)
    sp_dr.add_argument("--dry-run", action="store_true")
    sp_dr.add_argument("--no-auto-fix", action="store_true")
    sp_dr.add_argument("--text", action="store_true")
    sp_dr.set_defaults(func=cmd_dream)

    sp_vc = sub.add_parser("voice", help="Transcribe and structure a voice memo or audio file into the brain")
    sp_vc.add_argument("--audio", default="")
    sp_vc.add_argument("--transcript", default="")
    sp_vc.add_argument("--title", default="")
    sp_vc.add_argument("--category", default="")
    sp_vc.add_argument("--language", default="")
    sp_vc.set_defaults(func=cmd_voice)

    sp = sub.add_parser("doctor", help="Check system health")
    sp.add_argument("--remote", action="store_true", help="Also verify live OpenRouter API key")
    sp.set_defaults(func=cmd_doctor)

    def _cmd_undo(uargs: argparse.Namespace) -> int:
        from tuikbrain.search import undo_last_change

        cfg = load_config()
        _print_json(undo_last_change(cfg, embed=not uargs.no_embed))
        return 0

    sp_undo = sub.add_parser("undo", help="Undo the most recent save, edit, or archive in the brain")
    sp_undo.add_argument("--no-embed", action="store_true")
    sp_undo.set_defaults(func=_cmd_undo)

    sp_dig = sub.add_parser("digest", help="Generate a plain-English daily summary of ingested notes and follow-ups")
    sp_dig.add_argument("--hours", type=int, default=24)
    sp_dig.add_argument("--sync", action="store_true", help="Run connector + vault sync right before building summary")
    sp_dig.add_argument("--text", action="store_true", help="Print human-readable Markdown summary")
    sp_dig.set_defaults(func=cmd_digest)

    sp_pm = sub.add_parser("pre-meeting", help="Generate pre-meeting cheat sheets for external calls starting soon")
    sp_pm.add_argument("--min-ahead", type=int, default=5)
    sp_pm.add_argument("--max-ahead", type=int, default=30)
    sp_pm.add_argument("--alert-only", action="store_true", help="Dedupe sent briefs and stay silent when none match")
    sp_pm.add_argument("--text", action="store_true", help="Print human-readable Markdown")
    sp_pm.set_defaults(func=cmd_pre_meeting)

    sp_wr = sub.add_parser("weekly-review", help="Generate weekly review and plain-English brain hygiene check")
    sp_wr.add_argument("--days", type=int, default=7)
    sp_wr.add_argument("--text", action="store_true", help="Print human-readable Markdown")
    sp_wr.set_defaults(func=cmd_weekly_review)

    sp_cc = sub.add_parser("check-connections", help="Verify connected apps and alert only on expired sign-ins")
    sp_cc.add_argument("--alert-only", action="store_true", help="Stay silent when all connected apps are healthy")
    sp_cc.add_argument(
        "--reconnect-links",
        action="store_true",
        help="Generate fresh sign-in links for expired connections",
    )
    sp_cc.add_argument("--text", action="store_true", help="Print human-readable Markdown")
    sp_cc.set_defaults(func=cmd_check_connections)

    sp_nd = sub.add_parser("nudges", help="Surface overdue follow-ups, waiting-on items, and contacts going cold")
    sp_nd.add_argument("--alert-only", action="store_true", help="Stay silent when nothing needs a nudge")
    sp_nd.add_argument("--text", action="store_true", help="Print human-readable Markdown")
    sp_nd.set_defaults(func=cmd_nudges)

    sp_schema = sub.add_parser("schema", help="Inspect or extend your schema pack")
    s_sub = sp_schema.add_subparsers(dest="schema_cmd", required=True)
    s_sub.add_parser("show", help="Print active schema pack")
    s_sub.add_parser("validate", help="Validate active schema pack")
    s_add = s_sub.add_parser("add-type", help="Add a custom page type")
    s_add.add_argument("name")
    s_add.add_argument("--folder")
    s_add.add_argument("--description", default="")
    s_add.add_argument("--enrichable", action="store_true")
    s_add.add_argument("--boost", type=float, default=1.0)
    sp_schema.set_defaults(func=cmd_schema)

    sp_cust = sub.add_parser("customize", help="Customize categories, relations, and enrichment sections")
    sp_cust.add_argument(
        "--action",
        choices=[
            "show",
            "add_category",
            "update_category",
            "remove_category",
            "add_relation",
            "set_enrichment_sections",
        ],
        default="show",
    )
    sp_cust.add_argument("--category", default="")
    sp_cust.add_argument("--folder", default="")
    sp_cust.add_argument("--description", default="")
    sp_cust.add_argument("--aliases", default="", help="Comma-separated aliases")
    sp_cust.add_argument("--enrichable", action="store_true")
    sp_cust.add_argument("--boost", type=float, default=None)
    sp_cust.add_argument("--relation", default="")
    sp_cust.add_argument("--inverse", default="")
    sp_cust.add_argument("--field", default="")
    sp_cust.add_argument("--sections", default="", help="Comma-separated enrichment section names")
    sp_cust.set_defaults(func=cmd_customize)

    def _cmd_action(aargs: argparse.Namespace) -> int:
        from tuikbrain.connectors.action_store import cancel_pending_action, list_pending_actions
        from tuikbrain.connectors.composio_actions import execute_pending_action

        op = str(aargs.operation or "").strip().lower()
        if op == "list":
            _print_json({"pending": list_pending_actions()})
            return 0
        tok = str(aargs.token or "").strip()
        if not tok:
            _print_json({"error": "Approval token is required."})
            return 1
        if op == "cancel":
            res = cancel_pending_action(tok)
            _print_json(res)
            return 0 if res.get("status") == "cancelled" else 1
        if op == "approve":
            cfg = load_config()
            res = execute_pending_action(cfg, tok)
            _print_json(res)
            return 0 if res.get("status") == "executed" else 1
        _print_json({"error": f"Unknown action operation: {op}"})
        return 1

    sp_act = sub.add_parser("action", help="List, approve, or cancel staged external app write actions")
    sp_act.add_argument("operation", choices=["list", "approve", "cancel"], help="Action queue operation")
    sp_act.add_argument("token", nargs="?", default="", help="One-shot approval token (act_...)")
    sp_act.set_defaults(func=_cmd_action)

    sp = sub.add_parser("mcp", help="Run stdio MCP server")
    sp.set_defaults(func=cmd_mcp)

    sp_srv = sub.add_parser(
        "serve",
        help="Run Streamable HTTP MCP server with built-in OAuth 2.1 (for ChatGPT Web, Claude Web, Cursor)",
    )
    sp_srv.add_argument("--host", default="127.0.0.1", help="Bind address (default: 127.0.0.1)")
    sp_srv.add_argument("--port", type=int, default=8788, help="Port to listen on (default: 8788)")
    sp_srv.add_argument("--public-url", default="", help="Public HTTPS base URL (e.g. https://brain.example.com)")
    sp_srv.add_argument(
        "--tunnel",
        action="store_true",
        help="Launch a temporary Cloudflare Quick Tunnel for instant testing",
    )
    sp_srv.add_argument(
        "--reset-password",
        action="store_true",
        help="Generate and print a new OAuth access passphrase",
    )
    sp_srv.add_argument(
        "--static-client",
        action="store_true",
        help="Also generate static OAuth Client ID and Client Secret",
    )
    sp_srv.add_argument(
        "--redirect-uri",
        action="append",
        default=[],
        help="Redirect URI for --static-client (repeatable)",
    )
    sp_srv.add_argument("--no-auth", action="store_true", help="Disable OAuth (local loopback testing only)")
    sp_srv.add_argument(
        "--show-secret",
        action="store_true",
        help="Print newly generated passphrase/client secret even in non-interactive stdout",
    )
    sp_srv.set_defaults(func=cmd_serve)

    return p


def main() -> None:
    from tuikbrain.billing import ProviderCreditsError, credits_error_payload

    parser = build_parser()
    args = parser.parse_args()
    try:
        rc = args.func(args)
    except ProviderCreditsError as exc:
        if getattr(args, "text", False):
            print(exc.user_message)
            sys.exit(0)
        _print_json(credits_error_payload(exc))
        sys.exit(2)
    sys.exit(rc)


if __name__ == "__main__":
    main()
