from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import yaml

CORE_PROTECTED_TYPES = {"note", "media"}


def _validate_folder_rel(raw_folder: str) -> str:
    """Validate that a schema folder stays strictly inside the vault root."""
    s = raw_folder.strip()
    if not s or "\\" in s or "\x00" in s:
        raise ValueError(f"Invalid folder path: {raw_folder!r}")
    if s.startswith("/"):
        raise ValueError(f"Folder path must be relative to the vault: {raw_folder!r}")
    parts = [p for p in s.split("/") if p]
    if not parts or any(p in {".", ".."} for p in parts):
        raise ValueError(f"Folder path cannot escape the vault: {raw_folder!r}")
    return "/".join(parts) + "/"


def _clean_key(raw: str) -> str:
    s = re.sub(r"[^a-z0-9_\-]+", "_", raw.strip().lower()).strip("_")
    return s


@dataclass
class TypeDef:
    name: str
    folder: str
    aliases: list[str] = field(default_factory=list)
    enrichable: bool = False
    search_boost: float = 1.0
    description: str = ""
    frontmatter_links: dict[str, str] = field(default_factory=dict)


@dataclass
class SchemaPack:
    name: str
    version: str
    description: str
    types: dict[str, TypeDef]
    relations: dict[str, dict[str, str]]

    def resolve_type(self, raw_type: str | None) -> str | None:
        if not raw_type:
            return None
        key = raw_type.strip().lower()
        if key in self.types:
            return key
        for tname, tdef in self.types.items():
            if key in [a.lower() for a in tdef.aliases]:
                return tname
            if key == tdef.folder.strip("/").lower():
                return tname
        # Singular/plural convenience (e.g. "deals" -> "deal", "companies" -> "company")
        if key.endswith("ies") and (key[:-3] + "y") in self.types:
            return key[:-3] + "y"
        if key.endswith("s") and key[:-1] in self.types:
            return key[:-1]
        return None

    def infer_type_from_path(self, rel_path: str) -> str:
        norm = rel_path.replace("\\", "/").lstrip("/")
        for tname, tdef in self.types.items():
            folder = tdef.folder.strip("/")
            if folder and (norm.startswith(folder + "/") or norm == folder):
                return tname
        if norm.startswith("inbox/"):
            return "note"
        return "note" if "note" in self.types else next(iter(self.types))

    def get_boost(self, page_type: str) -> float:
        tdef = self.types.get(page_type)
        return tdef.search_boost if tdef else 1.0

    def folder_for(self, page_type: str) -> str:
        tdef = self.types.get(page_type)
        if tdef:
            return tdef.folder.strip("/")
        return "notes"

    def validate(self) -> list[str]:
        errors: list[str] = []
        if not self.types:
            errors.append("Schema defines zero types.")
        seen_folders: dict[str, str] = {}
        for tname, tdef in self.types.items():
            raw_folder = tdef.folder.strip()
            if raw_folder.startswith("/") or "\\" in raw_folder or ".." in Path(raw_folder).parts:
                errors.append(f"Type '{tname}' has unsafe folder '{tdef.folder}'.")
                continue
            folder = raw_folder.strip("/")
            if not folder:
                errors.append(f"Type '{tname}' has empty folder.")
            elif folder in seen_folders:
                errors.append(
                    f"Folder '{folder}' claimed by both '{seen_folders[folder]}' and '{tname}'."
                )
            else:
                seen_folders[folder] = tname
            for fm_key, rel in tdef.frontmatter_links.items():
                if self.relations and rel not in self.relations:
                    errors.append(
                        f"Type '{tname}' frontmatter_links.{fm_key} references unknown relation '{rel}'."
                    )
        return errors


def load_schema(path: Path) -> SchemaPack:
    raw: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    types: dict[str, TypeDef] = {}
    for name, spec in (raw.get("types") or {}).items():
        spec = spec or {}
        types[str(name).lower()] = TypeDef(
            name=str(name).lower(),
            folder=str(spec.get("folder", f"{name}s/")),
            aliases=[str(a) for a in (spec.get("aliases") or [])],
            enrichable=bool(spec.get("enrichable", False)),
            search_boost=float(spec.get("search_boost", 1.0)),
            description=str(spec.get("description", "")),
            frontmatter_links={
                str(k): str(v) for k, v in (spec.get("frontmatter_links") or {}).items()
            },
        )
    relations: dict[str, dict[str, str]] = {
        str(k): dict(v or {}) for k, v in (raw.get("relations") or {}).items()
    }
    return SchemaPack(
        name=str(raw.get("name", "custom")),
        version=str(raw.get("version", "1.0")),
        description=str(raw.get("description", "")),
        types=types,
        relations=relations,
    )


def add_type_to_schema(
    path: Path,
    name: str,
    folder: str | None = None,
    description: str = "",
    enrichable: bool = False,
    search_boost: float = 1.0,
    aliases: list[str] | None = None,
    frontmatter_links: dict[str, str] | None = None,
) -> SchemaPack:
    raw: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    types = raw.setdefault("types", {})
    key = _clean_key(name)
    if not key:
        raise ValueError("Category name must contain letters or numbers.")
    existing = dict(types.get(key) or {})
    default_plural = f"{key[:-1]}ies/" if key.endswith("y") else f"{key}s/"
    folder_val = _validate_folder_rel(folder or existing.get("folder") or default_plural)

    merged_aliases = list(dict.fromkeys([*(existing.get("aliases") or []), *(aliases or [])]))
    merged_links = dict(existing.get("frontmatter_links") or {})
    if frontmatter_links:
        relations = raw.setdefault("relations", {})
        for fm_k, rel_name in frontmatter_links.items():
            clean_rel = _clean_key(rel_name)
            if clean_rel:
                merged_links[_clean_key(fm_k)] = clean_rel
                relations.setdefault(clean_rel, {"inverse": f"{clean_rel}_inverse"})

    types[key] = {
        "folder": folder_val,
        "aliases": merged_aliases,
        "enrichable": bool(enrichable),
        "search_boost": float(search_boost),
        "description": description or existing.get("description") or f"Items organized under {key}",
    }
    if merged_links:
        types[key]["frontmatter_links"] = merged_links

    candidate_yaml = yaml.safe_dump(raw, sort_keys=False, allow_unicode=True)
    # Validate parsed candidate before overwriting schema.yaml on disk.
    cand_types: dict[str, TypeDef] = {}
    for tname, spec in (raw.get("types") or {}).items():
        spec = spec or {}
        cand_types[str(tname).lower()] = TypeDef(
            name=str(tname).lower(),
            folder=str(spec.get("folder", f"{tname}s/")),
            aliases=[str(a) for a in (spec.get("aliases") or [])],
            enrichable=bool(spec.get("enrichable", False)),
            search_boost=float(spec.get("search_boost", 1.0)),
            description=str(spec.get("description", "")),
            frontmatter_links={
                str(k): str(v) for k, v in (spec.get("frontmatter_links") or {}).items()
            },
        )
    cand_relations = {str(k): dict(v or {}) for k, v in (raw.get("relations") or {}).items()}
    candidate_pack = SchemaPack(
        name=str(raw.get("name", "custom")),
        version=str(raw.get("version", "1.0")),
        description=str(raw.get("description", "")),
        types=cand_types,
        relations=cand_relations,
    )
    errs = candidate_pack.validate()
    if errs:
        raise ValueError(f"Invalid schema update: {'; '.join(errs)}")
    path.write_text(candidate_yaml, encoding="utf-8")
    return load_schema(path)


def _customize_show(schema: SchemaPack, enrich_raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "categories": {k: asdict(v) for k, v in schema.types.items()},
        "relations": schema.relations,
        "enrichment_sections": enrich_raw.get("sections", {}),
        "protected_sections": enrich_raw.get("protected_sections", ["Assessment", "Private Notes"]),
    }


def _customize_upsert_category(
    schema: SchemaPack,
    schema_path: Path,
    vault_path: Path,
    *,
    category: str,
    folder: str,
    description: str,
    aliases: list[str] | None,
    enrichable: bool | None,
    search_boost: float | None,
    frontmatter_field: str,
    relation_name: str,
) -> dict[str, Any]:
    if not category.strip():
        raise ValueError("Provide a category name (for example: 'deal', 'client', 'candidate').")
    key = _clean_key(category)
    existing = schema.types.get(key)
    eff_enrichable = enrichable if enrichable is not None else (existing.enrichable if existing else False)
    eff_boost = search_boost if search_boost is not None else (existing.search_boost if existing else 1.0)
    fm_links = {frontmatter_field: relation_name} if (frontmatter_field and relation_name) else None
    updated = add_type_to_schema(
        schema_path,
        key,
        folder=folder or (existing.folder if existing else None),
        description=description or (existing.description if existing else ""),
        enrichable=eff_enrichable,
        search_boost=eff_boost,
        aliases=aliases,
        frontmatter_links=fm_links,
    )
    vault_root = vault_path.resolve()
    folder_dir = (vault_root / updated.folder_for(key)).resolve()
    if not folder_dir.is_relative_to(vault_root):
        raise ValueError(f"Refusing to create category folder outside vault: {updated.folder_for(key)}")
    folder_dir.mkdir(parents=True, exist_ok=True)
    return {
        "status": "updated" if existing else "added",
        "category": asdict(updated.types[key]),
        "all_categories": list(updated.types.keys()),
    }


def _customize_remove_category(schema: SchemaPack, schema_path: Path, *, category: str) -> dict[str, Any]:
    key = schema.resolve_type(category) or _clean_key(category)
    if not key or key not in schema.types:
        raise ValueError(f"Category '{category}' does not exist.")
    if key in CORE_PROTECTED_TYPES:
        raise ValueError(f"Category '{key}' is a core built-in category and cannot be removed.")
    raw = yaml.safe_load(schema_path.read_text(encoding="utf-8")) or {}
    (raw.get("types") or {}).pop(key, None)
    schema_path.write_text(yaml.safe_dump(raw, sort_keys=False, allow_unicode=True), encoding="utf-8")
    updated = load_schema(schema_path)
    return {
        "status": "removed",
        "removed_category": key,
        "note": "Existing notes on disk were kept untouched.",
        "all_categories": list(updated.types.keys()),
    }


def _customize_add_relation(
    schema: SchemaPack,
    schema_path: Path,
    *,
    relation_name: str,
    inverse_relation: str,
    category: str,
    frontmatter_field: str,
) -> dict[str, Any]:
    rel_key = _clean_key(relation_name)
    if not rel_key:
        raise ValueError("Provide relation_name (for example: 'invested_in' or 'advises').")
    raw = yaml.safe_load(schema_path.read_text(encoding="utf-8")) or {}
    rels = raw.setdefault("relations", {})
    inv = _clean_key(inverse_relation) if inverse_relation.strip() else f"{rel_key}_by"
    rels[rel_key] = {"inverse": inv}
    if category.strip() and frontmatter_field.strip():
        cat_key = schema.resolve_type(category) or _clean_key(category)
        if cat_key in (raw.get("types") or {}):
            fm_map = raw["types"][cat_key].setdefault("frontmatter_links", {})
            fm_map[_clean_key(frontmatter_field)] = rel_key
    schema_path.write_text(yaml.safe_dump(raw, sort_keys=False, allow_unicode=True), encoding="utf-8")
    updated = load_schema(schema_path)
    return {
        "status": "added_relation",
        "relation": rel_key,
        "inverse": inv,
        "relations": updated.relations,
    }


def _normalize_enrichment_section_items(items: list[dict[str, str] | str]) -> list[dict[str, str]]:
    normalized: list[dict[str, str]] = []
    for item in items:
        if isinstance(item, dict):
            nm = str(item.get("name") or "").strip()
            gd = str(item.get("guidance") or f"Key insights and facts for {nm}.").strip()
        else:
            raw_s = str(item).strip()
            if ":" in raw_s:
                nm, gd = (p.strip() for p in raw_s.split(":", 1))
            else:
                nm, gd = raw_s, f"Concise synthesis of {raw_s}."
        if nm:
            normalized.append({"name": nm, "guidance": gd})
    return normalized


def _customize_set_enrichment_sections(
    schema: SchemaPack,
    enrichment_path: Path,
    enrich_raw: dict[str, Any],
    *,
    category: str,
    enrichment_sections: list[dict[str, str] | str] | None,
    protected_sections: list[str] | None,
) -> dict[str, Any]:
    target_cat = schema.resolve_type(category) or _clean_key(category or "person")
    if not enrichment_sections and not protected_sections:
        raise ValueError("Provide enrichment_sections or protected_sections to update.")
    if enrichment_sections:
        enrich_raw.setdefault("sections", {})[target_cat] = _normalize_enrichment_section_items(enrichment_sections)
    if protected_sections is not None:
        merged_prot = list(
            dict.fromkeys(["Assessment", "Private Notes", *[s.strip() for s in protected_sections if s.strip()]])
        )
        enrich_raw["protected_sections"] = merged_prot
    enrichment_path.parent.mkdir(parents=True, exist_ok=True)
    enrichment_path.write_text(yaml.safe_dump(enrich_raw, sort_keys=False, allow_unicode=True), encoding="utf-8")
    return {
        "status": "enrichment_updated",
        "category": target_cat,
        "sections": (enrich_raw.get("sections") or {}).get(target_cat, []),
        "protected_sections": enrich_raw.get("protected_sections", []),
    }


def customize_brain(
    schema_path: Path,
    enrichment_path: Path,
    vault_path: Path,
    *,
    action: str = "show",
    category: str = "",
    folder: str = "",
    description: str = "",
    aliases: list[str] | None = None,
    enrichable: bool | None = None,
    search_boost: float | None = None,
    relation_name: str = "",
    inverse_relation: str = "",
    frontmatter_field: str = "",
    enrichment_sections: list[dict[str, str] | str] | None = None,
    protected_sections: list[str] | None = None,
) -> dict[str, Any]:
    """Non-technical customization engine for categories, relationships, and enrichment templates."""
    act = action.strip().lower()
    schema = load_schema(schema_path)
    enrich_raw: dict[str, Any] = (
        yaml.safe_load(enrichment_path.read_text(encoding="utf-8")) or {}
        if enrichment_path.exists()
        else {}
    )

    if act == "show":
        return _customize_show(schema, enrich_raw)
    if act in {"add_category", "update_category"}:
        return _customize_upsert_category(
            schema,
            schema_path,
            vault_path,
            category=category,
            folder=folder,
            description=description,
            aliases=aliases,
            enrichable=enrichable,
            search_boost=search_boost,
            frontmatter_field=frontmatter_field,
            relation_name=relation_name,
        )
    if act == "remove_category":
        return _customize_remove_category(schema, schema_path, category=category)
    if act == "add_relation":
        return _customize_add_relation(
            schema,
            schema_path,
            relation_name=relation_name,
            inverse_relation=inverse_relation,
            category=category,
            frontmatter_field=frontmatter_field,
        )
    if act == "set_enrichment_sections":
        return _customize_set_enrichment_sections(
            schema,
            enrichment_path,
            enrich_raw,
            category=category,
            enrichment_sections=enrichment_sections,
            protected_sections=protected_sections,
        )
    raise ValueError(
        f"Unknown customize action '{action}'. "
        "Use: show, add_category, update_category, remove_category, add_relation, set_enrichment_sections."
    )
