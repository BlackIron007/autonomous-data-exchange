"""Extensible ISO 20275 regional legal-entity form registry and canonicalizer."""

from __future__ import annotations

import re
import unicodedata

# Multi-word & single-token legal entity forms grouped by jurisdiction (ISO 20275 inspired).
# Ordered longest-phrase-first during normalization so compound forms strip atomically.
ISO_LEGAL_FORMS_BY_REGION: dict[str, tuple[str, ...]] = {
    "global": (
        "public limited company",
        "limited liability partnership",
        "limited liability company",
        "private limited",
        "incorporated",
        "corporation",
        "company",
        "limited",
        "corp",
        "inc",
        "ltd",
        "llc",
        "llp",
        "lp",
        "plc",
        "co",
    ),
    "india": (
        "private limited",
        "pvt ltd",
        "p ltd",
        "opc pvt ltd",
        "opc",
        "llp",
        "ltd",
    ),
    "us": (
        "incorporated",
        "corporation",
        "company",
        "l l c",
        "l l p",
        "p l l c",
        "pllc",
        "p c",
        "pc",
        "llc",
        "llp",
        "lp",
        "inc",
        "corp",
        "co",
    ),
    "uk_ie": (
        "public limited company",
        "limited",
        "plc",
        "llp",
        "ltd",
        "cyf",
        "ccc",
    ),
    "eu": (
        "gmbh & co kg",
        "co kg",
        "gmbh",
        "mbh",
        "kgaa",
        "ag",
        "ohg",
        "ug",
        "s a r l",
        "sarl",
        "s a s",
        "sas",
        "s p a",
        "spa",
        "s r l",
        "srl",
        "s a",
        "sa",
        "s l",
        "sl",
        "b v",
        "bv",
        "n v",
        "nv",
        "sp z o o",
        "sp z oo",
        "oyj",
        "oy",
        "ab",
        "aps",
        "a s",
        "kft",
        "zrt",
        "ooo",
        "oao",
        "zao",
    ),
    "apac": (
        "pty ltd",
        "pty limited",
        "pty",
        "pte ltd",
        "pte",
        "sdn bhd",
        "bhd",
        "berhad",
        "tbk",
        "pt",
        "cv",
        "k k",
        "kk",
        "g k",
        "gk",
    ),
    "latam": (
        "s a de c v",
        "sa de cv",
        "s de r l",
        "ltda",
        "eirl",
        "s a s",
        "s a",
    ),
}

# Optional trailing qualifiers stripped only when a distinctive brand token remains.
CORPORATE_QUALIFIERS: frozenset[str] = frozenset(
    {
        "holdings",
        "holding",
        "group",
        "enterprises",
        "enterprise",
        "international",
        "intl",
    }
)

_SINGLE_LETTER_DOTS_RE = re.compile(r"\b(?:[a-z]\.){2,}[a-z]?\.?", re.IGNORECASE)
_SPACE_COLLAPSE_RE = re.compile(r"\s+")
_PUNCT_RE = re.compile(r"[^\w\s&]+", re.UNICODE)


def _fold_unicode_ascii(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in nfkd if unicodedata.category(ch) != "Mn")


def _build_sorted_phrases() -> tuple[str, ...]:
    all_forms: set[str] = set()
    for forms in ISO_LEGAL_FORMS_BY_REGION.values():
        for f in forms:
            cleaned = _SPACE_COLLAPSE_RE.sub(" ", _fold_unicode_ascii(f).lower()).strip()
            if cleaned:
                all_forms.add(cleaned)
    return tuple(sorted(all_forms, key=lambda s: (-len(s.split()), -len(s), s)))


_ALL_LEGAL_PHRASES: tuple[str, ...] = _build_sorted_phrases()


def canonicalize_entity_name(text: str) -> tuple[str, list[str]]:
    """Return (canonical_name, normalized_brand_tokens) with ISO 20275 legal forms stripped."""
    if not text:
        return "", []

    folded = _fold_unicode_ascii(str(text)).lower()

    # Preserve dotted acronym sequences such as "A.C.M.E." -> "acme" while letting
    # dotted legal suffixes like "S.A. de C.V." or "Sp. z o.o." normalize to word tokens.
    def _collapse_dotted_acronym(match: re.Match[str]) -> str:
        raw = match.group(0)
        collapsed = raw.replace(".", "")
        if collapsed in {"sa", "sl", "bv", "nv", "kk", "gk", "ag", "kg", "ab", "pt", "cv"}:
            return " ".join(part for part in raw.split(".") if part)
        return collapsed

    pre = _SINGLE_LETTER_DOTS_RE.sub(_collapse_dotted_acronym, folded)
    # Treat punctuation as space separators so "Pvt.Ltd." -> "pvt ltd" cleanly.
    cleaned = _PUNCT_RE.sub(" ", pre)
    cleaned = _SPACE_COLLAPSE_RE.sub(" ", cleaned).strip()
    if not cleaned:
        return "", []

    tokens = cleaned.split()

    # Iteratively peel multi-word or single legal-entity suffixes anywhere at the tail,
    # keeping at least 1 token if stripping everything would erase a legal-only stub name.
    changed = True
    while changed and tokens:
        changed = False
        joined = " ".join(tokens)
        for phrase in _ALL_LEGAL_PHRASES:
            phrase_tokens = phrase.split()
            k = len(phrase_tokens)
            if k <= len(tokens) and tokens[-k:] == phrase_tokens and len(tokens) > k:
                tokens = tokens[:-k]
                changed = True
                break
        if not changed and "&" in joined:
            # Handle compound forms like "gmbh & co kg" mid-tail where punctuation left "&"
            tokens = [t for t in tokens if t != "&"]
            if len(tokens) != len(joined.split()):
                changed = True

    # Strip any standalone remaining ISO legal tokens inside multi-token names when >1 token stays.
    legal_single_tokens = {p for p in _ALL_LEGAL_PHRASES if " " not in p and p != "co"}
    non_legal = [t for t in tokens if t not in legal_single_tokens]
    if non_legal:
        tokens = non_legal

    # Remove trailing generic qualifiers ("holdings", "group") only if core brand remains.
    while len(tokens) > 1 and tokens[-1] in CORPORATE_QUALIFIERS:
        tokens = tokens[:-1]

    # Collapse trailing "&" if leftover
    tokens = [t for t in tokens if t != "&"]
    return " ".join(tokens), tokens
