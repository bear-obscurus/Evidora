import hashlib
import json
import logging
import time

from services._claim_speicher import ABLAUF_S, raeumt_abgelaufene
from services._static_cache import get_data_version

logger = logging.getLogger("evidora")

# In-memory cache: key -> (timestamp, data)
_cache: dict[str, tuple[float, dict]] = {}

# 30 Minuten minus Räumabstand — die Zusage der Datenschutzerklärung.
DEFAULT_TTL = ABLAUF_S


def _make_key(source: str, analysis: dict) -> str:
    """Create a deterministic cache key from source name and analysis.

    Includes the static-data version (bumped on every JSON hot-reload),
    so cached verdicts go stale automatically when curated source data
    is edited — prevents the "altes Verdict trotz JSON-Patch"-Race.
    """
    relevant = {
        "claim": analysis.get("claim", ""),
        "category": analysis.get("category", ""),
        "entities": sorted(analysis.get("entities", [])),
        "pubmed_queries": analysis.get("pubmed_queries", []),
        "_data_version": get_data_version(),
    }
    raw = f"{source}:{json.dumps(relevant, sort_keys=True)}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def get(source: str, analysis: dict, ttl: int = DEFAULT_TTL) -> dict | None:
    """Return cached result if available and not expired."""
    key = _make_key(source, analysis)
    entry = _cache.get(key)
    if entry is None:
        return None
    timestamp, data = entry
    if time.time() - timestamp > ttl:
        del _cache[key]
        return None
    logger.info(f"Cache hit: {source}")
    return data


def put(source: str, analysis: dict, data: dict) -> None:
    """Store result in cache."""
    key = _make_key(source, analysis)
    _cache[key] = (time.time(), data)


@raeumt_abgelaufene
def raeume() -> None:
    """Remove expired entries, even if nobody asks for them again.

    Until 2026-12-26 an entry was only dropped when the SAME key was read
    after its TTL. Every other result stayed until the next restart.
    """
    now = time.time()
    for key in [k for k, (ts, _) in _cache.items() if now - ts > DEFAULT_TTL]:
        del _cache[key]


def clear() -> None:
    """Clear all cached entries."""
    _cache.clear()


def stats() -> dict:
    """Return cache statistics."""
    now = time.time()
    valid = sum(1 for ts, _ in _cache.values() if now - ts < DEFAULT_TTL)
    return {"total": len(_cache), "valid": valid, "expired": len(_cache) - valid}
