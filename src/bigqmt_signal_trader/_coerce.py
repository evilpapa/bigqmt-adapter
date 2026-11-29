"""Canonical low-level coercion and attribute-lookup primitives.

Layer-0 leaf module with zero internal dependencies. Only merges helpers with
identical semantics; specialized coercions (e.g. strict float parsing with
"none"/"null" sentinels in vk_common) stay with their domain owner.
"""

import os


TRUTHY_STRINGS = ("1", "true", "yes", "y", "on")


def parse_bool(value, default=False):
    """Parse a boolean-like config/flag value; None or '' returns ``default``."""
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in TRUTHY_STRINGS


def env_bool(name, default=False):
    """Read an environment variable as a boolean using :func:`parse_bool`."""
    return parse_bool(os.environ.get(name), default=default)


def safe_float_or_none(value):
    """Convert ``value`` to float, returning ``None`` on None or conversion errors."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def as_list(value):
    """Normalize None -> [], str -> [str], other iterables -> list(value)."""
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    return list(value)


def as_row_list(value):
    """Normalize RPC row payloads (None / dict-of-rows / sequence / single row) to a list."""
    if value is None:
        return []
    if isinstance(value, dict):
        return list(value.values())
    if isinstance(value, list):
        return value
    if isinstance(value, (tuple, set)):
        return list(value)
    return [value]


def decode_text(value):
    """Decode UTF-8 bytes or stringify any other value."""
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def read_attr(obj, names, default=None):
    """Return the first non-None field from ``names`` on a dict or object."""
    for name in names:
        if isinstance(obj, dict):
            if name in obj and obj[name] is not None:
                return obj[name]
        else:
            value = getattr(obj, name, None)
            if value is not None:
                return value
    return default
