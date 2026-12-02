"""Decode the usage subset of Antigravity's SQLite/protobuf conversation store.

Field numbers follow Chromeria's antigravityUsageReader.ts. Never persist a
generation payload: unrecognized fields can contain the entire model context.
"""

import hashlib
import re
from collections import defaultdict

# Offline names from Chromeria. Native names take precedence.
MODEL_IDS = {
    246: "gemini-2.5-pro", 312: "gemini-2.5-flash",
    313: "gemini-2.5-flash-thinking", 329: "gemini-2.5-flash-thinking",
    330: "gemini-2.5-flash-lite", 281: "claude-sonnet-4",
    282: "claude-sonnet-4", 290: "claude-opus-4",
    291: "claude-opus-4", 333: "claude-sonnet-4-5",
    334: "claude-sonnet-4-5", 340: "claude-haiku-4-5",
    341: "claude-haiku-4-5", 342: "gpt-oss-120b-medium",
    1026: "claude-opus-4-6", 1035: "claude-sonnet-4-6",
    1016: "gemini-3.1-pro", 1036: "gemini-3.1-pro",
    1037: "gemini-3.1-pro", 1018: "gemini-3-flash-preview",
    1084: "gemini-3-flash-preview", 1047: "gemini-3-flash-preview",
    1020: "gemini-3.5-flash-medium", 1021: "gemini-3.1-flash-image",
    1050: "gemini-3.1-flash-lite", 1071: "gemini-3.6-flash-high",
    1072: "gemini-3.6-flash-medium", 1073: "gemini-3.6-flash-low",
    1132: "gemini-3.5-flash-high", 1133: "gemini-3.5-flash-high",
    1187: "gemini-3.5-flash-extra-low", 1196: "gemini-3.6-flash",
    1266: "gemini-3.6-flash", 1298: "gemini-3.7-flash-high",
    1299: "gemini-3.7-flash-medium", 1300: "gemini-3.7-flash-low",
    1301: "gemini-3.7-flash-tiered", 1318: "gemini-3.8-flash-high",
    1319: "gemini-3.8-flash-medium", 1320: "gemini-3.8-flash-low",
    1322: "gemini-3.8-flash-tiered", 1402: "claude-opus-5-5",
    1417: "gemini-4-argon", 1418: "gemini-4-argon",
    1419: "gemini-4-argon", 1427: "gemini-4-carbon",
    1437: "gemini-4-carbon", 1525: "gemini-4-hydrogen",
    1526: "gemini-4-hydrogen", 1527: "gemini-4-hydrogen",
    1532: "gemini-4-neon", 1533: "gemini-4-neon",
    1537: "gemini-pro-orchestrator-neon", 1667: "gemini-pro-orchestrator",
    1669: "gemini-4-hydrogen-orchestrator",
}
MAX_INTEGER = 2**63 - 1
SEMANTICS = "antigravity:input_excludes_cache,output_includes_reasoning"


def fields(blob):
    if not isinstance(blob, (bytes, memoryview)):
        raise ValueError("invalid blob")
    data = memoryview(blob)
    pos = 0

    def varint():
        nonlocal pos
        value = 0
        for shift in range(0, 70, 7):
            if pos == len(data):
                break
            byte = data[pos]
            pos += 1
            if shift == 63 and byte > 1:
                break
            value |= (byte & 127) << shift
            if byte < 128:
                return value
        raise ValueError("invalid varint")

    result = defaultdict(list)
    while pos < len(data):
        tag, wire = divmod(varint(), 8)
        if not 0 < tag < 2**29:
            raise ValueError("invalid field")
        if wire == 0:
            result[tag].append(varint())
            continue
        if wire not in (1, 2, 5):
            raise ValueError("invalid wire type")
        length = varint() if wire == 2 else 8 if wire == 1 else 4
        if length > len(data) - pos:
            raise ValueError("truncated field")
        if wire == 2:
            result[tag].append(data[pos:pos + length])
        pos += length
    return result


def first(message, tag, default):
    values = message.get(tag)
    if not values:
        return default
    value = values[0]
    if type(value) is not type(default):
        raise ValueError("invalid field type")
    return value


def nested(message, tag):
    return fields(first(message, tag, memoryview(b"")))


def number(message, tag):
    value = first(message, tag, 0)
    if value > MAX_INTEGER:
        raise ValueError("counter exceeds ledger range")
    return value


def string(message, tag):
    return bytes(first(message, tag, memoryview(b""))).decode().strip()


def timestamp(message):
    seconds = number(message, 1)
    nanos = number(message, 2)
    if nanos >= 10**9 or seconds > 253402300799:
        raise ValueError("invalid timestamp")
    return seconds + nanos / 1e9 if seconds else None


def model_name(value):
    name = re.sub(r"\s*\(([^()]*)\)$", r"-\1", value.strip().lower())
    name = re.sub(r"\s+", "-", name)
    name = re.sub(r"^claude-(\d+(?:\.\d+)?)-(sonnet|opus|haiku)", r"claude-\2-\1", name)
    if name.startswith("claude-"):
        name = name.replace(".", "-")
    # Keep model identifiers, never a free-text label or an opaque model enum.
    if re.fullmatch(r"(?:gemini|claude|gpt)-[a-z0-9._-]{1,100}", name):
        return name
    return None


class UnknownRecord(ValueError):
    """The metadata envelope has none of the recognized field numbers."""


def concrete(name):
    return name is not None and not re.fullmatch(r"gemini-3-flash-(?:agent(?:-[ab])?|[ab])", name) and re.match(r"^(gemini-\d|claude-(sonnet|opus|haiku)-\d|gpt-)", name)


def decode(blob, step):
    root = fields(blob)
    if not step and 1 not in root:
        raise ValueError("missing generation metadata")
    data = root if step else nested(root, 1)
    known = (1, 8, 9, 24, 28) if step else (3, 4, 9, 17, 19, 21)
    if not any(tag in data for tag in known):
        raise UnknownRecord()
    model = nested(data, 24) if step else data
    names = [model_name(string(model, tag)) for tag in ((12, 8) if step else (19, 21))]
    name = next((n for n in names if concrete(n)),
                next(filter(None, names), None))
    primary = nested(data, 9 if step else 4)
    model_id = number(model, 1 if step else 3) or number(primary, 1)
    ts = (timestamp(nested(data, 8)) or timestamp(nested(data, 1)) if step
          else timestamp(nested(nested(data, 9), 4)))
    usages = [primary] + [nested(fields(retry), 2) for retry in data.get(28 if step else 17, ())]
    records = []
    for slot, usage in enumerate(usages):
        reasoning = number(usage, 9)
        output = max(number(usage, 3), reasoning + number(usage, 10))
        buckets = [number(usage, 2), number(usage, 5), number(usage, 4), output, reasoning]
        if sum(buckets[:4]) > MAX_INTEGER:
            raise ValueError("usage exceeds ledger range")
        if not any(buckets):
            continue
        # Alias fields have distinct namespaces. Hash opaque native IDs so an
        # unexpectedly descriptive ID can never disclose transcript contents.
        keys = [f"{tag}:{hashlib.sha256(identity.encode()).hexdigest()}"
                for tag in (11, 12, 7) if (identity := string(usage, tag))]
        observed_id = number(usage, 1) or model_id
        records.append(dict(slot=slot, keys=keys, counts=buckets, ts=ts, model_id=observed_id,
                            model=name if observed_id == model_id else None))
    return model_id, name, records


def read_database(native, bad, rejected):
    tables = {r[0] for r in native.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not tables.intersection(("steps", "gen_metadata")):
        if "conversation_summaries" in tables:
            return None
        bad(None, "unsupported_schema")
        return None
    data = {"names": [], "usage": [], "started": None}
    if "trajectory_metadata_blob" in tables:
        for blob, in native.execute("SELECT data FROM trajectory_metadata_blob"):
            try:
                data["started"] = timestamp(nested(fields(blob), 2))
            except ValueError:
                bad(None, "schema_error")
            if data["started"] is not None:
                break
    generation_models = {}
    for table, column in (("gen_metadata", "data"), ("steps", "metadata")):
        if table not in tables:
            continue
        for idx, blob in native.execute(f"SELECT idx,{column} FROM {table} ORDER BY idx"):
            if table == "steps" and blob is None:
                continue  # Non-generation steps need not have usage.
            if type(idx) is not int or idx < 0:
                bad(None, "missing_id")
                continue
            try:
                model_id, name, rows = decode(blob, table == "steps")
            except UnknownRecord:
                rejected.add((table, idx))
                bad(idx, "unknown_record")
                continue
            except ValueError:
                rejected.add((table, idx))
                bad(idx, "malformed_usage")
                continue
            if model_id and concrete(name):
                data["names"].append((model_id, name))
            if table == "gen_metadata" and name:
                generation_models[idx] = model_id, name
            for row in rows:
                if table == "steps" and not row["model"] and idx in generation_models:
                    generation_id, generation_name = generation_models[idx]
                    if not row["model_id"] or generation_id == row["model_id"]:
                        row["model"] = generation_name
                row.update(table=table, idx=idx)
                data["usage"].append(row)
    return data


def grouped(candidates):
    """Union all native aliases, including a late row bridging two earlier IDs."""
    parents = list(range(len(candidates)))
    owners = {}

    def root(i):
        while parents[i] != i:
            parents[i] = parents[parents[i]]
            i = parents[i]
        return i

    for i, row in enumerate(candidates):
        for key in row["keys"] or [row["locator"]]:
            other = owners.setdefault(key, i)
            parents[root(other)] = root(i)
    groups = defaultdict(list)
    for i, row in enumerate(candidates):
        groups[root(i)].append(row)
    return groups.values()
