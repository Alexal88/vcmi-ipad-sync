"""Narrow, byte-preserving merge for VCMI campaign completion flags."""
import json
import re

from .model import ScopeError

CAMPAIGN_PATH = "config/persistentStorage.json"
MAX_DOCUMENT_BYTES = 4 * 1024 * 1024
MAX_CAMPAIGN_ID_BYTES = 1024
MAX_JSON_DEPTH = 128
_NUMBER = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")


class _Node:
    __slots__ = ("kind", "value", "start", "end", "members", "trailing_comma", "comma")

    def __init__(self, kind, value, start, end, members=None, trailing_comma=False, comma=None):
        self.kind, self.value, self.start, self.end = kind, value, start, end
        self.members = members or {}
        self.trailing_comma, self.comma = trailing_comma, comma


class _JsoncParser:
    """Small strict JSONC parser retaining source offsets for safe edits."""

    def __init__(self, source):
        self.source = source
        self.length = len(source)
        self.index = 0

    def fail(self):
        raise ScopeError("Malformed campaign configuration")

    def trivia(self):
        source = self.source
        while self.index < self.length:
            if source[self.index].isspace():
                self.index += 1
            elif source.startswith("//", self.index):
                end = source.find("\n", self.index + 2)
                self.index = self.length if end < 0 else end + 1
            elif source.startswith("/*", self.index):
                end = source.find("*/", self.index + 2)
                if end < 0:
                    self.fail()
                self.index = end + 2
            else:
                break

    def string(self):
        start = self.index
        self.index += 1
        escaped = False
        while self.index < self.length:
            char = self.source[self.index]
            if char == '"' and not escaped:
                self.index += 1
                try:
                    return json.loads(self.source[start:self.index]), start, self.index
                except (ValueError, json.JSONDecodeError):
                    self.fail()
            if char == "\\" and not escaped:
                escaped = True
            else:
                escaped = False
            if ord(char) < 0x20 and not escaped:
                self.fail()
            self.index += 1
        self.fail()

    def value(self, depth=0):
        if depth > MAX_JSON_DEPTH:
            self.fail()
        self.trivia()
        if self.index >= self.length:
            self.fail()
        start = self.index
        char = self.source[self.index]
        if char == "{":
            return self.object(depth)
        if char == "[":
            return self.array(depth)
        if char == '"':
            value, _, end = self.string()
            return _Node("string", value, start, end)
        for spelling, value, kind in (("true", True, "boolean"),
                                      ("false", False, "boolean"),
                                      ("null", None, "null")):
            if self.source.startswith(spelling, self.index):
                self.index += len(spelling)
                return _Node(kind, value, start, self.index)
        match = _NUMBER.match(self.source, self.index)
        if match:
            self.index = match.end()
            return _Node("number", None, start, self.index)
        self.fail()

    def object(self, depth=0):
        start = self.index
        self.index += 1
        members = {}
        self.trivia()
        if self.index < self.length and self.source[self.index] == "}":
            self.index += 1
            return _Node("object", None, start, self.index, members)
        trailing = False
        comma = None
        while True:
            self.trivia()
            if self.index >= self.length or self.source[self.index] != '"':
                self.fail()
            key, _, _ = self.string()
            if key in members:
                raise ScopeError("Duplicate key in campaign configuration")
            self.trivia()
            if self.index >= self.length or self.source[self.index] != ":":
                self.fail()
            self.index += 1
            member = self.value(depth=depth + 1)
            members[key] = member
            self.trivia()
            if self.index >= self.length:
                self.fail()
            char = self.source[self.index]
            if char == "}":
                self.index += 1
                return _Node("object", None, start, self.index, members, trailing, comma)
            if char != ",":
                self.fail()
            comma = self.index
            self.index += 1
            self.trivia()
            if self.index < self.length and self.source[self.index] == "}":
                self.index += 1
                return _Node("object", None, start, self.index, members, True, comma)
            trailing = False

    def array(self, depth=0):
        start = self.index
        self.index += 1
        values = []
        self.trivia()
        if self.index < self.length and self.source[self.index] == "]":
            self.index += 1
            return _Node("array", values, start, self.index)
        while True:
            values.append(self.value(depth=depth + 1))
            self.trivia()
            if self.index >= self.length:
                self.fail()
            char = self.source[self.index]
            if char == "]":
                self.index += 1
                return _Node("array", values, start, self.index)
            if char != ",":
                self.fail()
            self.index += 1
            self.trivia()
            if self.index < self.length and self.source[self.index] == "]":
                self.index += 1
                return _Node("array", values, start, self.index)

    def parse(self):
        root = self.value()
        self.trivia()
        if self.index != self.length or root.kind != "object":
            self.fail()
        return root


def _parse(data):
    if not isinstance(data, bytes) or len(data) > MAX_DOCUMENT_BYTES:
        raise ScopeError("Campaign configuration is missing or oversized")
    try:
        source = data.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise ScopeError("Campaign configuration is not valid UTF-8") from exc
    try:
        root = _JsoncParser(source).parse()
    except RecursionError as exc:
        raise ScopeError("Campaign configuration nesting is too deep") from exc
    progress = root.members.get("completedCampaigns")
    if progress is None:
        return source, root, {}
    if progress.kind != "object":
        raise ScopeError("completedCampaigns must be an object")
    flags = {}
    for campaign_id, node in progress.members.items():
        try:
            valid_id = bool(campaign_id) and len(campaign_id.encode("utf-8", errors="strict")) <= MAX_CAMPAIGN_ID_BYTES
        except UnicodeEncodeError:
            valid_id = False
        if not valid_id or node.kind != "boolean":
            raise ScopeError("completedCampaigns contains an invalid flag")
        if node.value is True:
            flags[campaign_id] = True
    return source, root, flags


def completion_flags(data):
    """Return true completion keys after validating the complete JSONC document."""
    return _parse(data)[2]


def _insert_members(source, node, additions):
    encoded = [(json.dumps(key, ensure_ascii=True) + ": true") for key in additions]
    if not encoded:
        return source
    return _insert_raw_members(source, node, encoded)


def _insert_raw_members(source, node, encoded):
    if not node.members:
        insertion = ", ".join(encoded)
        return source[:node.start + 1] + insertion + source[node.start + 1:]
    if node.trailing_comma:
        pos = node.comma + 1
        insertion = " " + ", ".join(encoded) + ","
        return source[:pos] + insertion + source[pos:]
    last = max(node.members.values(), key=lambda item: item.end)
    insertion = ", " + ", ".join(encoded)
    return source[:last.end] + insertion + source[last.end:]


def add_completion_flags(data, flags):
    """Add missing true flags while preserving all existing bytes outside the insertion."""
    if (not isinstance(flags, (set, frozenset, list, tuple))
            or any(not isinstance(key, str) or not key or len(key.encode("utf-8")) > MAX_CAMPAIGN_ID_BYTES
                   for key in flags)):
        raise ScopeError("Campaign completion set is malformed")
    flags = set(flags)
    source, root, present = _parse(data)
    progress = root.members.get("completedCampaigns")
    if progress is not None:
        replacements = sorted(
            (node.start, node.end) for key, node in progress.members.items()
            if key in flags and node.kind == "boolean" and node.value is False
        )
        for start, end in reversed(replacements):
            source = source[:start] + "true" + source[end:]
        if replacements:
            data = source.encode("utf-8")
            source, root, present = _parse(data)
            progress = root.members["completedCampaigns"]
    additions = sorted(flags - set(present))
    if not additions:
        return data
    if progress is None:
        nested = "{ " + ", ".join(json.dumps(key, ensure_ascii=True) + ": true"
                                  for key in additions) + " }"
        source = _insert_raw_members(source, root, ['"completedCampaigns": ' + nested])
    else:
        progress_additions = sorted(set(additions) - set(progress.members))
        source = _insert_members(source, progress, progress_additions)
    result = source.encode("utf-8")
    # Reparse edits before they can reach the journaled writer.
    actual = completion_flags(result)
    if not set(flags).issubset(actual):
        raise ScopeError("Campaign completion edit failed validation")
    return result
