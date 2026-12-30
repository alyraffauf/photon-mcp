"""Translate paired messages to Apple's UTF-16 formatting ranges."""

import re
from dataclasses import dataclass, field
from typing import TypedDict

lazy import emoji

from photon_mcp.errors import PhotonError
from photon_mcp.protocol import Object

_MARKS = frozendict(
    {
        "*": ("italic",),
        "_": ("italic",),
        "**": ("bold",),
        "__": ("bold",),
        "***": ("bold", "italic"),
        "___": ("bold", "italic"),
        "~~": ("strikethrough",),
    }
)
_TOKENS = re.compile(
    r"\\(?P<escape>[\\*_`~])|(?<!`)(`+)(?!`)[^\n]*?(?<!`)\2(?!`)|\*+|_+|~+"
)
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
_TAPBACKS = frozendict(
    {
        "❤": "LOVE",
        "❤️": "LOVE",
        "👍": "LIKE",
        "👎": "DISLIKE",
        "😂": "LAUGH",
        "‼": "EMPHASIZE",
        "‼️": "EMPHASIZE",
        "❓": "QUESTION",
    }
)


def reaction(symbol: str) -> Object:
    if native := _TAPBACKS.get(symbol):
        return {"kind": f"MESSAGE_REACTION_KIND_{native}"}
    if (
        len(symbol.encode()) > 64
        or emoji.EMOJI_DATA.get(symbol, {}).get("status")
        != emoji.STATUS["fully_qualified"]
    ):
        raise PhotonError("Tapback needs a single emoji")
    return {"kind": "MESSAGE_REACTION_KIND_EMOJI", "emoji": symbol}


class Span(TypedDict):
    type: str
    start: int
    length: int


def _pairs(line: str, tokens: list[re.Match[str]]) -> dict[int, int]:
    """Only erase paired markers. Escapes and inline code stay opaque."""
    pairs: dict[int, int] = {}
    stack: list[int] = []
    for index, token in enumerate(tokens):
        if token[0] not in _MARKS:
            continue
        left, right = token.span()
        before = line[left - 1] if left else " "
        after = line[right : right + 1] or " "
        if (
            stack
            and tokens[stack[-1]][0] == token[0]
            and not before.isspace()
            and not after.isalnum()
        ):
            opening = stack.pop()
            pairs[opening] = index
            pairs[index] = opening
        elif (
            not after.isspace()
            and not before.isalnum()
            and (before != "_" or (stack and tokens[stack[-1]].end() == left))
        ):
            stack.append(index)
    return pairs


@dataclass(slots=True)
class _Text:
    parts: list[str] = field(default_factory=list)
    styles: list[Span] = field(default_factory=list)
    units: int = 0

    def append(self, text: str) -> None:
        self.parts.append(text)
        self.units += len(text.encode("utf-16-le")) // 2

    def inline(self, line: str) -> None:
        tokens = list(_TOKENS.finditer(line))
        pairs = _pairs(line, tokens)
        offsets: dict[int, int] = {}
        end = 0
        for index, token in enumerate(tokens):
            self.append(line[end : token.start()])
            end = token.end()
            if index not in pairs:
                self.append(token["escape"] or token[0])
            else:
                offsets[index] = self.units
        self.append(line[end:])
        for index, start in offsets.items():
            if (close := pairs[index]) > index:
                length = offsets[close] - start
                self.styles.extend(
                    Span(type=style, start=start, length=length)
                    for style in _MARKS[tokens[index][0]]
                )


def format_text(source: str) -> tuple[str, list[Span]]:
    if not source.strip() or len(source.encode()) > 1 << 20:
        raise PhotonError("Expected nonempty text up to 1 MiB")
    text = _Text()
    fence = ""
    for line in source.splitlines(keepends=True):
        marker = _FENCE.match(line)
        if not fence and not marker:
            text.inline(line)
            continue
        text.append(line)
        if marker and not fence:
            fence = marker[1]
        elif (
            marker
            and marker[1].startswith(fence)
            and not line[marker.end() :].strip()
        ):
            fence = ""
    return "".join(text.parts), text.styles
