import pytest
from hypothesis import given, strategies as st

from photon_mcp.errors import PhotonError
from photon_mcp.formatting import format_text, reaction


def test_underscores_can_surround_another_style() -> None:
    assert format_text("_**x**_") == (
        "x",
        [
            {"type": "italic", "start": 0, "length": 1},
            {"type": "bold", "start": 0, "length": 1},
        ],
    )


def units(text: str) -> int:
    return sum(2 if ord(char) > 0xFFFF else 1 for char in text)


@given(
    st.lists(
        st.tuples(
            st.sampled_from(
                [
                    ("*", ("italic",)),
                    ("_", ("italic",)),
                    ("**", ("bold",)),
                    ("__", ("bold",)),
                    ("~~", ("strikethrough",)),
                    ("***", ("bold", "italic")),
                    ("___", ("bold", "italic")),
                ]
            ),
            st.text(alphabet="A0猫é\u0301😀👩🏻‍💻", min_size=1, max_size=12),
            st.sampled_from([" ", "\n", "\r\n", " | "]),
        ),
        min_size=1,
        max_size=8,
    )
)
def test_styles_target_visible_utf16_units(
    pieces: list[tuple[tuple[str, tuple[str, ...]], str, str]],
) -> None:
    source = plain = "😀 "
    expected = []
    for (mark, styles), body, separator in pieces:
        expected.extend((style, units(plain), units(body)) for style in styles)
        source += f"{mark}{body}{mark}{separator}"
        plain += body + separator
    rendered, spans = format_text(source)
    assert rendered == plain
    assert [
        (span["type"], span["start"], span["length"]) for span in spans
    ] == expected


def test_unmatched_marks_escapes_and_code_are_literal() -> None:
    source = r"*open name_with_underscores \*literal\* `**code**` ``_a_ `b` ``"
    expected = "*open name_with_underscores *literal* `**code**` ``_a_ `b` ``"
    assert format_text(source) == (expected, [])


@pytest.mark.parametrize(
    ("fence", "end"), [("````", "````"), ("~~~~", "~~~~"), ("~~~~", "~~~~~")]
)
def test_only_matching_fence_resumes_formatting(fence: str, end: str) -> None:
    block = f"  {fence}python\r\n{fence[:3]}\n{fence} note\n**🐈**\n{end}\n"
    assert format_text(block + "~~yes~~") == (
        block + "yes",
        [{"type": "strikethrough", "start": units(block), "length": 3}],
    )


def test_text_limit_counts_utf8_bytes() -> None:
    limit = "🐈" * (1 << 18)
    assert format_text(limit) == (limit, [])
    with pytest.raises(PhotonError):
        format_text(limit + "a")
    with pytest.raises(PhotonError):
        format_text(" \t\r\n")


@pytest.mark.parametrize(
    ("symbol", "kind"),
    [
        ("❤", "LOVE"),
        ("❤️", "LOVE"),
        ("👍", "LIKE"),
        ("👎", "DISLIKE"),
        ("😂", "LAUGH"),
        ("‼", "EMPHASIZE"),
        ("‼️", "EMPHASIZE"),
        ("❓", "QUESTION"),
    ],
)
def test_native_tapbacks(symbol: str, kind: str) -> None:
    assert reaction(symbol) == {"kind": f"MESSAGE_REACTION_KIND_{kind}"}


def test_custom_tapback_requires_one_qualified_emoji() -> None:
    assert reaction("👩🏻‍💻") == {
        "kind": "MESSAGE_REACTION_KIND_EMOJI",
        "emoji": "👩🏻‍💻",
    }
    for invalid in ("ok", "🐈🐈", "🏻", "🐈" * 17):
        with pytest.raises(PhotonError):
            reaction(invalid)
