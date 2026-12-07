from common.db import _copy_escape


def test_copy_escape_handles_nulls_and_special_characters():
    assert _copy_escape(None) == r"\N"
    assert _copy_escape("a\tb") == r"a\tb"
    assert _copy_escape("line1\nline2") == r"line1\nline2"
    assert _copy_escape("back\\slash") == "back\\\\slash"
    assert _copy_escape(12) == "12"
