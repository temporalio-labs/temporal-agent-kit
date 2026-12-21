"""Check a slugify module inside the sandbox where it was written."""

import runpy
import sys

_CASES = (
    ("Nightly Build #42", "nightly-build-42"),
    ("  Hello,   WORLD!  ", "hello-world"),
    ("release---notes_v2", "release-notes-v2"),
    ("?!", ""),
    ("", ""),
)


def check_slugify(module_path: str) -> None:
    try:
        slugify = runpy.run_path(module_path)["slugify"]
        for title, expected in _CASES:
            actual = slugify(title)
            if actual != expected:
                raise AssertionError(f"slugify({title!r}) returned {actual!r}, expected {expected!r}")
    except SystemExit as exc:
        raise RuntimeError("slugify.py exited before the tests finished") from exc


if __name__ == "__main__":
    check_slugify(sys.argv[1])
