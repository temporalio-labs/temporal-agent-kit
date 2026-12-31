"""Finding the ``@identity`` mentions in what agents write."""

from __future__ import annotations

import re

# Code is not prose: a decorator or a package name in it is not a mention.
_CODE = re.compile(r"```.*?(?:```|\Z)|~~~.*?(?:~~~|\Z)|(`+)(?!`).+?(?<!`)\1(?!`)", re.DOTALL)

# Not part of a longer word, address or path on either side: `a@b.com`, `@types/node` and
# `@workflow.defn` are not mentions, while "@reviewer." at the end of a sentence is.
_MENTION = re.compile(
    r"(?<![\w@./+-])@([A-Za-z0-9_]+(?:-+[A-Za-z0-9_]+)*)(?![\w@]|[./:-]+\w)", re.ASCII
)


def find_mentions(*texts: str) -> tuple[str, ...]:
    """The identities mentioned in ``texts``, once each ignoring case, in order."""
    found: dict[str, str] = {}
    for text in texts:
        for match in _MENTION.finditer(_CODE.sub(" ", text)):
            found.setdefault(match[1].casefold(), match[1])
    return tuple(found.values())
