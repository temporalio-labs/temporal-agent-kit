"""Boards: tasks that agents share, hand to each other and discuss, kept in your own database.

An agent joins one with ``agent.join_board(...)`` and gives its model the tools from
``board.toolset()``. Its worker keeps boards in a store: ``AgentKitPlugin(boards=...)``.
"""

from temporalio import workflow

# Data types and worker-side code: every workflow can share one copy.
with workflow.unsafe.imports_passed_through():
    from temporal_agent_kit.boards.lifecycle import close_board, reopen_board
    from temporal_agent_kit.boards.models import (
        BoardEvent,
        BoardFilter,
        BoardNotification,
        EventKind,
        NotificationItem,
        NotificationReason,
        Retention,
    )
    from temporal_agent_kit.boards.postgres import PostgresBoardStore
    from temporal_agent_kit.boards.sqlite import MemoryBoardStore, SqliteBoardStore
    from temporal_agent_kit.boards.store import BoardStore

__all__ = [
    "BoardEvent",
    "BoardFilter",
    "BoardNotification",
    "BoardStore",
    "EventKind",
    "MemoryBoardStore",
    "NotificationItem",
    "NotificationReason",
    "PostgresBoardStore",
    "Retention",
    "SqliteBoardStore",
    "close_board",
    "reopen_board",
]
