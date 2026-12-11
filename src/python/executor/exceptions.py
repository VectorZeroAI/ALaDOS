"""
This is where exceptions of the executor are stored.
"""

from collections.abc import Sequence
from typing import final, override


@final
class ParadoxDetected(Exception):
    def __init__(self, paradox_description: str, items: Sequence[str | int]):
        super().__init__()
        self.paradox: str = paradox_description
        self.items: Sequence[str | int] = items


@final
class ContextLimitExceededError(Exception):
    def __init__(self, payload: str):
        super().__init__()
        self.payload = payload
        self.len_payload = len(payload)


@final
class ConcurrencyError(Exception):
    def __init__(self, new_item_content: str) -> None:
        super().__init__()
        self.item_content = new_item_content

    @override
    def __str__(self) -> str:
        return f"The item was changed after the context generation state, wich means the edit is not directly applicable to the item. Please review the edit compared to the new contents of the item to determine if its still applicable, and in what form. New item contents: {self.item_content}"
