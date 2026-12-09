from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class ToolFetch:
    name: str
    body: str
    args: list[str]
