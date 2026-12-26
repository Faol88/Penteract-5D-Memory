"""Pluggable zero-dependency tokenizer abstraction for Fire context budgeting."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable


@runtime_checkable
class Tokenizer(Protocol):
    """Protocol for token counting and deterministic truncation in Fire."""

    @property
    def tokenizer_id(self) -> str:
        """Stable identifier logged in fire_retrieval_log."""
        ...

    def count_tokens(self, text: str) -> int:
        """Return the deterministic token count for the given text."""
        ...

    def truncate(self, text: str, max_tokens: int) -> str:
        """Truncate text so count_tokens(result) <= max(max_tokens, 0)."""
        ...


@dataclass(frozen=True, slots=True)
class WhitespaceTokenizer:
    """Exact deterministic whitespace-delimited tokenizer for Tier 1 reproducibility."""

    tokenizer_id: str = "whitespace-v1"

    def count_tokens(self, text: str) -> int:
        if not text:
            return 0
        return len(text.split())

    def truncate(self, text: str, max_tokens: int) -> str:
        if max_tokens <= 0 or not text:
            return ""
        tokens = text.split()
        if len(tokens) <= max_tokens:
            return text
        return " ".join(tokens[:max_tokens])


@dataclass(frozen=True, slots=True)
class CharApproxTokenizer:
    """Fast character-length approximation tokenizer (~4 characters per token)."""

    chars_per_token: int = 4
    tokenizer_id: str = "char4-v1"

    def __post_init__(self) -> None:
        if self.chars_per_token <= 0:
            raise ValueError("chars_per_token must be > 0")

    def count_tokens(self, text: str) -> int:
        if not text:
            return 0
        return (len(text) + self.chars_per_token - 1) // self.chars_per_token

    def truncate(self, text: str, max_tokens: int) -> str:
        if max_tokens <= 0 or not text:
            return ""
        max_chars = max_tokens * self.chars_per_token
        if len(text) <= max_chars:
            return text
        return text[:max_chars]
