"""Minimal, dependency-free COBOL copybook layout parser.

Turns elementary items of a fixed-width copybook into a field layout
(name, offset, length, type, scale, signed) that drives the PySpark parser.
Supported: PIC X(n), PIC 9(n), PIC S9(n)V9(m)/V99, USAGE DISPLAY (zoned),
FILLER, 88-levels (ignored), group items. COMP/COMP-3 are rejected explicitly
so an unsupported layout can never be silently mis-parsed.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

_ITEM = re.compile(r"^\s*(\d{2})\s+([A-Z0-9-]+)(?:\s+PIC(?:TURE)?\s+(\S+?))?(\s+COMP\S*)?\s*\.\s*$")


@dataclass(frozen=True)
class Field:
    name: str          # snake_case column name
    cobol_name: str
    offset: int        # 0-based byte offset
    length: int        # bytes in the record
    kind: str          # "alnum" | "unsigned" | "signed"
    digits: int        # total digits (numeric)
    scale: int         # implied decimal places (V)

    @property
    def is_numeric(self) -> bool:
        return self.kind != "alnum"


def _expand(pic: str) -> str:
    return re.sub(r"([X9])\((\d+)\)", lambda m: m.group(1) * int(m.group(2)), pic.upper())


def _strip_line(line: str) -> str:
    # fixed format: cols 1-6 sequence, col 7 indicator, cols 8-72 code
    if len(line) > 6 and line[6] in "*/":
        return ""
    return line[7:72] if len(line) > 7 else ""


def parse_copybook(path: str | Path, prefix: str = "") -> list[Field]:
    fields, offset = [], 0
    for raw in Path(path).read_text().splitlines():
        code = _strip_line(raw).rstrip()
        if not code.strip():
            continue
        if code.split()[0] == "88":
            continue  # condition names carry no storage
        m = _ITEM.match(code.upper())
        if not m:
            raise ValueError(f"Unsupported copybook line: {raw!r}")
        level, name, pic, usage = m.groups()
        if pic is None:
            continue  # group items carry no storage of their own
        if usage:
            raise NotImplementedError(f"{name}: {usage.strip()} not supported by this parser")
        p = _expand(pic)
        signed = p.startswith("S")
        body = p.lstrip("S")
        if set(body) <= {"X"}:
            kind, length, digits, scale = "alnum", len(body), 0, 0
        elif set(body) <= {"9", "V"} and body.count("V") <= 1:
            int_part, _, frac = body.partition("V")
            digits, scale = len(int_part) + len(frac), len(frac)
            kind, length = ("signed" if signed else "unsigned"), digits  # V and S occupy no byte
        else:
            raise NotImplementedError(f"{name}: PIC {pic} not supported")
        if name != "FILLER":
            col = (prefix + name).lower().replace("-", "_")
            fields.append(Field(col, name, offset, length, kind, digits, scale))
        offset += length
    return fields


def record_length(path: str | Path) -> int:
    """Total LRECL including FILLER."""
    total = 0
    for raw in Path(path).read_text().splitlines():
        code = _strip_line(raw).strip().upper()
        if not code or code.split()[0] == "88":
            continue
        m = _ITEM.match(code)
        if m and m.group(3):
            total += len(_expand(m.group(3)).replace("S", "").replace("V", ""))
    return total
