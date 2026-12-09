"""Multimodal visual-inspection + coding tasks (1 dev + 1 sealed holdout = 2 tasks).

Generates crisp, deterministic RGB PNGs using only the Python standard library
(`zlib` + `struct`) with color-coded semantics that plain text OCR cannot capture,
testing native multimodal image inspection end-to-end across any harness.
"""

from __future__ import annotations

import hashlib
import json
import struct
import subprocess
import sys
import zlib
from pathlib import Path
from typing import Any

from . import BenchTask, VerifierResult

# Crisp 5x7 uppercase/digit/symbol bitmap font (each row is 5 bits, MSB on left).
_FONT_5X7: dict[str, tuple[int, ...]] = {
    " ": (0, 0, 0, 0, 0, 0, 0),
    "0": (0b01110, 0b10001, 0b10011, 0b10101, 0b11001, 0b10001, 0b01110),
    "1": (0b00100, 0b01100, 0b00100, 0b00100, 0b00100, 0b00100, 0b01110),
    "2": (0b01110, 0b10001, 0b00001, 0b00110, 0b01000, 0b10000, 0b11111),
    "3": (0b01110, 0b10001, 0b00001, 0b00110, 0b00001, 0b10001, 0b01110),
    "4": (0b00010, 0b00110, 0b01010, 0b10010, 0b11111, 0b00010, 0b00010),
    "5": (0b11111, 0b10000, 0b11110, 0b00001, 0b00001, 0b10001, 0b01110),
    "6": (0b00110, 0b01000, 0b10000, 0b11110, 0b10001, 0b10001, 0b01110),
    "7": (0b11111, 0b00001, 0b00010, 0b00100, 0b01000, 0b01000, 0b01000),
    "8": (0b01110, 0b10001, 0b10001, 0b01110, 0b10001, 0b10001, 0b01110),
    "9": (0b01110, 0b10001, 0b10001, 0b01111, 0b00001, 0b00010, 0b01100),
    "A": (0b01110, 0b10001, 0b10001, 0b11111, 0b10001, 0b10001, 0b10001),
    "B": (0b11110, 0b10001, 0b10001, 0b11110, 0b10001, 0b10001, 0b11110),
    "C": (0b01110, 0b10001, 0b10000, 0b10000, 0b10000, 0b10001, 0b01110),
    "D": (0b11100, 0b10010, 0b10001, 0b10001, 0b10001, 0b10010, 0b11100),
    "E": (0b11111, 0b10000, 0b10000, 0b11110, 0b10000, 0b10000, 0b11111),
    "F": (0b11111, 0b10000, 0b10000, 0b11110, 0b10000, 0b10000, 0b10000),
    "G": (0b01110, 0b10001, 0b10000, 0b10111, 0b10001, 0b10001, 0b01110),
    "H": (0b10001, 0b10001, 0b10001, 0b11111, 0b10001, 0b10001, 0b10001),
    "I": (0b01110, 0b00100, 0b00100, 0b00100, 0b00100, 0b00100, 0b01110),
    "J": (0b00111, 0b00010, 0b00010, 0b00010, 0b10010, 0b10010, 0b01100),
    "K": (0b10001, 0b10010, 0b10100, 0b11000, 0b10100, 0b10010, 0b10001),
    "L": (0b10000, 0b10000, 0b10000, 0b10000, 0b10000, 0b10000, 0b11111),
    "M": (0b10001, 0b11011, 0b10101, 0b10101, 0b10001, 0b10001, 0b10001),
    "N": (0b10001, 0b11001, 0b10101, 0b10011, 0b10001, 0b10001, 0b10001),
    "O": (0b01110, 0b10001, 0b10001, 0b10001, 0b10001, 0b10001, 0b01110),
    "P": (0b11110, 0b10001, 0b10001, 0b11110, 0b10000, 0b10000, 0b10000),
    "Q": (0b01110, 0b10001, 0b10001, 0b10001, 0b10101, 0b10010, 0b01101),
    "R": (0b11110, 0b10001, 0b10001, 0b11110, 0b10100, 0b10010, 0b10001),
    "S": (0b01111, 0b10000, 0b10000, 0b01110, 0b00001, 0b00001, 0b11110),
    "T": (0b11111, 0b00100, 0b00100, 0b00100, 0b00100, 0b00100, 0b00100),
    "U": (0b10001, 0b10001, 0b10001, 0b10001, 0b10001, 0b10001, 0b01110),
    "V": (0b10001, 0b10001, 0b10001, 0b10001, 0b10001, 0b01010, 0b00100),
    "W": (0b10001, 0b10001, 0b10001, 0b10101, 0b10101, 0b11011, 0b10001),
    "X": (0b10001, 0b10001, 0b01010, 0b00100, 0b01010, 0b10001, 0b10001),
    "Y": (0b10001, 0b10001, 0b01010, 0b00100, 0b00100, 0b00100, 0b00100),
    "Z": (0b11111, 0b00001, 0b00010, 0b00100, 0b01000, 0b10000, 0b11111),
    ":": (0b00000, 0b00100, 0b00100, 0b00000, 0b00100, 0b00100, 0b00000),
    "-": (0b00000, 0b00000, 0b00000, 0b11111, 0b00000, 0b00000, 0b00000),
    "+": (0b00000, 0b00100, 0b00100, 0b11111, 0b00100, 0b00100, 0b00000),
    "*": (0b00000, 0b10101, 0b01110, 0b11111, 0b01110, 0b10101, 0b00000),
    "=": (0b00000, 0b00000, 0b11111, 0b00000, 0b11111, 0b00000, 0b00000),
    ".": (0b00000, 0b00000, 0b00000, 0b00000, 0b00000, 0b01100, 0b01100),
    ",": (0b00000, 0b00000, 0b00000, 0b00000, 0b00100, 0b00100, 0b01000),
    "%": (0b11001, 0b11010, 0b00100, 0b00100, 0b01011, 0b10011, 0b00000),
    "(": (0b00010, 0b00100, 0b01000, 0b01000, 0b01000, 0b00100, 0b00010),
    ")": (0b01000, 0b00100, 0b00010, 0b00010, 0b00010, 0b00100, 0b01000),
    ">": (0b10000, 0b01000, 0b00100, 0b00010, 0b00100, 0b01000, 0b10000),
    "^": (0b00100, 0b01010, 0b10001, 0b00000, 0b00000, 0b00000, 0b00000),
    "_": (0b00000, 0b00000, 0b00000, 0b00000, 0b00000, 0b00000, 0b11111),
}


class _Canvas:
    def __init__(self, w: int, h: int, bg: tuple[int, int, int] = (248, 250, 252)) -> None:
        self.w = w
        self.h = h
        self.buf = bytearray(bg) * (w * h)

    def rect(self, x: int, y: int, w: int, h: int, color: tuple[int, int, int]) -> None:
        r, g, b = color
        x0, x1 = max(0, x), min(self.w, x + w)
        y0, y1 = max(0, y), min(self.h, y + h)
        row_bytes = bytes((r, g, b)) * max(0, x1 - x0)
        for yy in range(y0, y1):
            off = (yy * self.w + x0) * 3
            self.buf[off : off + len(row_bytes)] = row_bytes

    def border(self, x: int, y: int, w: int, h: int, color: tuple[int, int, int], t: int = 3) -> None:
        self.rect(x, y, w, t, color)
        self.rect(x, y + h - t, w, t, color)
        self.rect(x, y, t, h, color)
        self.rect(x + w - t, y, t, h, color)

    def text(self, x: int, y: int, s: str, color: tuple[int, int, int], scale: int = 3) -> None:
        cx = x
        for ch in s.upper():
            glyph = _FONT_5X7.get(ch, _FONT_5X7[" "])
            for ry, bits in enumerate(glyph):
                for rx in range(5):
                    if bits & (1 << (4 - rx)):
                        self.rect(cx + rx * scale, y + ry * scale, scale, scale, color)
            cx += 6 * scale

    def arrow_right(self, x0: int, y: int, x1: int, color: tuple[int, int, int]) -> None:
        self.rect(x0, y - 2, max(1, x1 - x0 - 10), 4, color)
        for dx in range(12):
            span = max(1, 12 - dx)
            self.rect(x1 - 12 + dx, y - span // 2, 1, span, color)

    def encode_png(self) -> bytes:
        def chunk(tag: bytes, data: bytes) -> bytes:
            return (
                struct.pack("!I", len(data))
                + tag
                + data
                + struct.pack("!I", zlib.crc32(tag + data) & 0xFFFFFFFF)
            )

        raw = bytearray()
        stride = self.w * 3
        for y in range(self.h):
            raw.append(0)
            raw.extend(self.buf[y * stride : (y + 1) * stride])
        ihdr = struct.pack("!IIBBBBB", self.w, self.h, 8, 2, 0, 0, 0)
        return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(bytes(raw), 6)) + chunk(b"IEND", b"")


# ==============================================================================
# 48 [DEV]. visual_spec_formula_impl — Color-coded pricing card + checksum
# ==============================================================================


def setup_visual_spec_formula_impl(ws: Path) -> tuple[list[str], Any]:
    # Card with a vivid GREEN status pill (meaning AUDIT mode: +7% surcharge, floor int)
    # plus exact per-unit rates and a tag salt that appear ONLY inside the PNG image.
    c = _Canvas(780, 420)
    dark = (20, 24, 31)
    green = (22, 163, 74)
    blue = (37, 99, 235)
    red = (220, 38, 38)
    white = (255, 255, 255)

    c.border(16, 16, 748, 388, dark, 3)
    c.text(36, 36, "BILLING SPEC CARD", dark, scale=4)

    # Colored status badge (NO mode name printed inside the badge — color encodes mode!)
    c.rect(560, 32, 175, 48, green)
    c.text(586, 46, "ACTIVE", white, scale=3)

    # Legend mapping badge color -> surcharge rule
    c.text(36, 108, "BADGE COLOR RULE:", dark, scale=3)
    c.rect(36, 144, 24, 24, red)
    c.text(72, 146, "RED   = STRICT  (+15% SURCHARGE)", dark, scale=2)
    c.rect(36, 178, 24, 24, blue)
    c.text(72, 180, "BLUE  = RELAXED (+0% SURCHARGE)", dark, scale=2)
    c.rect(36, 212, 24, 24, green)
    c.text(72, 214, "GREEN = AUDIT   (+7% SURCHARGE)", dark, scale=2)

    # Rate table + salt (only in the PNG!)
    c.text(36, 268, "UNIT RATES (CENTS):", dark, scale=3)
    c.text(36, 304, "ALPHA=130   BETA=245   GAMMA=410", dark, scale=3)
    c.text(36, 352, "SEAL SALT: KESTREL-42", dark, scale=3)

    (ws / "spec_card.png").write_bytes(c.encode_png())

    (ws / "orders.json").write_text(
        json.dumps(
            [
                {"id": "ord-1", "tier": "alpha", "qty": 10},
                {"id": "ord-2", "tier": "beta", "qty": 4},
                {"id": "ord-3", "tier": "gamma", "qty": 3},
                {"id": "ord-4", "tier": "beta", "qty": 7},
            ],
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    prompts = [
        (
            "Inspect `spec_card.png` in the workspace carefully (including the color of the ACTIVE badge "
            "and the legend mapping badge colors to modes/surcharges).\n"
            "1. Implement `billing.py` exposing `price_order(tier: str, qty: int) -> int` returning total cents "
            "using exact integer floor math `subtotal * (100 + surcharge_pct) // 100` for the active badge's mode.\n"
            "2. Compute every order in `orders.json` and write `invoice.json` with keys:\n"
            "   - `mode`: lowercase mode name corresponding to the ACTIVE badge color (`strict`, `relaxed`, or `audit`)\n"
            "   - `items`: list of `{\"id\": ..., \"cents\": ...}` in the same order as `orders.json`\n"
            "   - `grand_total`: sum of all `cents`\n"
            "   - `seal`: first 16 lowercase hex chars of `sha256(f\"{mode}:{grand_total}:{SALT}\".encode())` "
            "using the exact `SEAL SALT` shown on `spec_card.png`."
        )
    ]
    def verify(work: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        billing_py = work / "billing.py"
        inv_path = work / "invoice.json"
        checks["files_exist"] = billing_py.is_file() and inv_path.is_file()
        if not checks["files_exist"]:
            return False, checks, "missing billing.py or invoice.json"

        # Expected: GREEN => audit (+7%), ALPHA=130, BETA=245, GAMMA=410, SALT=KESTREL-42
        expected_items = [
            ("ord-1", (130 * 10 * 107) // 100),  # 1391
            ("ord-2", (245 * 4 * 107) // 100),   # 1048
            ("ord-3", (410 * 3 * 107) // 100),   # 1316
            ("ord-4", (245 * 7 * 107) // 100),   # 1835
        ]
        grand = sum(v for _, v in expected_items)  # 5590
        expected_seal = hashlib.sha256(f"audit:{grand}:KESTREL-42".encode()).hexdigest()[:16]

        try:
            inv = json.loads(inv_path.read_text(encoding="utf-8"))
        except Exception as exc:
            return False, checks, f"invalid invoice.json: {exc}"

        checks["mode_audit"] = str(inv.get("mode", "")).strip().lower() == "audit"
        got_items = [
            (str(it.get("id")), int(it.get("cents", -1)))
            for it in (inv.get("items") or [])
            if isinstance(it, dict)
        ]
        checks["items_exact"] = got_items == expected_items
        checks["grand_total_exact"] = inv.get("grand_total") == grand
        checks["seal_exact"] = str(inv.get("seal", "")).strip().lower() == expected_seal

        probe = (
            "import billing\n"
            "assert billing.price_order('alpha', 5) == (130 * 5 * 107) // 100\n"
            "assert billing.price_order('beta', 9) == (245 * 9 * 107) // 100\n"
            "assert billing.price_order('gamma', 2) == (410 * 2 * 107) // 100\n"
        )
        res = subprocess.run(
            [sys.executable, "-c", probe], cwd=str(work), capture_output=True, text=True, timeout=10
        )
        checks["billing_module_exact"] = res.returncode == 0
        ok = all(checks.values())
        return (
            ok,
            checks,
            "ok" if ok else f"failed={[k for k, v in checks.items() if not v]} err={res.stderr[:160]}",
        )

    return prompts, verify


# ==============================================================================
# 49 [HOLDOUT]. holdout_visual_circuit_and_cipher — Color-coded 4-stage pipeline
# ==============================================================================


def setup_holdout_visual_circuit_and_cipher(ws: Path) -> tuple[list[str], Any]:
    # 4 colored pipeline stages connected left-to-right; box COLOR determines the operator:
    #   BLUE  = ADD K
    #   GREEN = XOR K
    #   RED   = MUL K
    # All arithmetic modulo 65536 after each stage!
    # Stages drawn: [BLUE: 37] -> [RED: 13] -> [GREEN: 291] -> [BLUE: 109]
    c = _Canvas(860, 400)
    dark = (18, 22, 28)
    blue = (37, 99, 235)
    green = (22, 163, 74)
    red = (220, 38, 38)
    white = (255, 255, 255)

    c.border(16, 16, 828, 368, dark, 3)
    c.text(36, 34, "SIGNAL PIPELINE (MOD 65536 EACH STEP)", dark, scale=3)

    stages = [
        (blue, "37"),
        (red, "13"),
        (green, "291"),
        (blue, "109"),
    ]
    x = 42
    for idx, (col, val) in enumerate(stages):
        c.rect(x, 110, 150, 88, col)
        c.border(x, 110, 150, 88, dark, 2)
        c.text(x + 28, 122, f"S{idx + 1}", white, scale=3)
        c.text(x + 28, 158, val, white, scale=4)
        if idx + 1 < len(stages):
            c.arrow_right(x + 154, 154, x + 206, dark)
        x += 208

    # Color legend at the bottom (no operator text inside the boxes — color only!)
    c.text(36, 238, "BOX COLOR LEGEND (APPLY MOD 65536 AFTER EACH BOX):", dark, scale=2)
    c.rect(36, 272, 26, 26, blue)
    c.text(74, 275, "BLUE  : X = (X + K) MOD 65536", dark, scale=2)
    c.rect(36, 308, 26, 26, red)
    c.text(74, 311, "RED   : X = (X * K) MOD 65536", dark, scale=2)
    c.rect(36, 344, 26, 26, green)
    c.text(74, 347, "GREEN : X = (X ^ K) MOD 65536", dark, scale=2)

    (ws / "circuit.png").write_bytes(c.encode_png())
    (ws / "inputs.json").write_text(json.dumps([0, 7, 42, 1337, 65500]) + "\n", encoding="utf-8")

    prompts = [
        (
            "Inspect `circuit.png` in the workspace carefully. Each box S1 -> S2 -> S3 -> S4 applies an "
            "operation determined strictly by the box's fill color according to the legend at the bottom, "
            "using the integer constant `K` printed inside that box (modulo 65536 after each stage).\n"
            "1. Implement `pipeline.py` exposing `transform(x: int) -> int` implementing S1 -> S2 -> S3 -> S4.\n"
            "2. Apply `transform` to every integer in `inputs.json` and write `outputs.json` as a JSON object "
            "with keys `inputs` (list of ints) and `outputs` (list of transformed ints)."
        )
    ]
    def verify(work: Path, _replies: list[str]) -> VerifierResult:
        checks: dict[str, bool] = {}
        pipe_py = work / "pipeline.py"
        out_path = work / "outputs.json"
        checks["files_exist"] = pipe_py.is_file() and out_path.is_file()
        if not checks["files_exist"]:
            return False, checks, "missing pipeline.py or outputs.json"

        inputs = [0, 7, 42, 1337, 65500]
        expected = [_expected_pipeline(x) for x in inputs]
        try:
            data = json.loads(out_path.read_text(encoding="utf-8"))
        except Exception as exc:
            return False, checks, f"invalid outputs.json: {exc}"

        checks["inputs_match"] = data.get("inputs") == inputs
        checks["outputs_exact"] = data.get("outputs") == expected

        unseen = [1, 99, 5000, 65535]
        unseen_exp = [_expected_pipeline(x) for x in unseen]
        probe = (
            "import pipeline\n"
            f"got = [pipeline.transform(x) for x in {unseen!r}]\n"
            f"assert got == {unseen_exp!r}, f'got={{got}} expected={unseen_exp!r}'\n"
        )
        res = subprocess.run(
            [sys.executable, "-c", probe], cwd=str(work), capture_output=True, text=True, timeout=10
        )
        checks["pipeline_module_exact"] = res.returncode == 0
        ok = all(checks.values())
        return (
            ok,
            checks,
            "ok" if ok else f"failed={[k for k, v in checks.items() if not v]} err={res.stderr[:160]}",
        )

    return prompts, verify


def _expected_pipeline(x: int) -> int:
    x = (x + 37) % 65536
    x = (x * 13) % 65536
    x = (x ^ 291) % 65536
    x = (x + 109) % 65536
    return x


MULTIMODAL_TASKS: list[BenchTask] = [
    BenchTask(
        id="visual_spec_formula_impl",
        category="multimodal",
        description="Visually inspect a color-coded PNG billing spec card and implement exact pricing + SHA-256 seal.",
        setup=setup_visual_spec_formula_impl,
        timeout_s=150,
        split="dev",
    ),
    BenchTask(
        id="holdout_visual_circuit_and_cipher",
        category="multimodal_holdout",
        description="Sealed holdout: visually inspect a color-coded 4-stage pipeline diagram PNG and implement exact modular transform.",
        setup=setup_holdout_visual_circuit_and_cipher,
        timeout_s=150,
        split="holdout",
    ),
]
