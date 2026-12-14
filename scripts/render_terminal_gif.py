"""Records a real terminal session of the pipeline and renders it as docs/images/pipeline_demo.gif.

Every command below is actually run (in a temporary data folder, synthetic source);
the animation shows its real output, trimmed to the interesting lines.

    python scripts/render_terminal_gif.py
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "images" / "pipeline_demo.gif"
W, H, PAD, LINE_H, MAX_LINES = 1100, 560, 18, 21, 24
BG, FG, PROMPT, OK, BAD, DIM = (
    (11, 18, 32),
    (226, 232, 240),
    (34, 211, 238),
    (74, 222, 128),
    (248, 113, 113),
    (148, 163, 184),
)
FONT = ImageFont.truetype("DejaVuSansMono.ttf", 15)
ANSI = re.compile(r"\x1b\[[0-9;]*m")
STAMP = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+ ")


def run(cmd: str, env: dict, keep, timeout: float = 300) -> list[str]:
    try:
        proc = subprocess.run(cmd, shell=True, cwd=ROOT, env=env, capture_output=True, text=True, timeout=timeout)
        text = proc.stdout + proc.stderr
    except subprocess.TimeoutExpired as exc:  # long-running servers: keep what they printed
        text = (exc.stdout or b"").decode() + (exc.stderr or b"").decode()
    lines = [STAMP.sub("", ANSI.sub("", line)).rstrip() for line in text.splitlines()]
    return keep([line for line in lines if line.strip()])


def session(data_dir: Path) -> list[tuple[str, list[str]]]:
    env = {**os.environ, "SEOUL_DATA_DIR": str(data_dir), "SEOUL_WAREHOUSE_PATH": str(data_dir / "warehouse.duckdb")}
    bad = data_dir.parent / "CARD_SUBWAY_MONTH_bad.csv"
    bad.write_text(
        "사용일자,노선명,역명,승차총승객수,하차총승객수,등록일자\n20251203,2호선,강남,-120,51000,20251206\n",
        encoding="utf-8",
    )
    steps = [
        (
            "seoul-pipeline backfill --start 2025-11-01 --end 2025-11-30 --source synthetic",
            lambda ls: [*ls[:4], "...", *ls[-8:]],
        ),
        (
            "dbt build --project-dir dbt --profiles-dir dbt --select +mart_daily_summary",
            lambda ls: [x for x in ls if re.search(r"(PASS|OK created|Done\.|Completed)", x)][-9:],
        ),
        (
            f"seoul-pipeline load-csv {bad.name}   # a broken upstream file",
            lambda ls: [x.replace(str(data_dir.parent) + "/", "") for x in ls][-3:],
        ),
        (
            "seoul-pipeline publish && streamlit run dashboard/app.py",
            lambda ls: [
                x.replace(str(data_dir) + "/", "data/")
                for x in ls
                if not re.search(r"Warning|Network URL|External URL|usage statistics|Stopping|Could not bind", x)
            ][:4],
        ),
    ]
    out = []
    for cmd, keep in steps:
        real = cmd.split("   #")[0].replace(bad.name, str(bad))
        if "streamlit" in real:
            real = real.replace("streamlit run", "timeout 8 streamlit run") + " --server.headless=true"
        out.append((cmd, run(real, env, keep)))
    return out


def colour(line: str):
    if "Done. PASS" in line and "ERROR=0" in line:
        return OK
    if re.search(r"FAIL|ERROR|violation|quarantined|rejected", line):
        return BAD
    if re.search(r"\bOK\b|PASS|Completed successfully|loaded_days|Local URL", line):
        return OK
    return FG


def frame(lines: list[tuple[str, tuple]]) -> Image.Image:
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img)
    d.rectangle([0, 0, W, 30], fill=(17, 28, 51))
    for i, c in enumerate([(248, 113, 113), (250, 204, 21), (74, 222, 128)]):
        d.ellipse([14 + i * 22, 9, 26 + i * 22, 21], fill=c)
    d.text((W // 2 - 150, 7), "seoul-open-data-pipeline — demo", font=FONT, fill=DIM)
    y = 30 + PAD
    for text, col in lines[-MAX_LINES:]:
        d.text((PAD, y), text[:118], font=FONT, fill=col)
        y += LINE_H
    return img


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        steps = session(Path(tmp) / "data")
    frames, durations, screen = [], [], []
    for cmd, output in steps:
        for i in range(0, len(cmd) + 1, 3):
            frames.append(frame([*screen, ("$ " + cmd[:i], PROMPT)]))
            durations.append(45)
        screen.append(("$ " + cmd, PROMPT))
        for line in output:
            screen.append((line, colour(line)))
            frames.append(frame(screen))
            durations.append(110)
        durations[-1] = 1800
        screen.append(("", FG))
    durations[-1] = 4000
    frames[0].save(OUT, save_all=True, append_images=frames[1:], duration=durations, loop=0, optimize=True)
    print(f"{OUT}: {len(frames)} frames, {OUT.stat().st_size / 1e6:.2f} MB")


if __name__ == "__main__":
    started = time.time()
    main()
    print(f"took {time.time() - started:.0f}s", file=sys.stderr)
