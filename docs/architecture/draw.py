"""Draws the architecture diagram in the Excalidraw style.

    python3 docs/architecture/draw.py

Writes two files next to this script:
  - architecture.excalidraw: open it at https://excalidraw.com to change the drawing;
  - architecture.svg: the same drawing, with hand-drawn lines, shown in the README.
The seed is fixed, so the output is the same every time.
"""

import json
import math
import random
from pathlib import Path

HERE = Path(__file__).parent
FONT = "Virgil, Excalifont, 'Segoe Print', 'Comic Sans MS', 'Bradley Hand', cursive"

INK = "#1e1e1e"
BLUE, GREEN, YELLOW, RED, VIOLET, GREY = "#a5d8ff", "#b2f2bb", "#ffec99", "#ffc9c9", "#d0bfff", "#e9ecef"

shapes = []  # (kind, data) in drawing order


def box(x, y, w, h, fill="transparent", dashed=False):
    shapes.append(("box", dict(x=x, y=y, w=w, h=h, fill=fill, dashed=dashed)))


def text(x, y, lines, size=18, align="center", color=INK):
    """x is the centre (align=center) or the left edge (align=left); y is the top."""
    shapes.append(("text", dict(x=x, y=y, lines=lines.split("\n"), size=size, align=align, color=color)))


def labelled(x, y, w, h, label, fill, size=18, dashed=False):
    box(x, y, w, h, fill, dashed)
    lines = label.split("\n")
    height = len(lines) * size * 1.25
    text(x + w / 2, y + (h - height) / 2, label, size)


def arrow(points, label=None, at=0.5, dx=0, dy=-12, dashed=False):
    shapes.append(("arrow", dict(points=points, dashed=dashed)))
    if label:
        (x1, y1), (x2, y2) = points[0], points[-1]
        text(x1 + (x2 - x1) * at + dx, y1 + (y2 - y1) * at + dy, label, 15, color="#495057")


def topic(x, y, name):
    """A Kafka topic: a box with its 3 partitions."""
    box(x, y, 230, 170, YELLOW)
    text(x + 115, y + 10, f"Kafka topic\n{name}", 17)
    for i in range(3):
        labelled(x + 15, y + 62 + i * 33, 200, 27, f"partition {i}", "#fff9db", 14)


# --- The drawing -------------------------------------------------------------------------------

text(40, 18, "Market data platform: how the data moves", 28, align="left")

# Simulator
box(40, 90, 290, 300, BLUE)
text(185, 100, "Simulator\n(Java, 1 process)", 19)
labelled(60, 160, 250, 52, "agents: market makers,\nnoise traders, arbitrageur", "#d0ebff", 15)
labelled(60, 230, 250, 52, "3 exchanges: EX_A, EX_B, EX_C\n20 symbols, order books", "#d0ebff", 15)
labelled(60, 300, 250, 70, "unreliable feed\n1-50 ms delay, 2 % late,\n1 % lost", "#d0ebff", 15)

# Raw topic
topic(400, 150, "raw-feed-events")
arrow([(330, 235), (400, 235)], "quotes", dy=-22)

# Engines
box(700, 102, 440, 300, VIOLET, dashed=True)  # the other engines, behind
box(690, 90, 440, 300, VIOLET)
text(910, 98, "Consolidation engine (Java)\nconsumer group: market-data-engine", 17)
labelled(710, 160, 130, 76, "Kafka thread\npoll +\nPartitionTracker", "#e5dbff", 14)
labelled(710, 270, 130, 50, "SymbolRouter", "#e5dbff", 14)
labelled(910, 160, 200, 70, "worker 0\nconflating queue\nQuoteBook", "#e5dbff", 14)
labelled(910, 260, 200, 70, "worker 1\nconflating queue\nQuoteBook", "#e5dbff", 14)
arrow([(775, 236), (775, 270)])
arrow([(840, 290), (910, 200)])
arrow([(840, 300), (910, 290)])
text(910, 352, "engine 2, 3 ... : the same code, other partitions", 14, color="#495057")
arrow([(630, 235), (690, 200)], "read", at=0.3, dy=-30)

# Consolidated topic
topic(1250, 150, "consolidated-book")
arrow([(1110, 195), (1250, 205)], "books", at=0.6, dy=-30)
arrow([(1110, 295), (1250, 265)])

# Monitor, store, dashboard
labelled(820, 520, 290, 110, "Monitor (Python)\nstale feed, sequence gap,\nlatency, crossed book", GREEN, 16)
arrow([(1365, 320), (1110, 560)], "read", at=0.45, dx=24)
arrow([(515, 320), (820, 560)], "read", at=0.45, dx=-30)
labelled(470, 530, 220, 90, "SQLite\nmonitor.db (WAL)", GREY, 17)
arrow([(820, 575), (690, 575)], "write", dy=-26)
labelled(90, 530, 240, 90, "Dashboard\n(Streamlit, port 8501)", RED, 17)
arrow([(470, 575), (330, 575)], "read", dy=-26)

text(40, 680, "All parts run in Docker (docker-compose.yml). Kafka 4.2 runs as 1 broker in KRaft mode.", 15,
     align="left", color="#495057")

WIDTH, HEIGHT = 1520, 720


# --- Excalidraw file ---------------------------------------------------------------------------

def excalidraw() -> dict:
    rng = random.Random(7)
    elements = []

    def base(kind, x, y, w, h, **extra):
        element = dict(
            id=f"e{len(elements)}", type=kind, x=x, y=y, width=w, height=h, angle=0,
            strokeColor=INK, backgroundColor="transparent", fillStyle="solid", strokeWidth=2,
            strokeStyle="solid", roughness=1, opacity=100, groupIds=[], frameId=None,
            roundness=None, seed=rng.randrange(1, 2**31), version=1,
            versionNonce=rng.randrange(1, 2**31), isDeleted=False, boundElements=None,
            updated=1, link=None, locked=False,
        )
        element.update(extra)
        elements.append(element)

    for kind, d in shapes:
        if kind == "box":
            base("rectangle", d["x"], d["y"], d["w"], d["h"], backgroundColor=d["fill"],
                 strokeStyle="dashed" if d["dashed"] else "solid", roundness={"type": 3})
        elif kind == "arrow":
            (x0, y0) = d["points"][0]
            points = [[x - x0, y - y0] for x, y in d["points"]]
            xs, ys = [p[0] for p in points], [p[1] for p in points]
            base("arrow", x0, y0, max(xs) - min(xs), max(ys) - min(ys), points=points,
                 startArrowhead=None, endArrowhead="arrow", lastCommittedPoint=None,
                 startBinding=None, endBinding=None, roundness={"type": 2})
        else:
            content = "\n".join(d["lines"])
            width = max(len(line) for line in d["lines"]) * d["size"] * 0.55
            height = len(d["lines"]) * d["size"] * 1.25
            x = d["x"] - width / 2 if d["align"] == "center" else d["x"]
            base("text", x, d["y"], width, height, strokeColor=d["color"], text=content,
                 originalText=content, fontSize=d["size"], fontFamily=1, textAlign=d["align"],
                 verticalAlign="top", containerId=None, lineHeight=1.25, autoResize=True)

    return dict(type="excalidraw", version=2, source="https://excalidraw.com", elements=elements,
                appState=dict(viewBackgroundColor="#ffffff", gridSize=None), files={})


# --- SVG with hand-drawn lines -----------------------------------------------------------------

def svg() -> str:
    rng = random.Random(7)

    def wobble(n):
        return rng.uniform(-n, n)

    def stroke(x1, y1, x2, y2, dashed=False, width=1.6):
        """One line drawn twice with small random differences, like Excalidraw's rough lines."""
        length = math.hypot(x2 - x1, y2 - y1)
        bend = min(length * 0.012, 3)
        nx, ny = (-(y2 - y1) / length, (x2 - x1) / length) if length else (0, 0)
        paths = []
        for _ in range(2):
            ax, ay, bx, by = x1 + wobble(1.2), y1 + wobble(1.2), x2 + wobble(1.2), y2 + wobble(1.2)
            offset = wobble(bend)
            cx, cy = (ax + bx) / 2 + nx * offset, (ay + by) / 2 + ny * offset
            dash = ' stroke-dasharray="8 7"' if dashed else ""
            paths.append(
                f'<path d="M{ax:.1f} {ay:.1f} Q{cx:.1f} {cy:.1f} {bx:.1f} {by:.1f}" '
                f'stroke="{INK}" stroke-width="{width}" fill="none" stroke-linecap="round"{dash}/>'
            )
        return "".join(paths)

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" '
        f'viewBox="0 0 {WIDTH} {HEIGHT}">',
        f'<rect width="{WIDTH}" height="{HEIGHT}" fill="#ffffff"/>',
    ]
    for kind, d in shapes:
        if kind == "box":
            x, y, w, h = d["x"], d["y"], d["w"], d["h"]
            if d["fill"] != "transparent":
                corners = [(x, y), (x + w, y), (x + w, y + h), (x, y + h)]
                points = " ".join(f"{px + wobble(2):.1f},{py + wobble(2):.1f}" for px, py in corners)
                out.append(f'<polygon points="{points}" fill="{d["fill"]}"/>')
            for (ax, ay), (bx, by) in [((x, y), (x + w, y)), ((x + w, y), (x + w, y + h)),
                                       ((x + w, y + h), (x, y + h)), ((x, y + h), (x, y))]:
                out.append(stroke(ax, ay, bx, by, d["dashed"]))
        elif kind == "arrow":
            points = d["points"]
            for (ax, ay), (bx, by) in zip(points, points[1:]):
                out.append(stroke(ax, ay, bx, by, d["dashed"]))
            (ax, ay), (bx, by) = points[-2], points[-1]
            angle = math.atan2(by - ay, bx - ax)
            for side in (-1, 1):
                hx = bx - 16 * math.cos(angle + side * 0.45)
                hy = by - 16 * math.sin(angle + side * 0.45)
                out.append(stroke(hx, hy, bx, by))
        else:
            anchor = "middle" if d["align"] == "center" else "start"
            for i, line in enumerate(d["lines"]):
                y = d["y"] + d["size"] * (1 + i * 1.25)
                safe = line.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                out.append(
                    f'<text x="{d["x"]:.1f}" y="{y:.1f}" font-family="{FONT}" '
                    f'font-size="{d["size"]}" fill="{d["color"]}" text-anchor="{anchor}">{safe}</text>'
                )
    out.append("</svg>")
    return "\n".join(out)


if __name__ == "__main__":
    (HERE / "architecture.excalidraw").write_text(json.dumps(excalidraw(), indent=1))
    (HERE / "architecture.svg").write_text(svg())
    print("Wrote architecture.excalidraw and architecture.svg")
