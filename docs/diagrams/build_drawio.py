"""Generate docs/diagrams/architecture.drawio: overall architecture + one page per data flow.

    python docs/diagrams/build_drawio.py

Product logos are Simple Icons loaded by URL (draw.io fetches them when the file is opened);
the generic icons are small SVGs embedded below. Only components that carry data today are drawn.
"""

from __future__ import annotations

import base64
import itertools
from pathlib import Path
from xml.sax.saxutils import quoteattr

OUT = Path(__file__).with_name("architecture.drawio")

NAVY, LINE, SOFT = "#2E75B6", "#5B9BD5", "#BDD7EE"
ORANGE, GREY = "#E8890C", "#868E96"
BRONZE, SILVER, GOLD = "#B5622B", "#7D8790", "#D99A00"


def logo(slug: str) -> str:
    return f"https://cdn.simpleicons.org/{slug}"


def svg(body: str, color: str = NAVY) -> str:
    """Line icon as a draw.io data URI (draw.io omits the ';base64' marker)."""
    xml = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 48 48" fill="none" stroke="{color}" '
        f'stroke-width="3" stroke-linecap="round" stroke-linejoin="round">{body}</svg>'
    )
    return "data:image/svg+xml," + base64.b64encode(xml.encode()).decode()


def table(color: str) -> str:
    return svg(
        f'<rect x="4" y="8" width="40" height="32" rx="3"/><path d="M4 8h40v9H4z" fill="{color}"/>'
        '<path d="M4 25h40M4 33h40M18 17v23M31 17v23"/>',
        color,
    )


DELTA = svg('<path d="M24 5 44 43H4z"/><path d="M24 20 33 37H15z"/>', "#00ADD4")
FILE = svg('<path d="M11 4h19l9 9v31H11z"/><path d="M30 4v9h9M17 22h16M17 29h16M17 36h10"/>')
SHUFFLE = svg('<path d="M5 14h9c10 0 10 20 20 20h9M5 34h9c10 0 10-20 20-20h9M38 9l5 5-5 5M38 29l5 5-5 5"/>')
GAUGE = svg('<path d="M6 36a18 18 0 1 1 36 0M24 36l9-13M10 42h28"/>')
BOLT = svg('<path d="M27 3 9 27h13l-3 18 20-26H26z"/>')
CONTRACT = svg('<path d="M10 4h28v40H10z"/><path d="M16 13h16M16 21h16M17 33l5 5 10-10"/>')
SCALE = svg('<path d="M24 6v36M14 42h20M8 12h32M8 12 3 26h11zM40 12l-6 14h11z"/>')
FUNNEL = svg('<path d="M5 7h38L29 25v16l-10-5V25z"/>')
FLAME = svg('<path d="M25 4c2 10 13 14 13 26a14 14 0 0 1-28 0c0-7 4-11 7-14 0 5 2 7 4 8 3-6 1-13 4-20z"/>')
CART = svg('<path d="M4 7h6l5 25h23l5-18H13"/><circle cx="18" cy="40" r="3"/><circle cx="35" cy="40" r="3"/>')
ROBOT = svg('<rect x="8" y="15" width="32" height="25" rx="5"/><path d="M24 15V8M3 24v8M45 24v8M18 33h12"/>'
            '<circle cx="17" cy="25" r="2"/><circle cx="31" cy="25" r="2"/><circle cx="24" cy="6" r="2"/>')
MONEY = svg('<circle cx="24" cy="24" r="20"/><path d="M30 17c-2-3-12-4-12 2s12 4 12 10-10 6-13 2M24 10v4M24 34v4"/>')


class Page:
    def __init__(self, name: str, width: int, height: int):
        self.name, self.width, self.height = name, width, height
        self.cells: list[str] = []
        self._ids = itertools.count(2)

    # ---------- primitives ----------
    def box(self, x, y, w, h, label="", style="") -> str:
        cid = f"c{next(self._ids)}"
        full = "html=1;whiteSpace=wrap;fontFamily=Helvetica;" + style
        self.cells.append(
            f'<mxCell id="{cid}" value={quoteattr(label)} style={quoteattr(full)} vertex="1" parent="1">'
            f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/></mxCell>'
        )
        return cid

    def link(self, src, dst, out=(1, 0.5), into=(0, 0.5), points=(), dashed=False, both=False,
             color=NAVY, label=""):
        cid = f"c{next(self._ids)}"
        style = (
            "edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontFamily=Helvetica;"
            f"strokeColor={color};strokeWidth=2.5;endArrow=blockThin;endFill=1;endSize=8;"
            f"exitX={out[0]};exitY={out[1]};exitDx=0;exitDy=0;entryX={into[0]};entryY={into[1]};entryDx=0;entryDy=0;"
            f"fontSize=17;fontStyle=1;fontColor={color};labelBackgroundColor=#FFFFFF;"
            + ("dashed=1;dashPattern=4 3;" if dashed else "")
            + ("startArrow=blockThin;startFill=1;startSize=8;" if both else "")
        )
        pts = "".join(f'<mxPoint x="{px}" y="{py}"/>' for px, py in points)
        pts = f'<Array as="points">{pts}</Array>' if pts else ""
        self.cells.append(
            f'<mxCell id="{cid}" value={quoteattr(label)} style={quoteattr(style)} edge="1" parent="1" '
            f'source="{src}" target="{dst}"><mxGeometry relative="1" as="geometry">{pts}</mxGeometry></mxCell>'
        )

    # ---------- building blocks ----------
    def section(self, x, y, w, h, title, tab_w) -> tuple[str, str]:
        """Thin blue frame with a filled title tab on its top edge."""
        body = self.box(x, y, w, h, "", f"rounded=1;absoluteArcSize=1;arcSize=16;fillColor=none;strokeColor={LINE};"
                        "strokeWidth=2;")
        tab = self.box(x + (w - tab_w) // 2, y - 19, tab_w, 38, f"<b>{title}</b>",
                       f"fillColor={NAVY};strokeColor={NAVY};fontColor=#FFFFFF;fontSize=19;")
        return body, tab

    def image(self, x, y, url, size) -> str:
        return self.box(x, y, size, size, "", f"shape=image;image={url};imageAspect=1;aspect=fixed;")

    def text(self, x, y, w, h, label, size=19, align="center", color="#212529") -> str:
        return self.box(x, y, w, h, label, f"text;align={align};verticalAlign=middle;fontSize={size};fontColor={color};")

    def item(self, cx, y, url, name, role, size=84, w=200) -> tuple[str, str]:
        """Icon with 'name / role' underneath."""
        icon = self.image(cx - size // 2, y, url, size)
        caption = self.text(cx - w // 2, y + size + 4, w, 54, f"{name}<br><b>{role}</b>")
        return icon, caption

    def xml(self, idx: int) -> str:
        return (
            f'<diagram id="p{idx}" name={quoteattr(self.name)}><mxGraphModel grid="1" gridSize="10" page="1" '
            f'pageWidth="{self.width}" pageHeight="{self.height}" background="#FFFFFF"><root><mxCell id="0"/>'
            f'<mxCell id="1" parent="0"/>{"".join(self.cells)}</root></mxGraphModel></diagram>'
        )


def overall() -> Page:
    p = Page("1. Overall architecture", 1630, 910)

    src, _ = p.section(20, 40, 160, 680, "Source", 120)
    p.item(100, 318, logo("kaggle"), "REES46", "Clickstream CSV", w=160)

    ing, _ = p.section(215, 40, 200, 680, "Ingestion", 150)
    _, producer = p.item(315, 80, logo("python"), "Producer", "Replay + Chaos")
    kafka_icon, kafka = p.item(315, 310, logo("apachekafka"), "Apache Kafka", "Event Streaming")
    connect_icon, _ = p.item(315, 540, logo("apachekafka"), "Kafka Connect", "S3 Sink")
    p.link(producer, kafka_icon, (0.5, 1), (0.5, 0))
    p.link(kafka, connect_icon, (0.5, 1), (0.5, 0))

    speed_box, _ = p.section(450, 40, 710, 290, "Speed Layer · seconds", 280)
    spark_icon, _ = p.item(630, 105, logo("apachespark"), "Spark Streaming", "Funnel · Trending · Cart · Bot",
                           size=100, w=330)
    ch_icon, _ = p.item(1000, 105, logo("clickhouse"), "ClickHouse", "Real-time Tables", size=100)
    p.link(spark_icon, ch_icon)

    lake, lake_tab = p.section(450, 420, 710, 300, "Batch Layer · daily", 260)
    p.item(530, 455, logo("minio"), "MinIO", "Object Storage", size=56, w=150)
    p.item(530, 588, DELTA, "Delta Lake", "Table Format", size=56, w=150)
    tables = []
    for x, name, color, caption in [
        (640, "BRONZE", BRONZE, "<b>Raw events</b>"),
        (820, "SILVER", SILVER, "Spark<br><b>Clean · Dedup</b>"),
        (1010, "GOLD", GOLD, "dbt<br><b>Facts · Marts</b>"),
    ]:
        p.text(x - 12, 478, 120, 30, f"<b>{name}</b>", color=color)
        tables.append(p.image(x, 512, table(color), 96))
        p.text(x - 42, 612, 180, 54, caption)
    p.link(tables[0], tables[1])
    p.link(tables[1], tables[2])

    query, _ = p.section(1195, 420, 180, 300, "Query", 110)
    p.item(1285, 512, logo("trino"), "Trino + Hive", "SQL Engine", size=96, w=170)

    report, _ = p.section(1420, 40, 190, 680, "Reporting", 150)
    p.item(1515, 105, logo("grafana"), "Grafana", "Real-time View", size=100, w=180)
    p.item(1515, 512, logo("apachesuperset"), "Superset", "Dashboards", size=100, w=180)

    _, run_tab = p.section(215, 785, 1395, 105, "Orchestration &amp; Runtime", 330)
    for x, slug, name, role in [
        (560, "apacheairflow", "Apache Airflow 3", "Daily Batch Pipeline"),
        (1050, "docker", "Docker Compose", "Deployment"),
    ]:
        p.image(x, 813, logo(slug), 64)
        p.text(x + 78, 813, 260, 64, f"{name}<br><b>{role}</b>", align="left")

    p.link(src, ing)
    p.link(ing, speed_box, (1, 0.1691), (0, 0.3966))
    p.link(ing, lake, (1, 0.7794), (0, 0.5))
    p.link(speed_box, report, (1, 0.3966), (0, 0.1691))
    p.link(speed_box, report, (1, 0.85), (0, 0.7353), points=[(1398, 286), (1398, 540)])
    p.link(speed_box, lake_tab, (0.5, 1), (0.5, 0), both=True, dashed=True, color=ORANGE, label="reconciliation")
    p.link(lake, query)
    p.link(query, report, (1, 0.6), (0, 0.8235))
    p.link(run_tab, lake, (0.5, 0), (0.6507, 1), dashed=True, color=GREY, label="schedules")
    return p


def ingestion() -> Page:
    p = Page("2. Ingestion", 1630, 830)

    src, _ = p.section(20, 60, 180, 690, "Source", 130)
    p.item(110, 355, FILE, "REES46 CSV", "285M events", size=90, w=170)

    producer, _ = p.section(240, 60, 740, 690, "Replay Producer · Python", 320)
    steps = [
        (335, FILE, "Reader", "CSV chunks"),
        (520, SHUFFLE, "Transform", "Time shift · ID"),
        (705, GAUGE, "Rate limit", "Replay speed"),
        (890, BOLT, "Chaos", "Late · Dup · Bot"),
    ]
    icons = [p.item(cx, 355, url, name, role, size=90, w=180)[0] for cx, url, name, role in steps]
    for a, b in itertools.pairwise(icons):
        p.link(a, b)

    kafka, _ = p.section(1020, 60, 220, 690, "Kafka", 140)
    _, caption = p.item(1130, 350, logo("apachekafka"), "Apache Kafka", "clickstream topic", size=100)
    registry, _ = p.item(1130, 580, CONTRACT, "Schema Registry", "Avro Contract", size=70)
    p.link(registry, caption, (0.5, 0), (0.5, 1), dashed=True, color=GREY)

    consumers, _ = p.section(1300, 60, 310, 690, "Consumers", 160)
    p.item(1455, 130, logo("apachespark"), "Spark Streaming", "Speed Layer", size=100)
    connect, connect_text = p.item(1455, 390, logo("apachekafka"), "Kafka Connect", "S3 Sink", size=80)
    minio, _ = p.item(1455, 570, logo("minio"), "MinIO · Delta", "Batch Layer", size=80)
    p.link(connect_text, minio, (0.5, 1), (0.5, 0))

    p.link(src, producer, (1, 0.4928), (0, 0.4928))
    p.link(producer, kafka, (1, 0.4928), (0, 0.4928))
    p.link(kafka, consumers, (1, 0.4928), (0, 0.1739), points=[(1270, 400), (1270, 180)])
    p.link(kafka, consumers, (1, 0.4928), (0, 0.5362), points=[(1270, 400), (1270, 430)])
    p.link(src, consumers, (0.5, 1), (0.5, 1), points=[(110, 800), (1455, 800)], dashed=True,
           label="bulk backfill: history 2019 → Bronze, skips Kafka")
    return p


def speed() -> Page:
    p = Page("3. Speed layer", 1630, 870)

    src, _ = p.section(20, 60, 170, 780, "Source", 120)
    p.item(105, 400, logo("apachekafka"), "Kafka", "Events", size=100, w=160)
    spark, _ = p.section(230, 60, 210, 780, "Spark Streaming", 190)
    p.item(335, 400, logo("apachespark"), "Watermark 2 min", "Dedup events", size=100)

    jobs, _ = p.section(485, 60, 490, 780, "Streaming Jobs", 200)
    ch, _ = p.section(1030, 60, 220, 780, "Store", 120)
    p.item(1140, 400, logo("clickhouse"), "ClickHouse", "Real-time Tables", size=100)

    rows = [
        (150, FUNNEL, "Funnel", "view → cart → buy, per minute"),
        (300, FLAME, "Trending", "10-minute sliding window"),
        (450, CART, "Cart abandon", "2,018 alerts"),
        (600, ROBOT, "Bot detection", "99.3% precision"),
        (750, MONEY, "Revenue", "joined with product history"),
    ]
    for cy, url, name, role in rows:
        row = p.box(510, cy - 55, 440, 110, "", f"rounded=1;absoluteArcSize=1;arcSize=14;fillColor=#F5FAFE;strokeColor={SOFT};")
        p.image(532, cy - 36, url, 72)
        p.text(625, cy - 30, 320, 60, f"{name}<br><b>{role}</b>", size=20, align="left")
        p.link(spark, row, (1, 0.5), (0, 0.5), points=[(463, 450), (463, cy)])
        p.link(row, ch, (1, 0.5), (0, round((cy - 60) / 780, 4)))

    report, _ = p.section(1330, 60, 280, 780, "Consume", 150)
    p.item(1470, 150, logo("grafana"), "Grafana", "Live View", size=100)
    p.item(1470, 400, logo("apachesuperset"), "Superset", "Alerts · Accuracy", size=100)
    p.item(1470, 650, SCALE, "Reconciliation", "vs Batch Layer", size=100)

    p.link(src, spark)
    p.link(ch, report, (1, 0.1795), (0, 0.1795))
    p.link(ch, report, (1, 0.5), (0, 0.5))
    p.link(ch, report, (1, 0.8205), (0, 0.8205), dashed=True, color=ORANGE)
    return p


def batch() -> Page:
    p = Page("4. Batch layer", 1630, 860)

    p.section(20, 40, 1590, 115, "Airflow 3 · daily pipeline", 300)
    p.image(60, 68, logo("apacheairflow"), 70)
    previous = None
    for i, step in enumerate(["Load", "Clean", "Model", "Optimize", "Reconcile"]):
        pill = p.box(230 + 285 * i, 78, 200, 52, f"<b>{step}</b>",
                     f"rounded=1;arcSize=50;fillColor=#DEEBF7;strokeColor={NAVY};fontColor=#1F4E79;fontSize=21;")
        if previous:
            p.link(previous, pill)
        previous = pill

    landing, _ = p.section(20, 215, 180, 625, "Input", 110)
    p.item(110, 290, logo("minio"), "MinIO", "Landing files", size=90, w=170)
    p.item(110, 600, FILE, "CSV history", "Backfill", size=90, w=170)

    layers = [
        (240, 260, "Bronze", BRONZE, ["Raw events", "Kafka lineage", "Safe re-runs"], "Apache Spark"),
        (540, 300, "Silver", SILVER, ["Quality gate", "Deduplication", "Product history (SCD2)"], "Apache Spark"),
        (880, 260, "Gold", GOLD, ["Facts + Dimensions", "Business marts", "54 dbt tests"], "dbt"),
    ]
    boxes = []
    for x, w, name, color, features, engine in layers:
        body, _ = p.section(x, 215, w, 625, name, 140)
        boxes.append(body)
        cx = x + w // 2
        p.image(cx - 60, 275, table(color), 120)
        for i, feature in enumerate(features):
            p.box(x + 20, 440 + 66 * i, w - 40, 50, f"<b>{feature}</b>",
                  f"rounded=1;absoluteArcSize=1;arcSize=14;fillColor=#F5FAFE;strokeColor={SOFT};fontSize=19;")
        if engine == "dbt":
            p.box(cx - 34, 680, 68, 68, "<b>dbt</b>", "rounded=1;arcSize=24;fillColor=#FF694B;strokeColor=none;"
                  "fontColor=#FFFFFF;fontSize=22;")
        else:
            p.image(cx - 36, 678, logo("apachespark"), 72)
        p.text(x + 10, 758, w - 20, 30, engine)

    query, _ = p.section(1180, 215, 200, 625, "Query", 110)
    _, trino_text = p.item(1280, 290, logo("trino"), "Trino", "SQL Engine", size=90, w=180)
    hive, _ = p.item(1280, 600, logo("apachehive"), "Hive Metastore", "Table Catalog", size=90, w=190)
    p.link(hive, trino_text, (0.5, 0), (0.5, 1), dashed=True, color=GREY)
    report, _ = p.section(1420, 215, 190, 625, "Reporting", 140)
    p.item(1515, 290, logo("apachesuperset"), "Superset", "Dashboards", size=90, w=180)

    level = round((335 - 215) / 625, 4)
    for a, b in itertools.pairwise([landing, *boxes, query, report]):
        p.link(a, b, (1, level), (0, level))
    p.link(landing, boxes[0], (1, 0.688), (0, 0.688), dashed=True)
    return p


def reconciliation() -> Page:
    p = Page("5. Reconciliation", 1630, 700)

    speed_side, _ = p.section(20, 60, 380, 270, "Speed Layer", 180)
    p.item(210, 115, logo("clickhouse"), "ClickHouse", "Late events dropped", size=100, w=320)
    batch_side, _ = p.section(20, 390, 380, 270, "Batch Layer", 180)
    p.item(210, 445, table(SILVER), "silver.events", "Complete, late events kept", size=100, w=320)

    compare, _ = p.section(520, 60, 400, 600, "Compare per hour", 220)
    p.item(720, 170, SCALE, "Reconciliation job", "views · carts · purchases · revenue", size=140, w=380)
    for i, (status, meaning) in enumerate([
        ("ok / warn", "both sides present"),
        ("no_stream / no_batch", "one side missing"),
        ("partial", "incomplete hour"),
    ]):
        p.box(545, 410 + 70 * i, 350, 56, f"<b>{status}</b>&nbsp; {meaning}",
              f"rounded=1;absoluteArcSize=1;arcSize=14;fillColor=#F5FAFE;strokeColor={SOFT};fontSize=18;")

    mart, _ = p.section(1000, 60, 300, 600, "Gold", 110)
    p.item(1150, 170, table(GOLD), "mart_reconciliation", "Gap per metric", size=140, w=280)
    p.text(1010, 420, 280, 190,
           "<b style='font-size:42px;color:#E8890C'>0.3 – 1.7%</b><br>daily gap, 30/11/2026<br><br>"
           "<b style='font-size:34px;color:#E8890C'>11,152</b><br>late events", size=19)

    report, _ = p.section(1380, 60, 230, 600, "Reporting", 140)
    p.item(1495, 190, logo("apachesuperset"), "Superset", "Table + Chart", size=100)

    p.link(speed_side, compare, (1, 0.5), (0, 0.225), color=ORANGE)
    p.link(batch_side, compare, (1, 0.5), (0, 0.775), color=ORANGE)
    level = round((240 - 60) / 600, 4)
    p.link(compare, mart, (1, level), (0, level))
    p.link(mart, report, (1, level), (0, level))
    return p


def main() -> None:
    pages = [overall(), ingestion(), speed(), batch(), reconciliation()]
    body = "".join(page.xml(i) for i, page in enumerate(pages))
    OUT.write_text(f'<mxfile host="build_drawio.py" type="device">{body}</mxfile>', encoding="utf-8")
    print(f"wrote {OUT.name}: {len(pages)} pages")


if __name__ == "__main__":
    main()
