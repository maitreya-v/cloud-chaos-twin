"""Build the report, three-slide PDF and editable PowerPoint with speaker notes."""
from pathlib import Path
import re
import json
from xml.sax.saxutils import escape

import reportlab
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph, Table, TableStyle

HERE = Path(__file__).resolve().parent
INK, ACCENT, PALE, WHITE = "#103139", "#226957", "#E5F0EC", "#FFFFFF"


def paragraph(doc, text, x, top, width, size=10.5, font="Vera", color=INK):
    style = ParagraphStyle("text", fontName=font, fontSize=size, leading=size*1.36,
                           textColor=colors.HexColor(color))
    obj = Paragraph(text, style)
    _, height = obj.wrap(width, 2000)
    obj.drawOn(doc, x, top-height)
    return top-height


def markup(text):
    value = escape(text)
    value = re.sub(r"\[([^\]]+)\]\((https?://[^)]+)\)", r'<link href="\2" color="#216957"><u>\1</u></link>', value)
    value = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", value)
    value = re.sub(r"\*([^*]+)\*", r"<i>\1</i>", value)
    return re.sub(r"`([^`]+)`", r'<font name="Courier">\1</font>', value)


def draw_table(doc, block, top):
    rows = [line.strip("|").split("|") for line in block.splitlines() if not line.startswith("| ---")]
    widths = [135, 371] if len(rows[0]) == 2 else [185, 107, 107, 107]
    cells = []
    for i, row in enumerate(rows):
        style = ParagraphStyle("cell", fontName="VeraB" if i == 0 else "Vera", fontSize=9.2,
                               leading=13.2, textColor=colors.HexColor(WHITE if i == 0 else INK))
        cells.append([Paragraph(markup(cell.strip()), style) for cell in row])
    obj = Table(cells, colWidths=widths)
    obj.setStyle(TableStyle([("BACKGROUND",(0,0),(-1,0),colors.HexColor(INK)),
                             ("ROWBACKGROUNDS",(0,1),(-1,-1),[colors.HexColor(PALE),colors.white]),
                             ("VALIGN",(0,0),(-1,-1),"TOP"),
                             ("TOPPADDING",(0,0),(-1,-1),6),("BOTTOMPADDING",(0,0),(-1,-1),6)]))
    _, height = obj.wrap(506, 2000)
    obj.drawOn(doc, 53, top-height)
    return top-height


def report():
    pages = (HERE/"report.md").read_text().strip().split("\n\n---\n\n")
    doc = canvas.Canvas(str(HERE/"Cloud-Chaos-Twin-Report.pdf"), pagesize=letter, invariant=True)
    doc.setTitle("Cloud Chaos Twin | Experimental report")
    doc.setAuthor("Stony Brook University, Group 1")
    for number, page in enumerate(pages, 1):
        paragraph(doc, "STONY BROOK UNIVERSITY   /   BIG DATA SYSTEMS", 53, 757, 400, 8, "VeraB", ACCENT)
        paragraph(doc, "NOVEMBER 28, 2026", 460, 757, 110, 8, "VeraB", ACCENT)
        doc.setStrokeColor(colors.HexColor("#C4D4CF"))
        doc.line(53, 740, 559, 740)
        top = 718
        for block in page.strip().split("\n\n"):
            if block.startswith("# "):
                top = paragraph(doc, markup(block[2:]), 53, top, 506, 24, "VeraB")-16
            elif block.startswith("## "):
                top = paragraph(doc, markup(block[3:]), 53, top, 506, 14, "VeraB", ACCENT)-7
            elif block.startswith("|"):
                top = draw_table(doc, block, top)-12
            elif block.startswith("```"):
                for line in block.splitlines()[1:-1]:
                    top = paragraph(doc, escape(line), 53, top, 506, 8.3, "Courier")
                top -= 12
            else:
                top = paragraph(doc, markup(block), 53, top, 506, 9.7 if number==len(pages) else 10.4)-11
        if top < 46:
            raise ValueError(f"Page {number} overlaps its footer")
        doc.line(53, 44, 559, 44)
        paragraph(doc, "Cloud Chaos Twin   /   Group 1", 53, 36, 200, 8)
        paragraph(doc, f"{number} / {len(pages)}", 525, 36, 45, 8)
        doc.showPage()
    doc.save()


def slides():
    from powerpoint import Deck
    from reportlab.lib.utils import simpleSplit

    evidence = HERE.parent / "evidence"

    def read(path):
        return json.loads(path.read_text(encoding="utf-8"))

    saved = read(HERE.parent / "demo" / "summary.json")
    rerun = read(evidence / "CCT-10-forecast-replication-20261128.json")
    tests = [r for r in rerun["runs"] if r["partition"] == "test"]
    warning, = rerun["feature_eligibility_verification"]["correct_warnings"]
    lead = (warning["confirmed_independent_onset_ms"] - warning["emitted_at_ms"]) / 1000
    if lead != warning["signed_warning_ms"] / 1000:
        raise ValueError("Warning timestamps disagree with the signed lead")

    dark, paper, chalk = "#102F35", "#FAF8F0", "#F7FAF3"
    mint, teal, orange = "#8BE1BE", "#116357", "#FF9E68"
    muted, rule = "#A9C8C3", "#44666A"
    doc = canvas.Canvas(str(HERE / "Cloud-Chaos-Twin-Slides.pdf"),
                        pagesize=(960, 540), invariant=True)
    doc.setTitle("Cloud Chaos Twin | Can a checkout trace give early warning?")
    doc.setAuthor("Stony Brook University, Group 1")

    source_notes = (HERE / "speaker-notes.md").read_text(encoding="utf-8")
    talk, questions = source_notes.split("## Three-minute Q&A", 1)
    notes = re.findall(r"^## Slide[^\n]*\n(.*?)(?=^## Slide|\Z)", talk, re.M | re.S)
    if len(notes) != 3:
        raise ValueError("Three timed notes sections are required")
    notes = [n.strip() for n in notes]
    notes[-1] += "\n\nAfter the talk · Q&A\n" + questions.split("[Saved demo", 1)[0].replace("**", "").strip()
    deck = Deck(notes)

    def wrapped(text, x, top, width, size, font, color):
        paragraph(doc, text, x, top, width, size, font, color)
        for i, row in enumerate(simpleSplit(text, font, size, width)):
            deck.text(x, top - size - i * size * 1.36, row, size, color, font == "VeraB")

    def label(x, y, content, size=16, color=dark, bold=False):
        font = "VeraB" if bold else "Vera"
        if pdfmetrics.stringWidth(content, font, size) > 960 - x - 20:
            raise ValueError(f"Slide text exceeds right margin: {content}")
        doc.setFillColor(colors.HexColor(color))
        doc.setFont(font, size)
        doc.drawString(x, y, content)
        deck.text(x, y, content, size, color, bold)

    def line(x1, y1, x2, y2, color, width=1):
        doc.setStrokeColor(colors.HexColor(color))
        doc.setLineWidth(width)
        doc.line(x1, y1, x2, y2)
        deck.line(x1, y1, x2, y2, color, width)

    def rect(x, y, width, height, fill):
        doc.setFillColor(colors.HexColor(fill))
        doc.rect(x, y, width, height, fill=1, stroke=0)
        deck.shape(x, y, width, height, fill)

    def page(background, name, index):
        deck.page()
        light = background == paper
        rect(0, 0, 960, 540, background)
        tint = teal if light else mint
        label(44, 497, "CLOUD CHAOS TWIN", 14, tint, True)
        label(237, 497, name, 14, dark if light else chalk)
        label(880, 497, f"{index} / 3", 13, tint)
        line(44, 482, 916, 482, "#CAD9D0" if light else rule)

    def foot(note, path, background):
        tint = teal if background == paper else muted
        line(44, 42, 916, 42, "#CAD9D0" if background == paper else rule)
        label(44, 21, note, 11.5, tint)
        if path:
            url = "https://github.com/maitreya-v/cloud-chaos-twin/blob/submission-2026-11-28/" + path
            doc.linkURL(url, (42, 14, 916, 39), relative=0, thickness=0)
        doc.showPage()

    page(dark, "THE QUESTION", 1)
    label(44, 416, "Can a checkout trace", 42, chalk, True)
    label(44, 362, "give early warning?", 42, chalk, True)
    wrapped("A shopper sees one slow checkout. Several services handled that request.",
              46, 315, 450, 22, "Vera", chalk)
    line(46, 225, 480, 225, rule)
    wrapped("Reconstruct the call path, measure recovery, then test who becomes affected in the next 30 seconds.",
              46, 201, 448, 19, "Vera", mint)

    label(565, 401, "A verified checkout path", 16, mint, True)
    # The diagram shows a subset of the directed checkout relationships.
    line(583, 351, 583, 288, muted, 2)
    line(583, 280, 583, 174, muted, 2)
    line(583, 222, 615, 222, muted, 2)
    line(583, 174, 615, 174, muted, 2)
    for x, y, name, tint in [(583, 354, "Storefront", chalk), (583, 288, "Checkout", chalk),
                             (619, 222, "Product catalog", orange), (619, 174, "Shipping", chalk)]:
        doc.setFillColor(colors.HexColor(tint))
        doc.circle(x, y, 6.5, stroke=0, fill=1)
        deck.shape(x-6.5, y-6.5, 13, 13, tint, circle=True)
        label(x + 17, y - 6, name, 19, tint, True)
    label(565, 117, "One checkout can call both services.", 15, muted)
    foot("Group 1   /   Maitreya Vaghulade · Merul Shah · Param Shah · Komalika Acharya · Mithil Bavishi   /   AMS 560 · CSE 542", None, dark)

    page(paper, "DELIVERABLES AND PROGRESS", 2)
    label(44, 421, "A catalog fault, from injection to recovery", 33, dark, True)
    label(45, 376, "Median caller RPC latency (ms)", 18, teal, True)
    plot_left, plot_right, base, top = 65, 490, 156, 334
    for value in [0, 50, 100]:
        y = base + (top - base) * value / 115
        line(plot_left, y, plot_right, y, "#CAD9D0")
        label(44 if value != 100 else 35, y - 4, str(value), 11, teal)
    for i, phase in enumerate(saved["phase_latency"]):
        x, ms = 100 + 145 * i, phase["median_ms"]
        height = (top - base) * ms / 115
        rect(x, base, 63, height, "#A54828" if i == 1 else teal)
        label(x - 8, base + height + 11, f"{ms:.3f}", 19, dark, True)
        label(x - 5, base - 25, ["Before", "Delay", "After"][i], 16)
    wrapped("100 ms network delay on one replica for 30 s. Each bar uses calls wholly within its phase.",
              46, 96, 460, 14, "Vera", teal)
    line(531, 81, 531, 378, "#CAD9D0")
    for y, title, detail in [
        (369, "Trace the shopping path", "10 services instrumented. All 15 expected journey relationships verified live."),
        (263, "Check service health", "Two channels agreed in 1,548 of 1,600 windows. The other 52 remained unknown or censored."),
        (140, "Move telemetry into storage", "11 replay tables. Two live pod-gauge trials persisted 660 measurements each.")]:
        label(555, y - 12, title, 18, teal, True)
        wrapped(detail, 555, y - 26, 352, 16, "Vera", dark)
    foot("Saved catalog trial c-02 · campaign health labels · Kafka / Spark replay and live pod-gauge receipts", "docs/submission/report.md", paper)

    page(dark, "BASELINES AND IMPLICATIONS", 3)
    label(44, 419, "One frontend warning arrived early.", 38, chalk, True)
    line(429, 89, 429, 374, rule)
    label(44, 361, "Recovering call relationships", 19, mint, True)
    label(44, 323, "Three synthetic shopping journeys", 15, muted)
    for y, name, count in [(273, "Direct server parent", 0), (211, "Walk span ancestors", 15)]:
        label(44, y, name, 17, chalk)
        label(323, y, f"{count} / 15", 17, mint, True)
        rect(44, y - 16, 344, 6, rule)
        if count:
            rect(44, y - 16, 344 * count / 15, 6, mint)
    wrapped("In the live examples, browse, cart and checkout verified 4, 2 and 9 expected relationships.",
              44, 149, 348, 16, "Vera", chalk)
    label(454, 361, "30-second forecasts", 19, mint, True)
    label(454, 311, f"{lead:.3f} s", 33, orange, True)
    label(645, 318, "before confirmed impact", 16, chalk)
    for x, heading in [(455, "Fresh test"), (580, "TP / FP / FN"), (723, "Micro F1"), (832, "Baseline¹")]:
        label(x, 266, heading, 14, muted, True)
    for index, trial in enumerate(tests):
        y = 226 - 46 * index
        candidate, = [m for m in trial["methods"] if m["method"] == "near_limit"]
        baseline_f1, = {m["micro_f1"] for m in trial["methods"] if m["method"] != "near_limit"}
        line(454, y + 23, 912, y + 23, rule)
        label(455, y, trial["run_id"].split("20261128")[-1], 18, chalk)
        label(581, y, "{tp} / {fp} / {fn}".format(**candidate), 16, chalk)
        label(723, y, f'{candidate["micro_f1"]:.3f}', 17, orange, True)
        label(848, y, f'{baseline_f1:.1f}', 16, chalk)
    wrapped("¹ Each of five baselines. Three earlier held-out tests also scored 0.0 for every method. A single correct warning leaves reliability open.",
              454, 141, 457, 15, "Vera", muted)
    foot("Sources  /  Journey fixture ablation and frozen 30-second forecast replication", "docs/CCT-10_FORECAST_REPLICATION.md", dark)
    doc.save()
    deck.save(HERE / "Cloud-Chaos-Twin-Slides.pptx")


if __name__ == "__main__":
    for name, filename in [("Vera","Vera.ttf"),("VeraB","VeraBd.ttf"),("VeraI","VeraIt.ttf")]:
        pdfmetrics.registerFont(TTFont(name,str(Path(reportlab.__file__).parent/"fonts"/filename)))
    pdfmetrics.registerFontFamily("Vera",normal="Vera",bold="VeraB",italic="VeraI",boldItalic="VeraB")
    report()
    slides()
