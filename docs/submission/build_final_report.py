"""Render the final report from its Markdown source without starting project components."""
import re
from pathlib import Path
from xml.sax.saxutils import escape

import reportlab
from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    BaseDocTemplate, Frame, PageBreak, PageTemplate, Paragraph, Preformatted,
    Spacer, Table, TableStyle,
)

HERE = Path(__file__).resolve().parent
OUTPUT = HERE / "Cloud-Chaos-Twin-Report.pdf"
WIDTH = 506
HEIGHT = 674
INK = colors.HexColor("#103139")
GREEN = colors.HexColor("#226957")
PALE = colors.HexColor("#E5F0EC")


def markup(value):
    value = escape(value)
    value = re.sub(r"\[([^\]]+)\]\((https?://[^)]+)\)",
                   r'<link href="\2" color="#216957"><u>\1</u></link>', value)
    value = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", value)
    value = re.sub(r"\*([^*]+)\*", r"<i>\1</i>", value)
    return re.sub(r"`([^`]+)`", r'<font name="Courier">\1</font>', value)


def styles(compact=False):
    body_size = 8.8 if compact else 10.0
    return {
        "body": ParagraphStyle("body", fontName="Vera", fontSize=body_size,
                               leading=body_size*1.34, textColor=INK, spaceAfter=6),
        "title": ParagraphStyle("title", fontName="VeraB", fontSize=22.5,
                                leading=27, textColor=INK, spaceAfter=14),
        "heading": ParagraphStyle("heading", fontName="VeraB", fontSize=12.1,
                                  leading=16, textColor=GREEN, spaceBefore=5, spaceAfter=6),
        "cell": ParagraphStyle("cell", fontName="Vera", fontSize=8.5,
                               leading=10.8, textColor=INK),
        "table_head": ParagraphStyle("table_head", fontName="VeraB", fontSize=8.5,
                                     leading=10.8, textColor=colors.white),
        "code": ParagraphStyle("code", fontName="Courier", fontSize=7.0,
                               leading=9.2, textColor=INK, spaceAfter=8),
    }


def table(block, style):
    rows = [line.strip().strip("|").split("|") for line in block.splitlines()
            if line.strip() and not re.match(r"^\|\s*:?-+", line)]
    columns = len(rows[0])
    if any(len(row) != columns for row in rows):
        raise ValueError("Report table has inconsistent columns")
    widths = {2: [143, 363], 3: [185, 125, 196], 4: [190, 106, 101, 109]}[columns]
    if columns == 2 and rows[0][0].strip().startswith("Source"):
        widths = [205, 301]
    cells = [[Paragraph(markup(cell.strip()), style["table_head" if i == 0 else "cell"])
              for cell in row] for i, row in enumerate(rows)]
    result = Table(cells, colWidths=widths, repeatRows=1, hAlign="LEFT")
    result.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), INK),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [PALE, colors.white]),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 7),
        ("RIGHTPADDING", (0, 0), (-1, -1), 7),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]))
    return result


def architecture(block, style):
    rows = [line.split(" | ") for line in block.splitlines()[1:-1]]
    cells = [[Paragraph(markup(text), style["cell"]) for text in row] for row in rows]
    result = Table(cells, colWidths=[253, 253], hAlign="LEFT")
    result.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), PALE),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("BOX", (0, 0), (-1, -1), .7, GREEN),
        ("INNERGRID", (0, 0), (-1, -1), .3, colors.HexColor("#B8CFC5")),
        ("TOPPADDING", (0, 0), (-1, -1), 9),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 9),
    ]))
    return result


def blocks(page, style):
    result = []
    for block in page.strip().split("\n\n"):
        if block.startswith("# "):
            result.append(Paragraph(markup(block[2:]), style["title"]))
        elif block.startswith("## "):
            result.append(Paragraph(markup(block[3:]), style["heading"]))
        elif block.startswith("|"):
            result.extend([table(block, style), Spacer(1, 8)])
        elif block.startswith("```architecture"):
            result.extend([architecture(block, style), Spacer(1, 8)])
        elif block.startswith("```"):
            result.append(Preformatted("\n".join(block.splitlines()[1:-1]), style["code"], maxLineLength=112))
        else:
            result.append(Paragraph(markup(block), style["body"]))
    return result


def build():
    for name, file in (("Vera", "Vera.ttf"), ("VeraB", "VeraBd.ttf"), ("VeraI", "VeraIt.ttf")):
        pdfmetrics.registerFont(TTFont(name, str(Path(reportlab.__file__).parent/"fonts"/file)))
    pdfmetrics.registerFontFamily("Vera", normal="Vera", bold="VeraB", italic="VeraI", boldItalic="VeraB")
    pages = (HERE/"report.md").read_text().strip().split("\n\n---\n\n")
    if len(pages) > 15:
        raise ValueError("The final report exceeds the fifteen-page limit")
    headings = []
    story = []
    for i, page in enumerate(pages):
        heading = next(line[2:] for line in page.splitlines() if line.startswith("# "))
        headings.append(heading)
        elements = blocks(page, styles(compact=i == len(pages)-1))
        height = sum(element.wrap(WIDTH, HEIGHT)[1] + element.getSpaceBefore() + element.getSpaceAfter()
                     for element in elements)
        if height > HEIGHT:
            raise ValueError(f"Page {i+1} needs {height:.1f} points, available {HEIGHT}")
        if i:
            story.append(PageBreak())
        story.extend(elements)

    def furniture(canvas, document):
        canvas.saveState()
        canvas.setFillColor(GREEN)
        canvas.setFont("VeraB", 8)
        canvas.drawString(53, 761, "STONY BROOK UNIVERSITY  /  BIG DATA SYSTEMS  /  GROUP 1")
        canvas.drawRightString(559, 761, "DECEMBER 1, 2026")
        canvas.setStrokeColor(colors.HexColor("#BFD3C9"))
        canvas.line(53, 744, 559, 744)
        canvas.line(53, 44, 559, 44)
        canvas.setFont("Vera", 8)
        canvas.setFillColor(INK)
        canvas.drawString(53, 30, "Cloud Chaos Twin  /  Final project report")
        canvas.drawRightString(559, 30, f"{document.page} / {len(pages)}")
        canvas.linkURL("https://github.com/maitreya-v/cloud-chaos-twin", (53, 23, 310, 40), relative=0, thickness=0)
        canvas.bookmarkPage(f"page-{document.page}")
        canvas.addOutlineEntry(headings[document.page-1], f"page-{document.page}", 0)
        canvas.restoreState()

    document = BaseDocTemplate(str(OUTPUT), pagesize=letter, invariant=True,
                              title="Cloud Chaos Twin | Final project report", author="Stony Brook University, Group 1")
    frame = Frame(53, 56, WIDTH, HEIGHT, leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)
    document.addPageTemplates(PageTemplate(id="report", frames=[frame], onPage=furniture))
    document.build(story)
    print(f"Rendered {len(pages)} report pages to {OUTPUT}")


if __name__ == "__main__":
    build()
