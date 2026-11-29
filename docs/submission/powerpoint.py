"""Write the editable PowerPoint companion in the PDF deck's point coordinates."""
from datetime import datetime
from io import BytesIO
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_AUTO_SIZE
from pptx.util import Pt


class Deck:
    def __init__(self, notes):
        self.prs = Presentation()
        self.prs.slide_width, self.prs.slide_height = Pt(960), Pt(540)
        self.prs.core_properties.title = "Cloud Chaos Twin"
        self.prs.core_properties.author = "Stony Brook University, Group 1"
        self.prs.core_properties.created = self.prs.core_properties.modified = datetime(2026, 11, 28)
        self.notes = notes
        self.slide = None

    def page(self):
        self.slide = self.prs.slides.add_slide(self.prs.slide_layouts[6])
        self.slide.notes_slide.notes_text_frame.text = self.notes[len(self.prs.slides) - 1]

    def text(self, x, baseline, content, size, color, bold):
        box = self.slide.shapes.add_textbox(Pt(x), Pt(540 - baseline - size), Pt(955 - x), Pt(size * 1.3))
        frame = box.text_frame
        frame.margin_left = frame.margin_right = frame.margin_top = frame.margin_bottom = 0
        frame.auto_size = MSO_AUTO_SIZE.NONE
        frame.word_wrap = False
        run = frame.paragraphs[0].add_run()
        run.text = content
        run.font.name, run.font.size, run.font.bold = "Arial", Pt(size), bold
        run.font.color.rgb = RGBColor.from_string(color[1:])

    def line(self, x1, y1, x2, y2, color, width):
        obj = self.slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Pt(x1), Pt(540-y1), Pt(x2), Pt(540-y2))
        obj.line.color.rgb = RGBColor.from_string(color[1:])
        obj.line.width = Pt(width)

    def shape(self, x, y, w, h, color, circle=False):
        obj = self.slide.shapes.add_shape(MSO_SHAPE.OVAL if circle else MSO_SHAPE.RECTANGLE,
                                          Pt(x), Pt(540-y-h), Pt(w), Pt(h))
        obj.fill.solid()
        obj.fill.fore_color.rgb = RGBColor.from_string(color[1:])
        obj.line.fill.background()

    def save(self, path):
        # Pin container timestamps as well as the document properties for repeatable rebuilds.
        memory = BytesIO()
        self.prs.save(memory)
        with ZipFile(memory) as source, ZipFile(path, "w") as out:
            for name in source.namelist():
                item = ZipInfo(name, (2026, 11, 28, 0, 0, 0))
                item.compress_type = ZIP_DEFLATED
                out.writestr(item, source.read(name))
