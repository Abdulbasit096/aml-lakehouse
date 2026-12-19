"""Turn report.md into report.docx.

Run: uvx --python 3.11 --with python-docx==1.1.2 python docs/report/make_docx.py
Handles only the Markdown used in the report.
"""
import re
from pathlib import Path

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_LINE_SPACING
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

HERE = Path(__file__).parent
WIDTH = 16.6  # text width in cm
doc = Document()
page = doc.sections[0]
page.page_width, page.page_height = Cm(21), Cm(29.7)
page.left_margin = page.right_margin = Cm(2.2)
page.top_margin = page.bottom_margin = Cm(2.2)


def style(name, font, size, before, after, bold=False, keep=False):
    s = doc.styles[name]
    s.font.name, s.font.size, s.font.bold, s.font.color.rgb = font, Pt(size), bold, RGBColor(0, 0, 0)
    fonts = s.element.get_or_add_rPr().get_or_add_rFonts()
    for a in list(fonts.attrib):
        if "Theme" in a:
            del fonts.attrib[a]
    for a in ("w:ascii", "w:hAnsi", "w:cs", "w:eastAsia"):
        fonts.set(qn(a), font)
    s.paragraph_format.space_before, s.paragraph_format.space_after = Pt(before), Pt(after)
    s.paragraph_format.keep_with_next = keep


style("Normal", "Times New Roman", 12, 0, 8)
doc.styles["Normal"].paragraph_format.line_spacing = Pt(16.5)
doc.styles["Normal"].paragraph_format.line_spacing_rule = WD_LINE_SPACING.AT_LEAST
style("Title", "Times New Roman", 18, 0, 10, True)
doc.styles["Title"].paragraph_format.alignment = WD_ALIGN_PARAGRAPH.CENTER
for b in doc.styles["Title"].element.findall(".//" + qn("w:pBdr")):
    b.getparent().remove(b)
style("Heading 1", "Times New Roman", 16, 16, 6, True, True)
style("Heading 2", "Times New Roman", 14, 12, 5, True, True)
style("List Bullet", "Times New Roman", 12, 0, 6)
style("List Number", "Times New Roman", 12, 0, 6)


def border(element, tag, edges):
    box = OxmlElement(tag)
    for edge, size, color in edges:
        e = OxmlElement(f"w:{edge}")
        for k, v in (("val", "single"), ("sz", str(size)), ("space", "0"), ("color", color)):
            e.set(qn(f"w:{k}"), v)
        box.append(e)
    element.append(box)


def add_text(p, text, size=None, bold=False, font=None):
    for part in re.split(r"(\*\*.+?\*\*|\*.+?\*|`.+?`)", text):
        if not part:
            continue
        kind = "b" if part.startswith("**") else "i" if part.startswith("*") else "c" if part.startswith("`") else ""
        run = p.add_run(part.strip("*`") if kind else part)
        run.bold = True if bold or kind == "b" else None
        run.italic = True if kind == "i" else None
        if kind == "c" or font:
            run.font.name = "Courier New" if kind == "c" else font
        if size or kind == "c":
            run.font.size = Pt(size or 10)
    return p


def add_table(lines):
    rows = [[c.strip() for c in line.strip().strip("|").split("|")] for line in lines]
    del rows[1]
    n = len(rows[0])
    # Column widths follow the longest text, within limits, so short number columns stay narrow.
    longest = [min(max(max(len(r[c]) for r in rows), 12), 60) for c in range(n)]
    widths = [WIDTH * w / sum(longest) for w in longest]
    t = doc.add_table(rows=len(rows), cols=n)
    t.alignment, t.autofit = WD_TABLE_ALIGNMENT.CENTER, False
    for i, row in enumerate(rows):
        props = t.rows[i]._tr.get_or_add_trPr()
        props.append(OxmlElement("w:cantSplit"))
        if i == 0:
            props.append(OxmlElement("w:tblHeader"))
        for c, text in enumerate(row):
            cell = t.cell(i, c)
            cell.width = Cm(widths[c])
            p = add_text(cell.paragraphs[0], text, 10.5, bold=i == 0, font="Times New Roman" if i == 0 else None)
            p.paragraph_format.space_before = p.paragraph_format.space_after = Pt(3)
            p.paragraph_format.line_spacing = 1.0
            p.paragraph_format.keep_with_next = i < len(rows) - 1
            border(cell._tc.get_or_add_tcPr(), "w:tcBorders", [(e, 4, "000000") for e in ("top", "left", "bottom", "right")])
    gap = doc.add_paragraph()
    gap.paragraph_format.space_after, gap.paragraph_format.line_spacing = Pt(0), Pt(8)


def add_flow(lines):
    """The pipeline figure: one bordered box per step."""
    boxes = [re.sub(r"</?(div|span)[^>]*>", "", re.sub(r"</?b>", "**", re.sub(r"<span>.*?</span>", "", x))) for x in lines if "class=" not in x and len(x) > 8]
    last = next(x for x in lines if 'class="row"' in x)
    boxes += [" ".join(re.findall(r"<div>(.*?)</div>", last)).replace("<b>", "**").replace("</b>", "**").replace(" **Stream", "\u2003|\u2003**Stream")]
    for i, text in enumerate(boxes):
        p = add_text(doc.add_paragraph(), text, 11, font="Times New Roman")
        f = p.paragraph_format
        p.alignment, f.left_indent, f.right_indent, f.keep_with_next = WD_ALIGN_PARAGRAPH.CENTER, Cm(1.5), Cm(1.5), True
        f.space_after = Pt(0)
        ppr = p._p.get_or_add_pPr()
        edges = [(e, 6, "000000") for e in ("top", "left", "bottom", "right")]
        box = OxmlElement("w:pBdr")
        for e, size, color in edges:
            x = OxmlElement(f"w:{e}")
            for k, v in (("val", "single"), ("sz", str(size)), ("space", "4"), ("color", color)):
                x.set(qn(f"w:{k}"), v)
            box.append(x)
        ppr.insert_element_before(box, "w:shd", "w:tabs", "w:spacing", "w:ind", "w:jc", "w:rPr")
        arrow = doc.add_paragraph("↓" if i < len(boxes) - 1 else "")
        arrow.alignment, arrow.paragraph_format.space_after, arrow.paragraph_format.keep_with_next = WD_ALIGN_PARAGRAPH.CENTER, Pt(0), True


footer = page.footer.paragraphs[0]
footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = footer.add_run()
for kind, text in (("begin", None), (None, "PAGE"), ("end", None)):
    e = OxmlElement("w:fldChar" if kind else "w:instrText")
    if kind:
        e.set(qn("w:fldCharType"), kind)
    else:
        e.text = text
    run._r.append(e)

lines = re.sub(r"<!--.*?-->\n?", "", (HERE / "report.md").read_text()).split("\n")
i = 0
while i < len(lines):
    line = lines[i]
    block = [line]
    if line.startswith("|"):
        while i + 1 < len(lines) and lines[i + 1].startswith("|"):
            i += 1
            block.append(lines[i])
        add_table(block)
    elif line.startswith("<div"):
        while lines[i] != "</div>":
            i += 1
            block.append(lines[i])
        if "flow" in line:
            add_flow(block[1:-1])
        else:
            for text in block[1:-1]:
                p = add_text(doc.add_paragraph(), text.replace("<br>", ""), 12)
                p.alignment = WD_ALIGN_PARAGRAPH.CENTER
                p.paragraph_format.space_after = Pt(1)
            p.paragraph_format.space_after = Pt(14)
    elif line.startswith("```"):
        while not lines[i + 1].startswith("```"):
            i += 1
            p = doc.add_paragraph()
            p.paragraph_format.space_after = Pt(0)
            r = p.add_run(lines[i])
            r.font.name, r.font.size = "Courier New", Pt(10)
        i += 1
        p.paragraph_format.space_after = Pt(8)
    elif line.startswith("!["):
        doc.add_picture(str(HERE / re.search(r"\((.+?)\)", line)[1]), width=Cm(15 if "dashboard" in line else WIDTH))
        p = doc.paragraphs[-1]
        p.alignment, p.paragraph_format.keep_with_next = WD_ALIGN_PARAGRAPH.CENTER, True
        doc.inline_shapes[-1]._inline.docPr.set("descr", re.search(r"\[(.+?)\]", line)[1])
    elif line.startswith("# "):
        doc.add_paragraph(line[2:], style="Title")
    elif line.startswith("#"):
        doc.add_paragraph(line.lstrip("# "), style="Heading 1" if line.startswith("## ") else "Heading 2")
    elif re.match(r"- ", line):
        add_text(doc.add_paragraph(style="List Bullet"), line[2:])
    elif re.match(r"\d+\. ", line):
        add_text(doc.add_paragraph(style="List Number"), line.split(". ", 1)[1])
    elif line.strip():
        add_text(doc.add_paragraph(), line, 10.5 if line.startswith("*") and not line.startswith("**") else None)
        if re.match(r"\[\d+\] ", line):
            f = doc.paragraphs[-1].paragraph_format
            f.left_indent, f.first_line_indent = Cm(0.8), Cm(-0.8)
    i += 1
for p, q in zip(doc.paragraphs, doc.paragraphs[1:]):
    if p.text.endswith(":") or q.style.name == "List Number":
        p.paragraph_format.keep_with_next = True
doc.core_properties.title = "Graph-Based Anti-Money Laundering Transaction Monitoring on a Big Data Lakehouse"
doc.core_properties.author = "Abdul Basit and Ibrahim Zuberi"
doc.save(HERE / "report.docx")
