"""Convert REPORT.md to REPORT.html (images resolved relative to the project).
Usage:  python tools\\build_report.py      then print the HTML to PDF (tools\\build_report.ps1)."""
import pathlib
import markdown

root = pathlib.Path(__file__).resolve().parent.parent
md = (root / "REPORT.md").read_text(encoding="utf-8")

# Python-Markdown needs a blank line before a list; GitHub does not. Insert one.
import re
out, in_code, prev = [], False, ""
for line in md.splitlines():
    if line.startswith("```"):
        in_code = not in_code
    is_item = re.match(r"^(\* |- |\d+\. )", line) is not None
    prev_item = re.match(r"^(\* |- |\d+\. |\s+)", prev) is not None
    if not in_code and is_item and prev.strip() and not prev_item:
        out.append("")
    out.append(line)
    prev = line
md = "\n".join(out)
body = markdown.markdown(md, extensions=["tables", "fenced_code"])

css = """
@page { size: A4; margin: 14mm 12mm; }
body { font-family: 'Segoe UI', Arial, sans-serif; font-size: 10.5pt; line-height: 1.45; color: #1d2733; }
h1 { font-size: 20pt; color: #1f3a5f; border-bottom: 3px solid #1f3a5f; padding-bottom: 4px; }
h2 { font-size: 15pt; color: #1f3a5f; border-bottom: 1px solid #9fb3c8; margin-top: 26px; page-break-before: always; }
h1 + p + hr + h2, hr + h2:first-of-type { page-break-before: avoid; }
h3 { font-size: 12pt; color: #2b4f7a; margin-top: 18px; }
table { border-collapse: collapse; margin: 8px 0 12px; font-size: 9.5pt; }
th, td { border: 1px solid #b8c4d0; padding: 3px 7px; vertical-align: top; }
th { background: #e8eef5; }
pre { background: #f5f7fa; border: 1px solid #d5dde6; border-radius: 4px; padding: 7px 9px;
      font-size: 6.6pt; line-height: 1.25; white-space: pre-wrap; word-break: break-all; page-break-inside: avoid; }
code { font-family: Consolas, 'Courier New', monospace; font-size: 8.8pt; background: #f1f4f8; padding: 0 2px; }
pre code { background: none; padding: 0; font-size: 6.6pt; }
img { max-width: 100%; border: 1px solid #c9d3dd; margin: 6px 0 10px; page-break-inside: avoid; display: block; }
hr { border: none; border-top: 1px solid #c9d3dd; }
"""
html = f"""<!DOCTYPE html><html><head><meta charset="utf-8">
<title>Chicago Food Inspections - Spark Lakehouse Report</title><style>{css}</style></head>
<body>{body}</body></html>"""
(root / "REPORT.html").write_text(html, encoding="utf-8")
print("written", root / "REPORT.html")
