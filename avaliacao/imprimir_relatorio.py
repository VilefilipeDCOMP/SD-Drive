import argparse
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import markdown

CSS = """
@page { size: A4; margin: 16mm 17mm 18mm; }
body { font: 10pt/1.46 "DejaVu Sans", sans-serif; color: #17273a; }
h1, h2, h3, th { color: #123b58; }
h1 { font-size: 23pt; margin: 0 0 12pt; letter-spacing: -.45pt; }
h2 { font-size: 15pt; margin: 18pt 0 6pt; border-bottom: 1pt solid #b8ccdb; padding-bottom: 3pt; }
h3 { font-size: 12pt; }
h1, h2, h3 { break-after: avoid; }
p { margin: 5pt 0; orphans: 3; widows: 3; }
table { width: 100%; border-collapse: collapse; font-size: 8.2pt; margin: 8pt 0; }
th, td { padding: 4.2pt 4pt; border-bottom: .65pt solid #d1dee5; vertical-align: top; }
th { text-align: left; background: #eaf2f7; }
tr { break-inside: avoid; }
thead { display: table-header-group; }
code { font-family: "DejaVu Sans Mono", monospace; font-size: .88em; overflow-wrap: anywhere; }
a { color: #185e86; text-decoration: underline; }
img { display: block; max-width: 100%; max-height: 235mm; margin: 4pt auto 8pt; object-fit: contain; }
p:has(img) { break-inside: avoid; }
"""

def imprimir(markdown_path):
    relatorio = Path(markdown_path).resolve()
    texto = relatorio.read_text().translate(str.maketrans({"–": "-", "—": "-", "‑": "-"}))
    corpo = markdown.markdown(texto, extensions=["tables"])
    with TemporaryDirectory(prefix="sdparte2-pdf-") as pasta:
        html = Path(pasta) / "relatorio.html"
        base = relatorio.parent.as_uri() + "/"
        html.write_text(f"""<!doctype html>
<html lang="pt-BR"><head><meta charset="utf-8"><base href="{base}">
<title>SD-Drive · relatório de avaliação</title><style>{CSS}</style></head>
<body>{corpo}</body></html>""")
        destino = relatorio.with_suffix(".pdf")
        subprocess.run(["chromium", "--headless", "--disable-extensions", "--disable-gpu",
                        "--no-pdf-header-footer", "--disable-background-networking", "--no-first-run",
                        "--no-default-browser-check", "--allow-file-access-from-files",
                        f"--user-data-dir={pasta}/perfil", f"--print-to-pdf={destino}", html.as_uri()],
                       check=True, timeout=60, capture_output=True)
    print(destino)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("relatorio", type=Path)
    imprimir(parser.parse_args().relatorio)
