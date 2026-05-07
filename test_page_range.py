from pathlib import Path
from docling.document_converter import DocumentConverter

PDF = Path(r"book_pipeline\data\inputs\Angela Duckworth - GRIT The Power of Passion and Perseverancei.pdf")

converter = DocumentConverter()

tests = [
    ("1-based first page", (1, 1)),
    ("0-based first page", (0, 0)),
    ("1-based last page", (200, 200)),
    ("0-based last page", (199, 199)),
]

for label, pr in tests:
    try:
        res = converter.convert(str(PDF), page_range=pr)
        # If it succeeds, show how much text we got
        md = res.document.export_to_markdown()
        sample = (md[:200] + " ...") if md else "<empty>"
        print(f"✅ {label}: page_range={pr} -> OK, sample: {sample}")
    except Exception as e:
        print(f"❌ {label}: page_range={pr} -> FAIL ({type(e).__name__}: {e})")