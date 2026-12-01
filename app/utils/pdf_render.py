import os, sys
import pdfkit

CANDIDATES = [
    os.getenv("WKHTMLTOPDF_EXE", ""),
    r"C:\Program Files\wkhtmltopdf\bin\wkhtmltopdf.exe",
    r"C:\Program Files (x86)\wkhtmltopdf\bin\wkhtmltopdf.exe",
]

def _find_wkhtml() -> str | None:
    for p in CANDIDATES:
        if p and os.path.isfile(p):
            return p
    return None

def html_to_pdf_bytes(
    html: str,
    base_url: str | None = None,
    orientation: str = "Portrait",
    footer_left: str | None = None,
    footer_right: str | None = None,
) -> bytes:
    # Try WeasyPrint on non-Windows; your error is Windows-specific.
    if sys.platform != "win32":
        try:
            from weasyprint import HTML  # lazy import
            # Weasyprint orientation and @page footers are set in CSS.
            return HTML(string=html, base_url=base_url).write_pdf()
        except Exception:
            pass

    exe = _find_wkhtml()
    if not exe:
        raise RuntimeError("wkhtmltopdf not found. Set WKHTMLTOPDF_EXE or install to the default path.")
    cfg = pdfkit.configuration(wkhtmltopdf=exe)
    options = {
        "encoding": "UTF-8",
        "enable-local-file-access": None,  # allow CSS/assets
        "print-media-type": None,
        "quiet": None,
        "orientation": orientation,
        "margin-top": "14mm" if (footer_left or footer_right) else "10mm",
        "margin-right": "14mm" if (footer_left or footer_right) else "10mm",
        "margin-bottom": "18mm" if (footer_left or footer_right) else "10mm",
        "margin-left": "14mm" if (footer_left or footer_right) else "10mm",
    }
    if footer_left or footer_right:
        options["footer-font-name"] = "Arial"
        options["footer-font-size"] = "9"
        options["footer-spacing"] = "4"
        options["footer-line"] = None
        if footer_left:
            options["footer-left"] = footer_left
        if footer_right:
            options["footer-right"] = footer_right
    return pdfkit.from_string(html, False, configuration=cfg, options=options)
