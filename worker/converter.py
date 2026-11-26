"""Conversão propriamente dita: FFmpeg (vídeo/áudio), Pillow (imagem) e python-docx (DOCX)."""
import io
import subprocess

from PIL import Image

from common.config import env

PIL_FORMATS = {"png": "PNG", "jpg": "JPEG", "webp": "WEBP", "gif": "GIF", "bmp": "BMP"}
OCR_LANG = env("OCR_LANG", "por+eng")

FFMPEG_ARGS = {
    "mp4":  ["-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2", "-c:v", "libx264", "-preset", "veryfast",
             "-pix_fmt", "yuv420p", "-c:a", "aac", "-movflags", "+faststart"],
    "webm": ["-c:v", "libvpx-vp9", "-deadline", "realtime", "-cpu-used", "8", "-c:a", "libopus"],
    "mp3":  ["-vn", "-codec:a", "libmp3lame", "-q:a", "2"],
    "ogg":  ["-vn", "-codec:a", "libvorbis"],
    "m4a":  ["-vn", "-codec:a", "aac"],
    "wav":  ["-vn"],
    "flac": ["-vn"],
}


def image_to_docx(src: str, dst: str, ocr: bool):
    """ocr=False: a imagem vira uma página do Word. ocr=True: o texto reconhecido vira parágrafos."""
    from docx import Document
    from docx.enum.text import WD_ALIGN_PARAGRAPH
    from docx.shared import Emu

    doc = Document()
    with Image.open(src) as im:
        im = im.convert("RGB")           # CMYK/transparência não abrem bem no Word
        if ocr:
            import pytesseract
            text = pytesseract.image_to_string(im, lang=OCR_LANG)
            if not text.strip():
                raise RuntimeError("OCR não encontrou texto na imagem")
            for line in text.splitlines():
                doc.add_paragraph(line)
        else:
            sec = doc.sections[0]
            max_w = sec.page_width - sec.left_margin - sec.right_margin
            max_h = sec.page_height - sec.top_margin - sec.bottom_margin
            w, h = im.size
            buf = io.BytesIO()
            im.save(buf, "JPEG", quality=95)
            buf.seek(0)
            par = doc.add_paragraph()
            par.alignment = WD_ALIGN_PARAGRAPH.CENTER
            par.add_run().add_picture(buf, width=Emu(int(min(max_w, max_h * w / h))))
    doc.save(dst)


def convert(src: str, dst: str, media_type: str, target: str, timeout: int = 1800):
    if media_type == "image":
        if target.startswith("docx"):
            image_to_docx(src, dst, ocr=(target == "docx-ocr"))
            return
        with Image.open(src) as im:
            fmt = PIL_FORMATS[target]
            if fmt in ("JPEG", "BMP") and im.mode != "RGB":
                im = im.convert("RGB")
            im.save(dst, fmt)
        return

    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", src,
           *FFMPEG_ARGS.get(target, []), dst]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg falhou: {proc.stderr[-500:]}")
