"""Formatos aceitos. Conversão só é permitida dentro do mesmo tipo de mídia."""

SOURCES = {
    "video": {"mp4", "avi", "mov", "mkv", "webm", "flv", "wmv"},
    "audio": {"mp3", "wav", "ogg", "flac", "m4a", "aac"},
    "image": {"png", "jpg", "webp", "gif", "bmp", "tiff"},
}
TARGETS = {
    "video": {"mp4", "avi", "mov", "mkv", "webm"},
    "audio": {"mp3", "wav", "ogg", "flac", "m4a"},
    "image": {"png", "jpg", "webp", "gif", "bmp", "docx", "docx-ocr"},
}
# prioridade na fila (extra): imagens antes de áudio, áudio antes de vídeo
PRIORITY = {"image": 5, "audio": 3, "video": 1}


def normalize(ext: str) -> str:
    ext = ext.lower().lstrip(".")
    return {"jpeg": "jpg", "tif": "tiff"}.get(ext, ext)


def detect_type(ext: str):
    ext = normalize(ext)
    for media_type, exts in SOURCES.items():
        if ext in exts:
            return media_type
    return None


def output_ext(target: str) -> str:
    """Extensão real do arquivo gerado ('docx-ocr' também gera .docx)."""
    return "docx" if target.startswith("docx") else target
