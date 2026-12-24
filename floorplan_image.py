MAX_IMAGE_BYTES = 10_000_000


class ImageTooLarge(Exception):
    pass


def image_type(data: bytes) -> str | None:
    """From the content, not the name. SVG is refused: it can carry scripts."""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


async def read_limited(chunks, limit: int) -> bytes:
    data = bytearray()
    async for chunk in chunks:
        data += chunk
        if len(data) > limit:
            raise ImageTooLarge
    return bytes(data)
