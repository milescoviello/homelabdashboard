import asyncio
import unittest

from floorplan_image import ImageTooLarge, image_type, read_limited


async def stream(*chunks):
    for chunk in chunks:
        yield chunk


class FloorplanImage(unittest.TestCase):
    def test_the_type_comes_from_the_content(self):
        self.assertEqual(image_type(b"\x89PNG\r\n\x1a\n...."), "image/png")
        self.assertEqual(image_type(b"\xff\xd8\xff\xe0...."), "image/jpeg")
        self.assertEqual(image_type(b"RIFF\x10\x00\x00\x00WEBPVP8 "), "image/webp")

    def test_anything_else_is_refused(self):
        for data in (b"", b"<svg xmlns='http://www.w3.org/2000/svg'><script/></svg>", b"<html>", b"GIF89a", b"RIFF\x10\x00\x00\x00WAVE"):
            self.assertIsNone(image_type(data), data)

    def test_an_upload_stops_at_the_limit(self):
        self.assertEqual(asyncio.run(read_limited(stream(b"ab", b"cd"), 4)), b"abcd")
        with self.assertRaises(ImageTooLarge):
            asyncio.run(read_limited(stream(b"ab", b"cd", b"e"), 4))


if __name__ == "__main__":
    unittest.main()
