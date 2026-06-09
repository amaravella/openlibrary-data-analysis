"""Генерирует иконки расширения (тёмный квадрат со «строками субтитров»).

Запуск: python3 make_icons.py  — создаст icon16/48/128.png рядом со скриптом.
Без внешних зависимостей (PNG собирается вручную через zlib/struct).
"""
import os
import struct
import zlib

BG = (28, 31, 38)        # тёмный фон
BAR = (242, 244, 248)    # «строка субтитров»
ACCENT = (255, 209, 102) # выделенное слово


def make_png(size: int) -> bytes:
    radius = max(2, size // 5)
    rows = []
    for y in range(size):
        row = []
        for x in range(size):
            # скруглённые углы
            alpha = 255
            for cx, cy in ((radius, radius), (size - 1 - radius, radius),
                           (radius, size - 1 - radius),
                           (size - 1 - radius, size - 1 - radius)):
                corner_x = x < radius if cx == radius else x > size - 1 - radius
                corner_y = y < radius if cy == radius else y > size - 1 - radius
                if corner_x and corner_y:
                    if (x - cx) ** 2 + (y - cy) ** 2 > radius ** 2:
                        alpha = 0
            color = BG
            # две «строки субтитров» в нижней половине
            bar_h = max(1, size // 9)
            pad = max(1, size // 8)
            line1_y = int(size * 0.55)
            line2_y = int(size * 0.74)
            if line1_y <= y < line1_y + bar_h and pad <= x < size - pad:
                # в первой строке — «выделенное слово» по центру
                word_l = int(size * 0.40)
                word_r = int(size * 0.68)
                color = ACCENT if word_l <= x < word_r else BAR
            elif line2_y <= y < line2_y + bar_h and pad * 2 <= x < size - pad * 2:
                color = BAR
            row.append((color[0], color[1], color[2], alpha))
        rows.append(row)

    raw = b''.join(
        b'\x00' + bytes(v for px in row for v in px) for row in rows
    )

    def chunk(tag: bytes, data: bytes) -> bytes:
        c = tag + data
        return struct.pack('>I', len(data)) + c + struct.pack('>I', zlib.crc32(c))

    return (b'\x89PNG\r\n\x1a\n'
            + chunk(b'IHDR', struct.pack('>IIBBBBB', size, size, 8, 6, 0, 0, 0))
            + chunk(b'IDAT', zlib.compress(raw, 9))
            + chunk(b'IEND', b''))


if __name__ == '__main__':
    here = os.path.dirname(os.path.abspath(__file__))
    for size in (16, 48, 128):
        path = os.path.join(here, f'icon{size}.png')
        with open(path, 'wb') as f:
            f.write(make_png(size))
        print('written', path)
