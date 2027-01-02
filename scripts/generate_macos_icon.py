#!/usr/bin/env python3
"""Generate macOS iconset PNGs and DMG background PNG with zero external dependencies."""

import argparse
import math
import os
import struct
import zlib

ICONSET_SPECS = [
    ("icon_16x16.png", 16),
    ("icon_16x16@2x.png", 32),
    ("icon_32x32.png", 32),
    ("icon_32x32@2x.png", 64),
    ("icon_128x128.png", 128),
    ("icon_128x128@2x.png", 256),
    ("icon_256x256.png", 256),
    ("icon_256x256@2x.png", 512),
    ("icon_512x512.png", 512),
    ("icon_512x512@2x.png", 1024),
]

DMG_WIDTH = 660
DMG_HEIGHT = 400


def _clamp01(v: float) -> float:
    if v <= 0.0:
        return 0.0
    if v >= 1.0:
        return 1.0
    return v


def _smoothstep(edge0: float, edge1: float, x: float) -> float:
    t = _clamp01((x - edge0) / (edge1 - edge0))
    return t * t * (3.0 - 2.0 * t)


def _lerp(a: float, b: float, t: float) -> float:
    return a + (b - a) * t


def _blend_over(
    dst_r: float,
    dst_g: float,
    dst_b: float,
    dst_a: float,
    src_r: float,
    src_g: float,
    src_b: float,
    src_a: float,
):
    out_a = src_a + dst_a * (1.0 - src_a)
    if out_a <= 1e-6:
        return 0.0, 0.0, 0.0, 0.0
    out_r = (src_r * src_a + dst_r * dst_a * (1.0 - src_a)) / out_a
    out_g = (src_g * src_a + dst_g * dst_a * (1.0 - src_a)) / out_a
    out_b = (src_b * src_a + dst_b * dst_a * (1.0 - src_a)) / out_a
    return out_r, out_g, out_b, out_a


def _sd_rounded_box(px: float, py: float, cx: float, cy: float, hx: float, hy: float, r: float) -> float:
    qx = abs(px - cx) - hx + r
    qy = abs(py - cy) - hy + r
    ox = max(qx, 0.0)
    oy = max(qy, 0.0)
    return math.hypot(ox, oy) + min(max(qx, qy), 0.0) - r


def _sd_segment(px: float, py: float, ax: float, ay: float, bx: float, by: float) -> float:
    pax = px - ax
    pay = py - ay
    bax = bx - ax
    bay = by - ay
    denom = bax * bax + bay * bay
    h = 0.0 if denom == 0.0 else _clamp01((pax * bax + pay * bay) / denom)
    return math.hypot(pax - bax * h, pay - bay * h)


def _sd_spark(px: float, py: float, cx: float, cy: float, size: float) -> float:
    """Crisp 4-point concave astroid spark using superellipse-like distance."""
    dx = abs(px - cx) / size
    dy = abs(py - cy) / size
    # Astroid curve: (x^0.55 + y^0.55)^(1/0.55) <= 1 yields clean pinched 4-point star
    p = 0.56
    val = (dx ** p + dy ** p) ** (1.0 / p)
    return (val - 1.0) * size * 0.55


def _accent_color(x: float, y: float):
    # Diagonal lavender (#d2c6ff -> #b9a7ff -> #7762d0)
    t = _clamp01((x - 0.25) * 0.65 + (y - 0.22) * 0.72)
    if t < 0.35:
        u = t / 0.35
        return (
            _lerp(210.0, 185.0, u),
            _lerp(198.0, 167.0, u),
            _lerp(255.0, 255.0, u),
        )
    u = (t - 0.35) / 0.65
    return (
        _lerp(185.0, 119.0, u),
        _lerp(167.0, 98.0, u),
        _lerp(255.0, 208.0, u),
    )


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)


def _write_png(path: str, width: int, height: int, rgba_bytes: bytes) -> None:
    expected = width * height * 4
    if len(rgba_bytes) != expected:
        raise ValueError(f"RGBA buffer length mismatch: {len(rgba_bytes)} != {expected}")
    raw = bytearray()
    stride = width * 4
    for y in range(height):
        raw.append(0)  # filter type 0 (None)
        offset = y * stride
        raw.extend(rgba_bytes[offset : offset + stride])
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0)
    idat = zlib.compress(bytes(raw), level=6)
    encoded = (
        b"\x89PNG\r\n\x1a\n"
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", idat)
        + _png_chunk(b"IEND", b"")
    )
    with open(path, "wb") as f:
        f.write(encoded)


def _sample_icon_pixel(nx: float, ny: float, aa: float):
    """Evaluate icon RGBA (0..255 floats) at normalized coordinates [0, 1]."""
    # Outer squircle (matches macOS icon grid padding: 92/1024)
    sd_bg = _sd_rounded_box(nx, ny, 0.5, 0.5, 0.41, 0.41, 0.185)
    bg_cov = _smoothstep(aa, -aa, sd_bg)

    if bg_cov <= 0.0:
        # Very soft drop shadow beneath icon card
        sd_shadow = _sd_rounded_box(nx, ny, 0.5, 0.514, 0.405, 0.405, 0.185)
        if sd_shadow < 0.045:
            sh = (1.0 - _clamp01(sd_shadow / 0.045)) ** 2 * 0.28
            return 0.0, 0.0, 0.0, sh * 255.0
        return 0.0, 0.0, 0.0, 0.0

    # Base obsidian gradient (#1b1c24 -> #0d0e12)
    gt = _clamp01((nx * 0.45 + ny * 0.55))
    r = _lerp(27.0, 13.0, gt)
    g = _lerp(28.0, 14.0, gt)
    b = _lerp(36.0, 18.0, gt)
    a = bg_cov

    # Soft violet radial glow behind emblem
    glow_d = math.hypot((nx - 0.5) * 1.05, (ny - 0.43) * 1.08)
    glow = math.exp(-glow_d * glow_d * 10.5) * 0.30
    if glow > 0.001:
        r, g, b, a = _blend_over(r, g, b, a, 165.0, 142.0, 248.0, glow * bg_cov)

    # Subtle inner border rim highlight
    rim_band = 1.0 - _smoothstep(0.0, 0.009 + aa, abs(sd_bg + 0.006))
    if rim_band > 0.001:
        rim_alpha = rim_band * _lerp(0.38, 0.10, ny) * bg_cov
        r, g, b, a = _blend_over(r, g, b, a, 185.0, 167.0, 255.0, rim_alpha)

    # Subtle ambient glow under the 'a' emblem
    emblem_ring_d = abs(math.hypot(nx - 0.474, ny - 0.530) - 0.172) - 0.037
    emblem_stem_d = _sd_segment(nx, ny, 0.646, 0.395, 0.646, 0.665) - 0.037
    emblem_d = min(emblem_ring_d, emblem_stem_d)

    if emblem_d > 0.0 and emblem_d < 0.095:
        eglow = math.exp(-(emblem_d * emblem_d) / (0.042 * 0.042)) * 0.22 * bg_cov
        r, g, b, a = _blend_over(r, g, b, a, 165.0, 140.0, 255.0, eglow)

    # Crisp geometric 'a' glyph (ring + right vertical stem)
    emblem_cov = _smoothstep(aa, -aa, emblem_d) * bg_cov
    if emblem_cov > 0.001:
        ar, ag, ab = _accent_color(nx, ny)
        # Subtle top-left sheen along the stroke
        sheen = math.exp(-((nx - 0.38) ** 2 + (ny - 0.38) ** 2) * 14.0) * 0.18
        ar = _lerp(ar, 250.0, sheen)
        ag = _lerp(ag, 248.0, sheen)
        ab = _lerp(ab, 255.0, sheen)
        r, g, b, a = _blend_over(r, g, b, a, ar, ag, ab, emblem_cov)

    # 4-point spark accent in upper-right corner of glyph
    spark_d = _sd_spark(nx, ny, 0.688, 0.304, 0.078)
    if spark_d > 0.0 and spark_d < 0.065:
        sglow = math.exp(-(spark_d * spark_d) / (0.028 * 0.028)) * 0.35 * bg_cov
        r, g, b, a = _blend_over(r, g, b, a, 210.0, 198.0, 255.0, sglow)

    spark_cov = _smoothstep(aa, -aa, spark_d) * bg_cov
    if spark_cov > 0.001:
        r, g, b, a = _blend_over(r, g, b, a, 232.0, 224.0, 255.0, spark_cov)

    return r, g, b, a * 255.0


def render_icon(size: int) -> bytes:
    """Render an RGBA icon buffer at the given pixel size."""
    buf = bytearray(size * size * 4)
    # 2x2 supersampling for small icons improves legibility; analytical SDF smooths larger ones.
    sub = 2 if size <= 64 else 1
    aa = max(0.0018, 0.85 / size)
    inv_size = 1.0 / size
    idx = 0
    for y in range(size):
        for x in range(size):
            if sub == 1:
                r, g, b, a = _sample_icon_pixel((x + 0.5) * inv_size, (y + 0.5) * inv_size, aa)
            else:
                sr = sg = sb = sa = 0.0
                for sy in (0.25, 0.75):
                    for sx in (0.25, 0.75):
                        pr, pg, pb, pa = _sample_icon_pixel(
                            (x + sx) * inv_size, (y + sy) * inv_size, aa * 0.8
                        )
                        w = pa / 255.0
                        sr += pr * w
                        sg += pg * w
                        sb += pb * w
                        sa += pa
                avg_a = sa * 0.25
                if avg_a > 1e-4:
                    inv_w = 1.0 / (sa / 255.0)
                    r, g, b, a = sr * inv_w, sg * inv_w, sb * inv_w, avg_a
                else:
                    r = g = b = a = 0.0
            buf[idx] = max(0, min(255, int(round(r))))
            buf[idx + 1] = max(0, min(255, int(round(g))))
            buf[idx + 2] = max(0, min(255, int(round(b))))
            buf[idx + 3] = max(0, min(255, int(round(a))))
            idx += 4
    return bytes(buf)


def render_dmg_background(width: int = DMG_WIDTH, height: int = DMG_HEIGHT) -> bytes:
    """Render a 660x400 dark branded DMG installer background."""
    buf = bytearray(width * height * 4)
    left_cx, slot_cy = 175.0, 195.0
    right_cx = 485.0
    mid_x = 330.0
    aa = 0.85

    idx = 0
    for y in range(height):
        ny = y / float(height - 1)
        for x in range(width):
            nx = x / float(width - 1)
            # Base dark background gradient: #101114 -> #191a1d
            grad = _clamp01(ny * 0.78 + nx * 0.22)
            r = _lerp(16.0, 25.0, grad)
            g = _lerp(17.0, 26.0, grad)
            b = _lerp(20.0, 29.0, grad)
            a = 1.0

            # Subtle wide violet glow behind the center flow
            glow_center = math.hypot((x - mid_x) / 210.0, (y - slot_cy) / 145.0)
            gc = math.exp(-glow_center * glow_center * 1.9) * 0.16
            if gc > 0.001:
                r, g, b, a = _blend_over(r, g, b, a, 128.0, 106.0, 224.0, gc)

            # Faint lavender halo under the app icon slot (left) and Applications slot (right)
            glow_l = math.hypot((x - left_cx) / 92.0, (y - slot_cy) / 92.0)
            gl = math.exp(-glow_l * glow_l * 2.2) * 0.11
            if gl > 0.001:
                r, g, b, a = _blend_over(r, g, b, a, 185.0, 167.0, 255.0, gl)

            glow_r = math.hypot((x - right_cx) / 92.0, (y - slot_cy) / 92.0)
            gr = math.exp(-glow_r * glow_r * 2.2) * 0.06
            if gr > 0.001:
                r, g, b, a = _blend_over(r, g, b, a, 185.0, 167.0, 255.0, gr)

            # Soft rounded pedestals behind the two icon drop zones
            for slot_x, fill_alpha, border_alpha in (
                (left_cx, 0.045, 0.16),
                (right_cx, 0.035, 0.11),
            ):
                sd_slot = _sd_rounded_box(x + 0.5, y + 0.5, slot_x, slot_cy, 68.0, 68.0, 24.0)
                if sd_slot < 2.0:
                    fill_cov = _smoothstep(aa, -aa, sd_slot)
                    if fill_cov > 0.001:
                        r, g, b, a = _blend_over(r, g, b, a, 225.0, 220.0, 255.0, fill_cov * fill_alpha)
                    ring = 1.0 - _smoothstep(0.0, 1.35, abs(sd_slot + 0.5))
                    if ring > 0.001:
                        r, g, b, a = _blend_over(r, g, b, a, 185.0, 167.0, 255.0, ring * border_alpha)

            # Crisp vector arrow / chevron from left slot toward right slot
            shaft_d = _sd_segment(x + 0.5, y + 0.5, 286.0, slot_cy, 370.0, slot_cy) - 1.9
            head_top_d = _sd_segment(x + 0.5, y + 0.5, 355.0, slot_cy - 14.0, 371.0, slot_cy) - 1.9
            head_bot_d = _sd_segment(x + 0.5, y + 0.5, 355.0, slot_cy + 14.0, 371.0, slot_cy) - 1.9
            arrow_d = min(shaft_d, head_top_d, head_bot_d)
            if arrow_d < 10.0:
                if arrow_d > 0.0:
                    aglow = math.exp(-(arrow_d * arrow_d) / 28.0) * 0.22
                    r, g, b, a = _blend_over(r, g, b, a, 185.0, 167.0, 255.0, aglow)
                acov = _smoothstep(aa, -aa, arrow_d)
                if acov > 0.001:
                    at = _clamp01((x - 286.0) / 86.0)
                    ar = _lerp(119.0, 214.0, at)
                    ag = _lerp(98.0, 202.0, at)
                    ab = _lerp(208.0, 255.0, at)
                    r, g, b, a = _blend_over(r, g, b, a, ar, ag, ab, acov * 0.92)

            # Minimal spark brand emblem centered above arrow
            spark_d = _sd_spark(x + 0.5, y + 0.5, mid_x, 76.0, 16.0)
            if spark_d < 8.0:
                if spark_d > 0.0:
                    sglow = math.exp(-(spark_d * spark_d) / 20.0) * 0.22
                    r, g, b, a = _blend_over(r, g, b, a, 185.0, 167.0, 255.0, sglow)
                scov = _smoothstep(aa, -aa, spark_d)
                if scov > 0.001:
                    r, g, b, a = _blend_over(r, g, b, a, 206.0, 192.0, 255.0, scov * 0.85)

            # Subtle minimal hairline accent bar near bottom
            if 350 <= y <= 352 and 250 <= x <= 410:
                line_fade = 1.0 - abs((x - mid_x) / 80.0)
                line_cov = _smoothstep(1.2, 0.0, abs(y - 351.0))
                r, g, b, a = _blend_over(r, g, b, a, 185.0, 167.0, 255.0, line_fade * line_cov * 0.24)

            buf[idx] = max(0, min(255, int(round(r))))
            buf[idx + 1] = max(0, min(255, int(round(g))))
            buf[idx + 2] = max(0, min(255, int(round(b))))
            buf[idx + 3] = 255
            idx += 4
    return bytes(buf)


def _paeth_predictor(a: int, b: int, c: int) -> int:
    p = a + b - c
    pa = abs(p - a)
    pb = abs(p - b)
    pc = abs(p - c)
    if pa <= pb and pa <= pc:
        return a
    if pb <= pc:
        return b
    return c


def verify_transparent_corners(path: str) -> None:
    """Verify an 8-bit non-interlaced RGBA PNG has alpha == 0 at all four corners."""
    with open(path, "rb") as f:
        data = f.read()
    if data[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError(f"{path}: not a valid PNG file")

    pos = 8
    ihdr = None
    idat = bytearray()
    while pos + 8 <= len(data):
        length = struct.unpack(">I", data[pos : pos + 4])[0]
        ctype = data[pos + 4 : pos + 8]
        chunk_start = pos + 8
        chunk_end = chunk_start + length
        if chunk_end + 4 > len(data):
            raise ValueError(f"{path}: truncated PNG chunk {ctype!r}")
        cdata = data[chunk_start:chunk_end]
        pos = chunk_end + 4
        if ctype == b"IHDR":
            ihdr = struct.unpack(">IIBBBBB", cdata)
        elif ctype == b"IDAT":
            idat.extend(cdata)
        elif ctype == b"IEND":
            break

    if ihdr is None:
        raise ValueError(f"{path}: missing IHDR chunk")
    width, height, bit_depth, color_type, compression, filter_method, interlace = ihdr
    if bit_depth != 8 or color_type != 6 or compression != 0 or filter_method != 0 or interlace != 0:
        raise ValueError(
            f"{path}: expected 8-bit non-interlaced RGBA PNG "
            f"(got bit_depth={bit_depth}, color_type={color_type}, interlace={interlace})"
        )

    bpp = 4
    stride = width * bpp
    raw = zlib.decompress(bytes(idat))
    expected_len = height * (1 + stride)
    if len(raw) != expected_len:
        raise ValueError(f"{path}: unexpected decompressed size {len(raw)} != {expected_len}")

    prev_row = bytearray(stride)
    cur_row = bytearray(stride)
    corner_alphas = {}
    offset = 0
    for y in range(height):
        filt = raw[offset]
        offset += 1
        scan = raw[offset : offset + stride]
        offset += stride
        if filt == 0:
            cur_row[:] = scan
        elif filt == 1:
            for i in range(stride):
                left = cur_row[i - bpp] if i >= bpp else 0
                cur_row[i] = (scan[i] + left) & 0xFF
        elif filt == 2:
            for i in range(stride):
                cur_row[i] = (scan[i] + prev_row[i]) & 0xFF
        elif filt == 3:
            for i in range(stride):
                left = cur_row[i - bpp] if i >= bpp else 0
                up = prev_row[i]
                cur_row[i] = (scan[i] + ((left + up) >> 1)) & 0xFF
        elif filt == 4:
            for i in range(stride):
                left = cur_row[i - bpp] if i >= bpp else 0
                up = prev_row[i]
                up_left = prev_row[i - bpp] if i >= bpp else 0
                cur_row[i] = (scan[i] + _paeth_predictor(left, up, up_left)) & 0xFF
        else:
            raise ValueError(f"{path}: unsupported PNG filter type {filt} at row {y}")

        if y == 0:
            corner_alphas["top-left"] = cur_row[3]
            corner_alphas["top-right"] = cur_row[stride - 1]
        if y == height - 1:
            corner_alphas["bottom-left"] = cur_row[3]
            corner_alphas["bottom-right"] = cur_row[stride - 1]
        prev_row, cur_row = cur_row, prev_row

    opaque = {k: v for k, v in corner_alphas.items() if v != 0}
    if opaque:
        raise ValueError(f"{path}: corners must be transparent (alpha=0), got {opaque}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate a2all macOS iconset and DMG background PNGs.")
    parser.add_argument("--out", help="Output directory for a2all.iconset/ and dmg-background.png")
    parser.add_argument("--verify-png", help="Verify an 8-bit RGBA PNG has transparent corners (alpha=0)")
    args = parser.parse_args()

    if not args.out and not args.verify_png:
        parser.error("at least one of --out or --verify-png is required")

    if args.verify_png:
        verify_transparent_corners(args.verify_png)
        print(f"Verified transparent corners for {args.verify_png}")

    if args.out:
        out_dir = os.path.abspath(args.out)
        iconset_dir = os.path.join(out_dir, "a2all.iconset")
        os.makedirs(iconset_dir, exist_ok=True)

        # Render each unique dimension once and reuse for @1x/@2x duplicates.
        rendered_cache = {}
        for filename, size in ICONSET_SPECS:
            if size not in rendered_cache:
                rendered_cache[size] = render_icon(size)
            _write_png(os.path.join(iconset_dir, filename), size, size, rendered_cache[size])

        dmg_bg_path = os.path.join(out_dir, "dmg-background.png")
        _write_png(dmg_bg_path, DMG_WIDTH, DMG_HEIGHT, render_dmg_background(DMG_WIDTH, DMG_HEIGHT))

        print(f"Generated {len(ICONSET_SPECS)} iconset PNGs in {iconset_dir}")
        print(f"Generated DMG background ({DMG_WIDTH}x{DMG_HEIGHT}) at {dmg_bg_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
