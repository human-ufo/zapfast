//! Vector-painted pairing QR code for sharp output at any zoom.

use egui::{Color32, Rect, Ui, pos2, vec2};

/// QR quiet-zone width in modules (ISO/IEC 18004 standard).
const QUIET: usize = 4;

pub struct Qr {
    width: usize,
    dark: Vec<bool>,
}

impl Qr {
    pub fn encode(text: &str) -> Option<Self> {
        let code = qrcode::QrCode::new(text.as_bytes()).ok()?;
        let width = code.width();
        let dark = code
            .to_colors()
            .into_iter()
            .map(|color| color == qrcode::Color::Dark)
            .collect();
        Some(Self { width, dark })
    }

    /// Paints the largest centered code that fits `rect`, including a white quiet zone.
    pub fn paint(&self, ui: &Ui, rect: Rect, dark: Color32, light: Color32) {
        let total = self.width + 2 * QUIET;
        // Use whole device pixels per module to avoid seams.
        let ppp = ui.ctx().pixels_per_point();
        let module = ((rect.width().min(rect.height()) / total as f32) * ppp).floor() / ppp;
        if module <= 0.0 {
            return;
        }
        let side = module * total as f32;
        let origin = rect.center() - vec2(side, side) / 2.0;
        let painter = ui.painter();
        painter.rect_filled(Rect::from_min_size(origin, vec2(side, side)), 4.0, light);
        let content = origin + vec2(module, module) * QUIET as f32;
        for y in 0..self.width {
            let mut x = 0;
            while x < self.width {
                if !self.dark[y * self.width + x] {
                    x += 1;
                    continue;
                }
                let start = x;
                while x < self.width && self.dark[y * self.width + x] {
                    x += 1;
                }
                let min = content + vec2(start as f32 * module, y as f32 * module);
                let max = pos2(min.x + (x - start) as f32 * module, min.y + module);
                painter.rect_filled(Rect::from_min_max(min, max), 0.0, dark);
            }
        }
    }

    fn is_dark_with_quiet(&self, x: usize, y: usize, quiet: usize) -> bool {
        if x < quiet || y < quiet || x >= quiet + self.width || y >= quiet + self.width {
            return false;
        }
        self.dark[(y - quiet) * self.width + (x - quiet)]
    }

    /// Renders the QR code using UTF-8 half-block characters for terminal display.
    ///
    /// When `ansi` is true, each line uses black foreground on bright-white background
    /// (`\x1b[30;107m`) so scanners see crisp high contrast regardless of terminal theme.
    /// When `ansi` is false, light modules are drawn as solid blocks for dark terminals.
    pub fn render_terminal(&self, ansi: bool) -> String {
        let total = self.width + 2 * QUIET;
        let mut out = String::new();
        for y in (0..total).step_by(2) {
            if ansi {
                out.push_str("\x1b[30;107m");
            }
            for x in 0..total {
                let top = self.is_dark_with_quiet(x, y, QUIET);
                let bot = if y + 1 < total {
                    self.is_dark_with_quiet(x, y + 1, QUIET)
                } else {
                    false
                };
                let ch = if ansi {
                    match (top, bot) {
                        (true, true) => '\u{2588}',
                        (true, false) => '\u{2580}',
                        (false, true) => '\u{2584}',
                        (false, false) => ' ',
                    }
                } else {
                    match (top, bot) {
                        (false, false) => '\u{2588}',
                        (false, true) => '\u{2580}',
                        (true, false) => '\u{2584}',
                        (true, true) => ' ',
                    }
                };
                out.push(ch);
            }
            if ansi {
                out.push_str("\x1b[0m");
            }
            out.push('\n');
        }
        out
    }

    /// Encodes the QR code as an 8-bit grayscale PNG with a 4-module white quiet zone.
    pub fn encode_png(&self, scale: u32) -> Result<Vec<u8>, String> {
        let scale = scale.clamp(1, 32) as usize;
        let total = self.width + 2 * QUIET;
        let side = total
            .checked_mul(scale)
            .ok_or_else(|| "QR image dimensions overflowed".to_owned())?;
        let side_u32 =
            u32::try_from(side).map_err(|_| "QR image dimensions overflowed".to_owned())?;
        let pixel_count = side
            .checked_mul(side)
            .ok_or_else(|| "QR image buffer overflowed".to_owned())?;
        let mut pixels = vec![255u8; pixel_count];
        for y in 0..self.width {
            for x in 0..self.width {
                if !self.dark[y * self.width + x] {
                    continue;
                }
                let py0 = (QUIET + y) * scale;
                let px0 = (QUIET + x) * scale;
                for dy in 0..scale {
                    let row = (py0 + dy) * side + px0;
                    pixels[row..row + scale].fill(0u8);
                }
            }
        }
        use image::ImageEncoder;
        let mut out = Vec::new();
        let encoder = image::codecs::png::PngEncoder::new(&mut out);
        encoder
            .write_image(&pixels, side_u32, side_u32, image::ExtendedColorType::L8)
            .map_err(|error| format!("Failed encoding PNG data: {error}"))?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_a_linking_string() {
        let qr = Qr::encode("2@abcdefghijklmnopqrstuvwxyz,ABCDEFGHIJKLMNOPQRSTUVWXYZ,0123456789,=")
            .expect("encodes");
        assert!(qr.width >= 21);
        assert_eq!(qr.dark.len(), qr.width * qr.width);
        // The finder-pattern corner is always dark.
        assert!(qr.dark[0]);
    }

    #[test]
    fn renders_terminal_half_blocks_and_png() {
        let qr =
            Qr::encode("https://wa.me/settings/linked_devices#test-qr-payload").expect("encodes");
        let total = qr.width + 2 * QUIET;
        let expected_rows = total.div_ceil(2);

        let ansi = qr.render_terminal(true);
        assert!(ansi.contains("\x1b[30;107m"));
        assert!(ansi.contains("\x1b[0m"));
        assert_eq!(ansi.lines().count(), expected_rows);

        let plain = qr.render_terminal(false);
        assert!(!plain.contains("\x1b["));
        assert!(plain.contains('\u{2588}'));
        let plain_lines: Vec<&str> = plain.lines().collect();
        assert_eq!(plain_lines.len(), expected_rows);
        assert!(plain_lines.iter().all(|line| line.chars().count() == total));

        let png_bytes = qr.encode_png(6).expect("encodes png");
        assert!(png_bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
        let img = image::load_from_memory_with_format(&png_bytes, image::ImageFormat::Png)
            .expect("decodes png")
            .to_luma8();
        let expected = (total * 6) as u32;
        assert_eq!(img.width(), expected);
        assert_eq!(img.height(), expected);
        assert_eq!(img.get_pixel(0, 0).0[0], 255);
        assert_eq!(
            img.get_pixel((QUIET * 6) as u32, (QUIET * 6) as u32).0[0],
            0
        );

        // Scale clamping: 0 -> 1, 33 -> 32.
        let min_img = image::load_from_memory_with_format(
            &qr.encode_png(0).expect("scale 0 clamps"),
            image::ImageFormat::Png,
        )
        .expect("decodes clamped min");
        assert_eq!(min_img.width(), total as u32);
        let max_img = image::load_from_memory_with_format(
            &qr.encode_png(33).expect("scale 33 clamps"),
            image::ImageFormat::Png,
        )
        .expect("decodes clamped max");
        assert_eq!(max_img.width(), (total * 32) as u32);
    }
}
