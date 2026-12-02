use super::{StageResult, error};

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
pub(super) fn base64_encode(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for group in bytes.chunks(3) {
        let a = group[0];
        let b = group.get(1).copied().unwrap_or(0);
        let c = group.get(2).copied().unwrap_or(0);
        for byte in [
            ALPHABET[usize::from(a >> 2)],
            ALPHABET[usize::from(((a & 3) << 4) | (b >> 4))],
            if group.len() > 1 {
                ALPHABET[usize::from(((b & 15) << 2) | (c >> 6))]
            } else {
                b'='
            },
            if group.len() > 2 {
                ALPHABET[usize::from(c & 63)]
            } else {
                b'='
            },
        ] {
            encoded.push(char::from(byte));
        }
    }
    encoded
}
pub(super) fn base64_decode(text: &str) -> StageResult<Vec<u8>> {
    let input: Vec<_> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if input.len() % 4 != 0 {
        return Err(error("ValueError", "Invalid GitHub contents encoding"));
    }
    let mut bytes = Vec::with_capacity(input.len() / 4 * 3);
    for (index, group) in input.chunks_exact(4).enumerate() {
        let padding = if group[2] == b'=' {
            2
        } else {
            usize::from(group[3] == b'=')
        };
        if (padding > 0 && index + 1 != input.len() / 4) || (padding == 2 && group[3] != b'=') {
            return Err(error("ValueError", "Invalid GitHub contents encoding"));
        }
        let mut n = 0_u32;
        for (i, byte) in group.iter().enumerate() {
            let digit = if i >= 4 - padding {
                0
            } else {
                ALPHABET
                    .iter()
                    .position(|b| b == byte)
                    .ok_or_else(|| error("ValueError", "Invalid GitHub contents encoding"))?
                    as u32
            };
            n = (n << 6) | digit;
        }
        bytes.push((n >> 16) as u8);
        if padding < 2 {
            bytes.push((n >> 8) as u8);
        }
        if padding == 0 {
            bytes.push(n as u8);
        }
    }
    Ok(bytes)
}
