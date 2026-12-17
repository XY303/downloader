//! 摘要计算。

use crate::Checksum;

pub(crate) enum Hasher {
    Sha256(sha2::Sha256),
    Sha512(sha2::Sha512),
    Md5(md5::Md5),
}

impl Hasher {
    pub(crate) fn for_checksum(checksum: &Checksum) -> Self {
        match checksum {
            Checksum::Sha256(_) => Self::Sha256(<sha2::Sha256 as sha2::Digest>::new()),
            Checksum::Sha512(_) => Self::Sha512(<sha2::Sha512 as sha2::Digest>::new()),
            Checksum::Md5(_) => Self::Md5(<md5::Md5 as md5::Digest>::new()),
        }
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha256(h) => sha2::Digest::update(h, data),
            Self::Sha512(h) => sha2::Digest::update(h, data),
            Self::Md5(h) => md5::Digest::update(h, data),
        }
    }

    pub(crate) fn finalize(self) -> Vec<u8> {
        match self {
            Self::Sha256(h) => sha2::Digest::finalize(h).to_vec(),
            Self::Sha512(h) => sha2::Digest::finalize(h).to_vec(),
            Self::Md5(h) => md5::Digest::finalize(h).to_vec(),
        }
    }
}

pub(crate) fn checksum_bytes(checksum: &Checksum) -> &[u8] {
    match checksum {
        Checksum::Sha256(v) => v,
        Checksum::Sha512(v) => v,
        Checksum::Md5(v) => v,
    }
}

pub(crate) fn checksum_label(checksum: &Checksum) -> String {
    let name = match checksum {
        Checksum::Sha256(_) => "sha256",
        Checksum::Sha512(_) => "sha512",
        Checksum::Md5(_) => "md5",
    };
    format!("{name}:{}", to_hex(checksum_bytes(checksum)))
}

pub(crate) fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = <sha2::Sha256 as sha2::Digest>::new();
    sha2::Digest::update(&mut h, data);
    let out = sha2::Digest::finalize(h);
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&out);
    bytes
}

pub(crate) fn to_hex(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(data.len() * 2);
    for b in data {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

pub(crate) fn from_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    s.as_bytes()
        .chunks(2)
        .map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_digests() {
        let mut h = Hasher::for_checksum(&Checksum::Sha256([0; 32]));
        h.update(b"abc");
        assert_eq!(
            to_hex(&h.finalize()),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let mut h = Hasher::for_checksum(&Checksum::Md5([0; 16]));
        h.update(b"abc");
        assert_eq!(to_hex(&h.finalize()), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(from_hex("00ff10").unwrap(), vec![0, 255, 16]);
        assert!(from_hex("0g").is_none());
    }
}
