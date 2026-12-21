// SPDX-License-Identifier: Apache-2.0

//! HPACK canonical Huffman codec from RFC 7541 Appendix B.

use std::sync::OnceLock;

use bytes::BufMut;

const NONE: u16 = u16::MAX;

#[derive(Clone, Copy)]
struct Node {
    next: [u16; 2],
    symbol: Option<u16>,
}

impl Node {
    const EMPTY: Self = Self { next: [NONE; 2], symbol: None };
}

#[derive(Clone, Copy)]
struct Transition {
    node: u16,
    symbol: u16,
}

struct DecodeTable {
    transitions: Vec<[Transition; 16]>,
    accepts_padding: Vec<bool>,
}

pub(super) fn decode(input: &[u8]) -> Option<Vec<u8>> {
    let table = decode_table();
    let mut output = Vec::with_capacity(input.len().saturating_mul(8).div_ceil(5));
    let mut node = 0;

    for &byte in input {
        for nibble in [byte >> 4, byte & 0x0f] {
            let step = table.transitions[node][usize::from(nibble)];
            if step.node == NONE {
                return None;
            }
            if step.symbol != NONE {
                output.push(step.symbol as u8);
            }
            node = usize::from(step.node);
        }
    }
    table.accepts_padding[node].then_some(output)
}

pub(super) fn encode_into(input: &[u8], output: &mut impl BufMut) {
    let mut accumulator = 0_u64;
    let mut bits = 0_u8;
    for byte in input {
        let (length, code) = CODES[*byte as usize];
        accumulator = (accumulator << length) | u64::from(code);
        bits += length;
        // At most 31 bits are pending before adding a code of at most 30 bits.
        if bits >= 32 {
            bits -= 32;
            output.put_u32((accumulator >> bits) as u32);
            accumulator &= (1_u64 << bits) - 1;
        }
    }
    if bits != 0 {
        let bytes = bits.div_ceil(8);
        let padding = bytes * 8 - bits;
        let tail = ((accumulator << padding) | ((1_u64 << padding) - 1)).to_be_bytes();
        output.put_slice(&tail[tail.len() - usize::from(bytes)..]);
    }
}

pub(super) fn encoded_len(input: &[u8]) -> usize {
    input.iter().map(|byte| usize::from(CODES[*byte as usize].0)).sum::<usize>().div_ceil(8)
}

fn decode_table() -> &'static DecodeTable {
    static TABLE: OnceLock<DecodeTable> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut nodes = vec![Node::EMPTY];
        for (symbol, &(length, code)) in CODES.iter().enumerate() {
            let mut node = 0_usize;
            for shift in (0..length).rev() {
                let bit = ((code >> shift) & 1) as usize;
                let next = nodes[node].next[bit];
                if next == NONE {
                    let next = u16::try_from(nodes.len()).expect("HPACK Huffman tree is compact");
                    nodes[node].next[bit] = next;
                    nodes.push(Node::EMPTY);
                    node = usize::from(next);
                } else {
                    node = usize::from(next);
                }
            }
            debug_assert!(nodes[node].symbol.is_none());
            nodes[node].symbol = Some(symbol as u16);
        }
        let transitions = (0..nodes.len())
            .map(|start| std::array::from_fn(|nibble| transition(&nodes, start, nibble)))
            .collect();
        let mut accepts_padding = vec![false; nodes.len()];
        let mut node = 0;
        // A valid tail is empty or up to seven leading bits of EOS (all ones).
        for _ in 0..=7 {
            accepts_padding[node] = true;
            node = usize::from(nodes[node].next[1]);
        }
        DecodeTable { transitions, accepts_padding }
    })
}

fn transition(tree: &[Node], start: usize, nibble: usize) -> Transition {
    let mut node = start as u16;
    let mut symbol = NONE;
    for shift in (0..4).rev() {
        node = tree[usize::from(node)].next[(nibble >> shift) & 1];
        if node == NONE {
            break;
        }
        if let Some(decoded) = tree[usize::from(node)].symbol {
            if decoded == 256 {
                node = NONE;
                break;
            }
            // The shortest code is five bits, so a nibble can emit at most one symbol.
            symbol = decoded;
            node = 0;
        }
    }
    Transition { node, symbol }
}

// (bit length, code), indexed by octet; entry 256 is EOS.
const CODES: [(u8, u32); 257] = [
    (13, 0x1ff8),
    (23, 0x7fffd8),
    (28, 0xfffffe2),
    (28, 0xfffffe3),
    (28, 0xfffffe4),
    (28, 0xfffffe5),
    (28, 0xfffffe6),
    (28, 0xfffffe7),
    (28, 0xfffffe8),
    (24, 0xffffea),
    (30, 0x3ffffffc),
    (28, 0xfffffe9),
    (28, 0xfffffea),
    (30, 0x3ffffffd),
    (28, 0xfffffeb),
    (28, 0xfffffec),
    (28, 0xfffffed),
    (28, 0xfffffee),
    (28, 0xfffffef),
    (28, 0xffffff0),
    (28, 0xffffff1),
    (28, 0xffffff2),
    (30, 0x3ffffffe),
    (28, 0xffffff3),
    (28, 0xffffff4),
    (28, 0xffffff5),
    (28, 0xffffff6),
    (28, 0xffffff7),
    (28, 0xffffff8),
    (28, 0xffffff9),
    (28, 0xffffffa),
    (28, 0xffffffb),
    (6, 0x14),
    (10, 0x3f8),
    (10, 0x3f9),
    (12, 0xffa),
    (13, 0x1ff9),
    (6, 0x15),
    (8, 0xf8),
    (11, 0x7fa),
    (10, 0x3fa),
    (10, 0x3fb),
    (8, 0xf9),
    (11, 0x7fb),
    (8, 0xfa),
    (6, 0x16),
    (6, 0x17),
    (6, 0x18),
    (5, 0x0),
    (5, 0x1),
    (5, 0x2),
    (6, 0x19),
    (6, 0x1a),
    (6, 0x1b),
    (6, 0x1c),
    (6, 0x1d),
    (6, 0x1e),
    (6, 0x1f),
    (7, 0x5c),
    (8, 0xfb),
    (15, 0x7ffc),
    (6, 0x20),
    (12, 0xffb),
    (10, 0x3fc),
    (13, 0x1ffa),
    (6, 0x21),
    (7, 0x5d),
    (7, 0x5e),
    (7, 0x5f),
    (7, 0x60),
    (7, 0x61),
    (7, 0x62),
    (7, 0x63),
    (7, 0x64),
    (7, 0x65),
    (7, 0x66),
    (7, 0x67),
    (7, 0x68),
    (7, 0x69),
    (7, 0x6a),
    (7, 0x6b),
    (7, 0x6c),
    (7, 0x6d),
    (7, 0x6e),
    (7, 0x6f),
    (7, 0x70),
    (7, 0x71),
    (7, 0x72),
    (8, 0xfc),
    (7, 0x73),
    (8, 0xfd),
    (13, 0x1ffb),
    (19, 0x7fff0),
    (13, 0x1ffc),
    (14, 0x3ffc),
    (6, 0x22),
    (15, 0x7ffd),
    (5, 0x3),
    (6, 0x23),
    (5, 0x4),
    (6, 0x24),
    (5, 0x5),
    (6, 0x25),
    (6, 0x26),
    (6, 0x27),
    (5, 0x6),
    (7, 0x74),
    (7, 0x75),
    (6, 0x28),
    (6, 0x29),
    (6, 0x2a),
    (5, 0x7),
    (6, 0x2b),
    (7, 0x76),
    (6, 0x2c),
    (5, 0x8),
    (5, 0x9),
    (6, 0x2d),
    (7, 0x77),
    (7, 0x78),
    (7, 0x79),
    (7, 0x7a),
    (7, 0x7b),
    (15, 0x7ffe),
    (11, 0x7fc),
    (14, 0x3ffd),
    (13, 0x1ffd),
    (28, 0xffffffc),
    (20, 0xfffe6),
    (22, 0x3fffd2),
    (20, 0xfffe7),
    (20, 0xfffe8),
    (22, 0x3fffd3),
    (22, 0x3fffd4),
    (22, 0x3fffd5),
    (23, 0x7fffd9),
    (22, 0x3fffd6),
    (23, 0x7fffda),
    (23, 0x7fffdb),
    (23, 0x7fffdc),
    (23, 0x7fffdd),
    (23, 0x7fffde),
    (24, 0xffffeb),
    (23, 0x7fffdf),
    (24, 0xffffec),
    (24, 0xffffed),
    (22, 0x3fffd7),
    (23, 0x7fffe0),
    (24, 0xffffee),
    (23, 0x7fffe1),
    (23, 0x7fffe2),
    (23, 0x7fffe3),
    (23, 0x7fffe4),
    (21, 0x1fffdc),
    (22, 0x3fffd8),
    (23, 0x7fffe5),
    (22, 0x3fffd9),
    (23, 0x7fffe6),
    (23, 0x7fffe7),
    (24, 0xffffef),
    (22, 0x3fffda),
    (21, 0x1fffdd),
    (20, 0xfffe9),
    (22, 0x3fffdb),
    (22, 0x3fffdc),
    (23, 0x7fffe8),
    (23, 0x7fffe9),
    (21, 0x1fffde),
    (23, 0x7fffea),
    (22, 0x3fffdd),
    (22, 0x3fffde),
    (24, 0xfffff0),
    (21, 0x1fffdf),
    (22, 0x3fffdf),
    (23, 0x7fffeb),
    (23, 0x7fffec),
    (21, 0x1fffe0),
    (21, 0x1fffe1),
    (22, 0x3fffe0),
    (21, 0x1fffe2),
    (23, 0x7fffed),
    (22, 0x3fffe1),
    (23, 0x7fffee),
    (23, 0x7fffef),
    (20, 0xfffea),
    (22, 0x3fffe2),
    (22, 0x3fffe3),
    (22, 0x3fffe4),
    (23, 0x7ffff0),
    (22, 0x3fffe5),
    (22, 0x3fffe6),
    (23, 0x7ffff1),
    (26, 0x3ffffe0),
    (26, 0x3ffffe1),
    (20, 0xfffeb),
    (19, 0x7fff1),
    (22, 0x3fffe7),
    (23, 0x7ffff2),
    (22, 0x3fffe8),
    (25, 0x1ffffec),
    (26, 0x3ffffe2),
    (26, 0x3ffffe3),
    (26, 0x3ffffe4),
    (27, 0x7ffffde),
    (27, 0x7ffffdf),
    (26, 0x3ffffe5),
    (24, 0xfffff1),
    (25, 0x1ffffed),
    (19, 0x7fff2),
    (21, 0x1fffe3),
    (26, 0x3ffffe6),
    (27, 0x7ffffe0),
    (27, 0x7ffffe1),
    (26, 0x3ffffe7),
    (27, 0x7ffffe2),
    (24, 0xfffff2),
    (21, 0x1fffe4),
    (21, 0x1fffe5),
    (26, 0x3ffffe8),
    (26, 0x3ffffe9),
    (28, 0xffffffd),
    (27, 0x7ffffe3),
    (27, 0x7ffffe4),
    (27, 0x7ffffe5),
    (20, 0xfffec),
    (24, 0xfffff3),
    (20, 0xfffed),
    (21, 0x1fffe6),
    (22, 0x3fffe9),
    (21, 0x1fffe7),
    (21, 0x1fffe8),
    (23, 0x7ffff3),
    (22, 0x3fffea),
    (22, 0x3fffeb),
    (25, 0x1ffffee),
    (25, 0x1ffffef),
    (24, 0xfffff4),
    (24, 0xfffff5),
    (26, 0x3ffffea),
    (23, 0x7ffff4),
    (26, 0x3ffffeb),
    (27, 0x7ffffe6),
    (26, 0x3ffffec),
    (26, 0x3ffffed),
    (27, 0x7ffffe7),
    (27, 0x7ffffe8),
    (27, 0x7ffffe9),
    (27, 0x7ffffea),
    (27, 0x7ffffeb),
    (28, 0xffffffe),
    (27, 0x7ffffec),
    (27, 0x7ffffed),
    (27, 0x7ffffee),
    (27, 0x7ffffef),
    (27, 0x7fffff0),
    (26, 0x3ffffee),
    (30, 0x3fffffff),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc_www_example_com_vector_decodes() {
        let encoded = [0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff];
        assert_eq!(decode(&encoded).unwrap(), b"www.example.com");
    }

    #[test]
    fn all_octets_round_trip() {
        let input = (0..=u8::MAX).collect::<Vec<_>>();
        let mut encoded = Vec::new();
        encode_into(&input, &mut encoded);
        assert_eq!(encoded.len(), encoded_len(&input));
        assert_eq!(decode(&encoded).unwrap(), input);
    }

    #[test]
    fn eos_and_invalid_padding_are_rejected() {
        assert!(decode(&[0xff, 0xff, 0xff, 0xff]).is_none());
        assert!(decode(&[0x00]).is_none());
    }
}
