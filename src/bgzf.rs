//! Minimal BGZF block encoder (SAM/BAM specification, section 4.1).
//!
//! Workers compress their VCF body chunks into self-contained BGZF blocks, so
//! the coordinator can assemble a `.vcf.gz` by concatenating them: header
//! blocks, then each partition's blocks in order, then [`BGZF_EOF`]. Nothing is
//! decompressed or recompressed on the coordinator.

use libdeflater::{CompressionError, CompressionLvl, Compressor, Crc};

/// Uncompressed bytes per block. Same as `bgzip` and htslib (`0xff00`).
pub const BGZF_BLOCK_DATA: usize = 0xff00;

/// libdeflate level used for BGZF output: what single-node vepyr writes
/// (noodles-bgzf's default). `bgzip`'s default level 6 maps to libdeflate
/// level 7 in libdeflate-backed htslib, so its files are slightly smaller.
pub const BGZF_LEVEL: i32 = 6;

/// The 28-byte empty block that ends every BGZF file.
pub const BGZF_EOF: [u8; 28] = [
    0x1f, 0x8b, 0x08, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x06, 0x00, 0x42, 0x43, 0x02, 0x00,
    0x1b, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
];

const HEADER_LEN: usize = 18;
const FOOTER_LEN: usize = 8;
/// A block, header and footer included, may not exceed 64 KiB (`BSIZE` is a u16
/// holding the block size minus one).
const MAX_BLOCK_LEN: usize = 1 << 16;
const MAX_CDATA_LEN: usize = MAX_BLOCK_LEN - HEADER_LEN - FOOTER_LEN;

/// Compresses byte slices into BGZF blocks.
pub struct BgzfEncoder {
    compressor: Compressor,
    /// Level-0 compressor for the (in practice unreachable) case where a block
    /// does not shrink enough to fit `MAX_CDATA_LEN`.
    stored: Compressor,
    cdata: Vec<u8>,
}

impl BgzfEncoder {
    /// `level` is a DEFLATE level, 0-12 (libdeflate).
    pub fn new(level: i32) -> std::io::Result<Self> {
        let lvl = CompressionLvl::new(level).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid BGZF compression level {level}"),
            )
        })?;
        Ok(Self {
            compressor: Compressor::new(lvl),
            stored: Compressor::new(CompressionLvl::new(0).expect("level 0 is valid")),
            cdata: vec![0u8; MAX_CDATA_LEN],
        })
    }

    /// Append `data` to `out` as complete BGZF blocks of at most
    /// [`BGZF_BLOCK_DATA`] uncompressed bytes each. Empty input appends
    /// nothing. No EOF marker is written.
    pub fn encode(&mut self, data: &[u8], out: &mut Vec<u8>) -> std::io::Result<()> {
        out.reserve(data.len() / 4 + HEADER_LEN + FOOTER_LEN);
        for chunk in data.chunks(BGZF_BLOCK_DATA) {
            self.encode_block(chunk, out)?;
        }
        Ok(())
    }

    fn encode_block(&mut self, chunk: &[u8], out: &mut Vec<u8>) -> std::io::Result<()> {
        let clen = match self.compressor.deflate_compress(chunk, &mut self.cdata) {
            Ok(n) => n,
            Err(CompressionError::InsufficientSpace) => self
                .stored
                .deflate_compress(chunk, &mut self.cdata)
                .map_err(|e| std::io::Error::other(format!("BGZF stored block: {e:?}")))?,
        };
        let bsize = (HEADER_LEN + clen + FOOTER_LEN - 1) as u16;
        out.extend_from_slice(&[
            0x1f, 0x8b, // ID1, ID2
            0x08, // CM = DEFLATE
            0x04, // FLG = FEXTRA
            0x00, 0x00, 0x00, 0x00, // MTIME
            0x00, // XFL
            0xff, // OS = unknown
            0x06, 0x00, // XLEN = 6
            b'B', b'C', // SI1, SI2
            0x02, 0x00, // SLEN = 2
        ]);
        out.extend_from_slice(&bsize.to_le_bytes());
        out.extend_from_slice(&self.cdata[..clen]);
        let mut crc = Crc::new();
        crc.update(chunk);
        out.extend_from_slice(&crc.sum().to_le_bytes());
        out.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    fn decode_all(bytes: &[u8]) -> Vec<u8> {
        let mut reader = noodles_bgzf::Reader::new(bytes);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        out
    }

    /// Walk the blocks and return each block's uncompressed size (ISIZE).
    fn block_isizes(bytes: &[u8]) -> Vec<usize> {
        let mut sizes = Vec::new();
        let mut pos = 0;
        while pos < bytes.len() {
            assert_eq!(&bytes[pos..pos + 4], &[0x1f, 0x8b, 0x08, 0x04]);
            assert_eq!(&bytes[pos + 12..pos + 14], b"BC");
            let bsize = u16::from_le_bytes([bytes[pos + 16], bytes[pos + 17]]) as usize + 1;
            let isize = u32::from_le_bytes(bytes[pos + bsize - 4..pos + bsize].try_into().unwrap());
            sizes.push(isize as usize);
            pos += bsize;
        }
        assert_eq!(pos, bytes.len());
        sizes
    }

    fn vcf_like(n_lines: usize) -> Vec<u8> {
        let mut v = Vec::new();
        for i in 0..n_lines {
            v.extend_from_slice(
                format!(
                    "chr1\t{}\t.\tA\tG\t50\tPASS\tCSQ=G|missense_variant|MODERATE|GENE{}|ENSG{:011}\n",
                    10_000 + i,
                    i % 97,
                    i
                )
                .as_bytes(),
            );
        }
        v
    }

    #[test]
    fn round_trips_and_splits_into_full_blocks() {
        let data = vcf_like(20_000);
        let mut enc = BgzfEncoder::new(BGZF_LEVEL).unwrap();
        let mut out = Vec::new();
        enc.encode(&data, &mut out).unwrap();

        let sizes = block_isizes(&out);
        assert_eq!(sizes.len(), data.len().div_ceil(BGZF_BLOCK_DATA));
        assert!(
            sizes[..sizes.len() - 1]
                .iter()
                .all(|&s| s == BGZF_BLOCK_DATA)
        );
        assert_eq!(sizes.iter().sum::<usize>(), data.len());

        out.extend_from_slice(&BGZF_EOF);
        assert_eq!(decode_all(&out), data);
    }

    #[test]
    fn concatenated_chunks_form_one_valid_stream() {
        // Mirrors the coordinator: header blocks + per-chunk blocks + EOF.
        let header = b"##fileformat=VCFv4.2\n#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n";
        let a = vcf_like(1_000);
        let b = vcf_like(3);
        let mut enc = BgzfEncoder::new(BGZF_LEVEL).unwrap();
        let mut out = Vec::new();
        enc.encode(header, &mut out).unwrap();
        enc.encode(&a, &mut out).unwrap();
        enc.encode(&[], &mut out).unwrap();
        enc.encode(&b, &mut out).unwrap();
        out.extend_from_slice(&BGZF_EOF);

        let mut expected = header.to_vec();
        expected.extend_from_slice(&a);
        expected.extend_from_slice(&b);
        assert_eq!(decode_all(&out), expected);
    }

    #[test]
    fn empty_input_writes_nothing() {
        let mut enc = BgzfEncoder::new(BGZF_LEVEL).unwrap();
        let mut out = Vec::new();
        enc.encode(&[], &mut out).unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn incompressible_data_still_fits_blocks() {
        // xorshift noise does not compress; every block must stay within 64 KiB.
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let data: Vec<u8> = (0..3 * BGZF_BLOCK_DATA + 17)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        let mut enc = BgzfEncoder::new(12).unwrap();
        let mut out = Vec::new();
        enc.encode(&data, &mut out).unwrap();
        assert_eq!(block_isizes(&out).iter().sum::<usize>(), data.len());
        out.extend_from_slice(&BGZF_EOF);
        assert_eq!(decode_all(&out), data);
    }

    #[test]
    fn eof_marker_matches_an_empty_block() {
        assert_eq!(block_isizes(&BGZF_EOF), vec![0]);
        assert!(decode_all(&BGZF_EOF).is_empty());
    }

    #[test]
    fn rejects_invalid_level() {
        assert!(BgzfEncoder::new(13).is_err());
    }
}
