use str0m::crypto::{
    AeadAes128GcmCipher, AeadAes256GcmCipher, Aes128CmSha1_80Cipher, CryptoError, SrtpProvider,
    SupportedAeadAes128Gcm, SupportedAeadAes256Gcm, SupportedAes128CmSha1_80,
};

use crate::random::splitmix64;

pub(super) static PASS_THROUGH_SRTP: PassThroughSrtpProvider = PassThroughSrtpProvider;

static PASS_THROUGH_AES128_CM_FACTORY: PassThroughAes128CmFactory = PassThroughAes128CmFactory;
static PASS_THROUGH_AEAD_FACTORY: PassThroughAeadFactory = PassThroughAeadFactory;

const AEAD_TAG_LEN: usize = 16;

#[derive(Debug)]
pub(super) struct PassThroughSrtpProvider;

impl SrtpProvider for PassThroughSrtpProvider {
    fn aes_128_cm_sha1_80(&self) -> &'static dyn SupportedAes128CmSha1_80 {
        &PASS_THROUGH_AES128_CM_FACTORY
    }

    fn aead_aes_128_gcm(&self) -> &'static dyn SupportedAeadAes128Gcm {
        &PASS_THROUGH_AEAD_FACTORY
    }

    fn aead_aes_256_gcm(&self) -> &'static dyn SupportedAeadAes256Gcm {
        &PASS_THROUGH_AEAD_FACTORY
    }

    fn srtp_aes_128_ecb_round(&self, key: &[u8], input: &[u8], output: &mut [u8]) {
        derive_ecb_round(key, input, output);
    }

    fn srtp_aes_256_ecb_round(&self, key: &[u8], input: &[u8], output: &mut [u8]) {
        derive_ecb_round(key, input, output);
    }
}

#[derive(Debug)]
struct PassThroughAes128CmFactory;

#[derive(Debug)]
struct PassThroughAes128Cm;

impl SupportedAes128CmSha1_80 for PassThroughAes128CmFactory {
    fn create_cipher(&self, _key: [u8; 16], _encrypt: bool) -> Box<dyn Aes128CmSha1_80Cipher> {
        Box::new(PassThroughAes128Cm)
    }
}

impl Aes128CmSha1_80Cipher for PassThroughAes128Cm {
    fn encrypt(
        &mut self,
        _iv: &[u8; 16],
        input: &[u8],
        output: &mut [u8],
    ) -> Result<(), CryptoError> {
        copy_pass_through(input, output)
    }

    fn decrypt(
        &mut self,
        _iv: &[u8; 16],
        input: &[u8],
        output: &mut [u8],
    ) -> Result<(), CryptoError> {
        copy_pass_through(input, output)
    }
}

#[derive(Debug)]
struct PassThroughAeadFactory;

#[derive(Debug)]
struct PassThroughAeadGcm {
    key_hash: u64,
}

impl PassThroughAeadGcm {
    fn new(key: &[u8]) -> Self {
        Self {
            key_hash: mix_bytes(0x9e37_79b9_7f4a_7c15, key),
        }
    }

    fn encrypt_with_tag(
        &self,
        iv: &[u8; 12],
        aad: &[u8],
        input: &[u8],
        output: &mut [u8],
    ) -> Result<(), CryptoError> {
        if output.len() < input.len() + AEAD_TAG_LEN {
            return Err(CryptoError::Other("SRTP output buffer too small".into()));
        }
        let tag = compute_aead_tag(self.key_hash, iv, &[aad], input);
        output[..input.len()].copy_from_slice(input);
        output[input.len()..input.len() + AEAD_TAG_LEN].copy_from_slice(&tag);
        Ok(())
    }

    fn decrypt_with_tag(
        &self,
        iv: &[u8; 12],
        aads: &[&[u8]],
        input: &[u8],
        output: &mut [u8],
    ) -> Result<usize, CryptoError> {
        let Some(plaintext_len) = input.len().checked_sub(AEAD_TAG_LEN) else {
            return Err(CryptoError::Other("SRTP input shorter than tag".into()));
        };
        if output.len() < plaintext_len {
            return Err(CryptoError::Other("SRTP plaintext buffer too small".into()));
        }
        let plaintext = &input[..plaintext_len];
        let expected = compute_aead_tag(self.key_hash, iv, aads, plaintext);
        if input[plaintext_len..] != expected {
            return Err(CryptoError::Other("SRTP auth tag mismatch".into()));
        }
        output[..plaintext_len].copy_from_slice(plaintext);
        Ok(plaintext_len)
    }
}

impl SupportedAeadAes128Gcm for PassThroughAeadFactory {
    fn create_cipher(&self, key: [u8; 16], _encrypt: bool) -> Box<dyn AeadAes128GcmCipher> {
        Box::new(PassThroughAeadGcm::new(&key))
    }
}

impl SupportedAeadAes256Gcm for PassThroughAeadFactory {
    fn create_cipher(&self, key: [u8; 32], _encrypt: bool) -> Box<dyn AeadAes256GcmCipher> {
        Box::new(PassThroughAeadGcm::new(&key))
    }
}

macro_rules! impl_pass_through_aead {
    ($trait:ident) => {
        impl $trait for PassThroughAeadGcm {
            fn encrypt(
                &mut self,
                iv: &[u8; 12],
                aad: &[u8],
                input: &[u8],
                output: &mut [u8],
            ) -> Result<(), CryptoError> {
                self.encrypt_with_tag(iv, aad, input, output)
            }

            fn decrypt(
                &mut self,
                iv: &[u8; 12],
                aads: &[&[u8]],
                input: &[u8],
                output: &mut [u8],
            ) -> Result<usize, CryptoError> {
                self.decrypt_with_tag(iv, aads, input, output)
            }
        }
    };
}

impl_pass_through_aead!(AeadAes128GcmCipher);
impl_pass_through_aead!(AeadAes256GcmCipher);

fn copy_pass_through(input: &[u8], output: &mut [u8]) -> Result<(), CryptoError> {
    if output.len() < input.len() {
        return Err(CryptoError::Other("SRTP output buffer too small".into()));
    }
    output[..input.len()].copy_from_slice(input);
    Ok(())
}

fn derive_ecb_round(key: &[u8], input: &[u8], output: &mut [u8]) {
    let lo = mix_bytes(mix_bytes(0x9e37_79b9_7f4a_7c15, key), input);
    let hi = mix_bytes(lo ^ 0xbf58_476d_1ce4_e5b9, input);
    let mut derived = [0u8; 16];
    derived[..8].copy_from_slice(&lo.to_le_bytes());
    derived[8..].copy_from_slice(&hi.to_le_bytes());
    let copy_len = output.len().min(derived.len());
    output[..copy_len].copy_from_slice(&derived[..copy_len]);
}

/// O(1) deterministic tag binding key, IV, AAD, payload length, and head/tail bytes.
fn compute_aead_tag(key_hash: u64, iv: &[u8; 12], aads: &[&[u8]], plaintext: &[u8]) -> [u8; 16] {
    let mut acc = mix_bytes(key_hash, iv);
    let mut aad_len = 0usize;
    for chunk in aads {
        aad_len += chunk.len();
        for &b in *chunk {
            acc = splitmix64(acc ^ u64::from(b));
        }
    }
    acc = splitmix64(acc ^ aad_len as u64);
    acc = splitmix64(acc ^ plaintext.len() as u64);
    let head_len = plaintext.len().min(8);
    let mut head = [0u8; 8];
    head[..head_len].copy_from_slice(&plaintext[..head_len]);
    let mut tail = [0u8; 8];
    let tail_start = plaintext.len().saturating_sub(8);
    tail[8 - (plaintext.len() - tail_start)..].copy_from_slice(&plaintext[tail_start..]);
    let lo = splitmix64(acc ^ u64::from_le_bytes(head));
    let hi = splitmix64(lo ^ u64::from_le_bytes(tail));
    let mut tag = [0u8; AEAD_TAG_LEN];
    tag[..8].copy_from_slice(&lo.to_le_bytes());
    tag[8..].copy_from_slice(&hi.to_le_bytes());
    tag
}

fn mix_bytes(mut acc: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        acc = splitmix64(acc ^ u64::from(b));
    }
    splitmix64(acc ^ bytes.len() as u64)
}

#[cfg(test)]
mod tests {
    use str0m::crypto::{
        CryptoError, SrtpProvider, SupportedAeadAes128Gcm, SupportedAeadAes256Gcm,
        SupportedAes128CmSha1_80,
    };

    use super::{AEAD_TAG_LEN, PASS_THROUGH_SRTP};

    #[test]
    fn pass_through_srtp_round_trips_aead_128_and_256() {
        let iv = [1u8; 12];
        let mut sealed = [0u8; 5 + AEAD_TAG_LEN];
        let mut out = [0u8; 5];

        let mut enc = SupportedAeadAes128Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_128_gcm(),
            [7u8; 16],
            true,
        );
        enc.encrypt(&iv, b"hdr", b"hello", &mut sealed)
            .expect("encrypt");
        assert_eq!(decrypt_128(&sealed, &mut out).expect("decrypt"), 5);
        assert_eq!(&out, b"hello");

        let mut enc256 = SupportedAeadAes256Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_256_gcm(),
            [9u8; 32],
            true,
        );
        enc256
            .encrypt(&iv, b"h2", b"hello", &mut sealed)
            .expect("enc256");
        let mut dec256 = SupportedAeadAes256Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_256_gcm(),
            [9u8; 32],
            false,
        );
        assert_eq!(
            dec256
                .decrypt(&iv, &[b"h2"], &sealed, &mut out)
                .expect("dec256"),
            5
        );
        assert_eq!(&out, b"hello");
    }

    #[test]
    fn pass_through_srtp_rejects_key_iv_aad_and_boundary_tampering() {
        let mut sealed = [0u8; 5 + AEAD_TAG_LEN];
        let mut enc = SupportedAeadAes128Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_128_gcm(),
            [7u8; 16],
            true,
        );
        enc.encrypt(&[1u8; 12], b"hdr", b"hello", &mut sealed)
            .expect("encrypt");

        let mut out = [0u8; 5];
        assert_eq!(decrypt_128(&sealed, &mut out).expect("valid decrypt"), 5);
        assert_eq!(&out, b"hello");

        let mut tampered = sealed;
        tampered[2] ^= 0x01;
        assert!(decrypt_128(&tampered, &mut out).is_err());

        let mut wrong_key = SupportedAeadAes128Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_128_gcm(),
            [8u8; 16],
            false,
        );
        assert!(
            wrong_key
                .decrypt(&[1u8; 12], &[b"hdr"], &sealed, &mut out)
                .is_err()
        );

        let mut wrong_iv = SupportedAeadAes128Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_128_gcm(),
            [7u8; 16],
            false,
        );
        assert!(
            wrong_iv
                .decrypt(&[2u8; 12], &[b"hdr"], &sealed, &mut out)
                .is_err()
        );

        let mut wrong_aad = SupportedAeadAes128Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_128_gcm(),
            [7u8; 16],
            false,
        );
        assert!(
            wrong_aad
                .decrypt(&[1u8; 12], &[b"bad"], &sealed, &mut out)
                .is_err()
        );

        let short = [0u8; AEAD_TAG_LEN - 1];
        assert!(decrypt_128(&short, &mut out).is_err());
    }

    #[test]
    fn pass_through_srtp_copies_aes_cm_and_ecb_rounds() {
        let mut cm_out = [0u8; 8];
        let mut enc_cm = SupportedAes128CmSha1_80::create_cipher(
            PASS_THROUGH_SRTP.aes_128_cm_sha1_80(),
            [3u8; 16],
            true,
        );
        enc_cm
            .encrypt(&[0u8; 16], b"cm-data!", &mut cm_out)
            .expect("cm");
        assert_eq!(&cm_out, b"cm-data!");

        let mut ecb_a = [0u8; 16];
        let mut ecb_b = [0u8; 16];
        PASS_THROUGH_SRTP.srtp_aes_128_ecb_round(&[1u8; 16], &[2u8; 16], &mut ecb_a);
        PASS_THROUGH_SRTP.srtp_aes_256_ecb_round(&[1u8; 32], &[2u8; 16], &mut ecb_b);
        assert_ne!(ecb_a, [0u8; 16]);
        assert_ne!(ecb_b, [0u8; 16]);
    }

    fn decrypt_128(sealed: &[u8], out: &mut [u8]) -> Result<usize, CryptoError> {
        let mut cipher = SupportedAeadAes128Gcm::create_cipher(
            PASS_THROUGH_SRTP.aead_aes_128_gcm(),
            [7u8; 16],
            false,
        );
        cipher.decrypt(&[1u8; 12], &[b"hdr"], sealed, out)
    }
}
