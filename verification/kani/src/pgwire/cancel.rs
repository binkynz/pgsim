use bytes::Bytes;
use pgwire_core::{cancel, version};

static ZERO_BACKING: [u8; cancel::MAX_CANCEL_KEY_LEN_V3_2 + 1] =
    [0u8; cancel::MAX_CANCEL_KEY_LEN_V3_2 + 1];

fn assert_cancel_key_len(len: usize) {
    let buf = Bytes::from_static(&ZERO_BACKING[..len]);

    let v30 = cancel::CancelKey::for_version(version::ProtocolVersion::V3_0, buf.clone());
    assert_eq!(v30.is_ok(), len == cancel::CANCEL_KEY_LEN_V3_0);

    let v32 = cancel::CancelKey::for_version(version::ProtocolVersion::V3_2, buf.clone());
    assert_eq!(
        v32.is_ok(),
        (cancel::MIN_CANCEL_KEY_LEN_V3_2..=cancel::MAX_CANCEL_KEY_LEN_V3_2).contains(&len)
    );

    let req = cancel::CancelKey::from_request(buf);
    assert_eq!(
        req.is_ok(),
        (cancel::MIN_CANCEL_KEY_LEN_V3_2..=cancel::MAX_CANCEL_KEY_LEN_V3_2).contains(&len)
    );
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(4)]
fn verify_cancel_key_invariants() {
    let len: usize = kani::any();
    kani::assume(len <= 16);
    assert_cancel_key_len(len);
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(4)]
fn verify_cancel_key_v3_2_upper_boundary() {
    let len: usize = kani::any();
    kani::assume(
        (cancel::MAX_CANCEL_KEY_LEN_V3_2 - 1..=cancel::MAX_CANCEL_KEY_LEN_V3_2 + 1).contains(&len),
    );
    assert_cancel_key_len(len);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_key_length_boundaries() {
        for len in 0..=16 {
            assert_cancel_key_len(len);
        }

        for len in (cancel::MAX_CANCEL_KEY_LEN_V3_2 - 2)..=(cancel::MAX_CANCEL_KEY_LEN_V3_2 + 1) {
            assert_cancel_key_len(len);
        }
    }
}
