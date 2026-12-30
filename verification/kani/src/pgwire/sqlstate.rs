use pgwire_core::{error, sqlstate};

#[kani::proof]
#[kani::unwind(8)]
fn verify_sqlstate_invariants() {
    let b0: u8 = kani::any();
    let b1: u8 = kani::any();
    let b2: u8 = kani::any();
    let b3: u8 = kani::any();
    let b4: u8 = kani::any();
    let bytes = [b0, b1, b2, b3, b4];
    let expected_ok = bytes.iter().all(|b| matches!(b, b'0'..=b'9' | b'A'..=b'Z'));

    let ss = sqlstate::SqlState::from_bytes(&bytes);
    assert_eq!(ss.is_ok(), expected_ok);

    let short_len: usize = kani::any();
    kani::assume(short_len < sqlstate::SQLSTATE_LEN);
    assert_eq!(
        sqlstate::SqlState::from_bytes(&bytes[..short_len]),
        Err(error::WireError::InvalidSqlState)
    );

    let too_long = [b0, b1, b2, b3, b4, b'0'];
    assert_eq!(
        sqlstate::SqlState::from_bytes(&too_long),
        Err(error::WireError::InvalidSqlState)
    );
}
