use bytes::BytesMut;
use pgwire_core::{error, frame, limits};

#[kani::proof]
#[kani::unwind(6)]
fn verify_raw_frame_decode_bounds() {
    let tag: u8 = kani::any();
    let length: u32 = kani::any();
    let max_bytes_raw: u16 = kani::any();
    let max_bytes = usize::from(max_bytes_raw);
    kani::assume(max_bytes >= limits::MIN_FRAME_BYTES && max_bytes <= 1024);

    let Ok(max_frame_bytes) = limits::MaxFrameBytes::new(max_bytes) else {
        return;
    };

    let lim = limits::FrameLimits::new(max_frame_bytes, limits::MaxPipelineDepth::DEFAULT);

    let len_bytes = length.to_be_bytes();
    let header = [tag, len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]];
    let mut src = BytesMut::from(&header[..]);

    let res = frame::RawFrame::decode(&mut src, lim);

    if (length as usize) < limits::MIN_FRAME_BYTES {
        assert_eq!(res, Err(error::WireError::LengthTooSmall { length }));
    } else if (length as usize) > max_bytes {
        assert_eq!(
            res,
            Err(error::WireError::FrameTooLarge {
                length: length as usize,
                limit: max_bytes,
            })
        );
    } else if (length as usize) > limits::MIN_FRAME_BYTES {
        assert_eq!(res, Ok(None));
    } else {
        assert!(matches!(
            res,
            Ok(Some(ref raw))
                if raw.tag() == tag
                    && raw.payload().is_empty()
                    && raw.as_wire_bytes()
                        == [tag, 0, 0, 0, limits::MIN_FRAME_BYTES as u8]
        ));
    }
}

#[kani::proof]
#[kani::unwind(6)]
fn verify_startup_packet_direct_tls_and_bounds() {
    let b0: u8 = kani::any();
    let b1: u8 = kani::any();
    let b2: u8 = kani::any();
    let b3: u8 = kani::any();
    let max_bytes_raw: u16 = kani::any();
    let max_bytes = usize::from(max_bytes_raw);
    kani::assume(max_bytes >= limits::MIN_FRAME_BYTES && max_bytes <= 1024);

    let Ok(max_frame_bytes) = limits::MaxFrameBytes::new(max_bytes) else {
        return;
    };

    let lim = limits::FrameLimits::new(max_frame_bytes, limits::MaxPipelineDepth::DEFAULT);

    let header = [b0, b1, b2, b3];
    let mut src = BytesMut::from(&header[..]);

    let res = frame::StartupPacket::decode(&mut src, lim);

    if b0 == frame::DIRECT_TLS_CLIENT_HELLO_BYTE {
        assert_eq!(res, Err(error::WireError::DirectTlsUnsupported));
        return;
    }

    let length = u32::from_be_bytes([b0, b1, b2, b3]);

    if (length as usize) < limits::MIN_FRAME_BYTES {
        assert_eq!(res, Err(error::WireError::LengthTooSmall { length }));
    } else if (length as usize) > max_bytes {
        assert_eq!(
            res,
            Err(error::WireError::FrameTooLarge {
                length: length as usize,
                limit: max_bytes,
            })
        );
    } else if (length as usize) < frame::STARTUP_HEADER_LEN {
        assert_eq!(
            res,
            Err(error::WireError::InvalidStartupFrame {
                code: 0,
                length: length as usize,
            })
        );
    } else {
        assert_eq!(res, Ok(None));
    }
}
