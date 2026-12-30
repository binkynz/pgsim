use bytes::{BufMut, BytesMut};
use fallible_iterator::FallibleIterator;
use pgwire_core::{backend, limits, version};
use postgres_protocol::message::backend as pg_backend;

use crate::common;

#[test]
fn ready_and_command_complete() {
    let lim = limits::FrameLimits::default();

    bolero::check!()
        .with_type::<(String, u8)>()
        .for_each(|(tag_raw, status_sel)| {
            let tag_str = common::sanitize_cstr(tag_raw);
            let status = match status_sel % 3 {
                0 => backend::TransactionStatus::Idle,
                1 => backend::TransactionStatus::InTransaction,
                _ => backend::TransactionStatus::Failed,
            };

            let mut cc = BytesMut::new();
            cc.put_slice(tag_str.as_bytes());
            cc.put_u8(0);
            let mut wire = common::encode_frame_bytes(backend::BE_COMMAND_COMPLETE, &cc);
            let (raw, pg_msg) = common::decode_backend_v3_0(&mut wire, lim);
            let decoded =
                backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

            match (decoded, pg_msg) {
                (
                    backend::BackendView::CommandComplete(tag),
                    pg_backend::Message::CommandComplete(body),
                ) => assert_eq!(body.tag().unwrap(), tag.raw()),
                _ => panic!("mismatched CommandComplete"),
            }

            let mut wire =
                common::encode_frame_bytes(backend::BE_READY_FOR_QUERY, &[status.to_byte()]);
            let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
            let decoded =
                backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

            match (decoded, pg_msg) {
                (
                    backend::BackendView::ReadyForQuery { status: s },
                    pg_backend::Message::ReadyForQuery(body),
                ) => assert_eq!(body.status(), s.to_byte()),
                _ => panic!("mismatched ReadyForQuery"),
            }
        });

    for tag in [
        backend::BE_EMPTY_QUERY_RESPONSE,
        backend::BE_PORTAL_SUSPENDED,
        backend::BE_PARSE_COMPLETE,
        backend::BE_BIND_COMPLETE,
        backend::BE_CLOSE_COMPLETE,
        backend::BE_NO_DATA,
    ] {
        let mut wire = common::encode_frame_bytes(tag, &[]);
        let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
        let decoded = backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

        match (decoded, pg_msg) {
            (backend::BackendView::EmptyQueryResponse, pg_backend::Message::EmptyQueryResponse)
            | (backend::BackendView::PortalSuspended, pg_backend::Message::PortalSuspended)
            | (backend::BackendView::ParseComplete, pg_backend::Message::ParseComplete)
            | (backend::BackendView::BindComplete, pg_backend::Message::BindComplete)
            | (backend::BackendView::CloseComplete, pg_backend::Message::CloseComplete)
            | (backend::BackendView::NoData, pg_backend::Message::NoData) => {}
            (ours, _) => panic!("mismatched zero-payload frame tag 0x{tag:02x}: {ours:?}"),
        }
    }
}

#[test]
fn error_and_notice_fields() {
    let lim = limits::FrameLimits::default();

    bolero::check!()
        .with_type::<(String, String)>()
        .for_each(|(a_raw, b_raw)| {
            let a = common::sanitize_cstr(a_raw);
            let b = common::sanitize_cstr(b_raw);

            let mut wire = common::encode_error_frame(
                backend::BE_ERROR_RESPONSE,
                &[(b'S', "ERROR"), (b'C', "40P01"), (b'M', &b)],
            );
            let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
            let decoded =
                backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

            match (decoded, pg_msg) {
                (
                    backend::BackendView::ErrorResponse(fields),
                    pg_backend::Message::ErrorResponse(body),
                ) => {
                    let ours: Vec<(u8, String)> =
                        fields.iter().map(|(c, v)| (c, v.to_owned())).collect();
                    assert_eq!(common::collect_pg_error_fields(body.fields()), ours);
                }
                _ => panic!("mismatched ErrorResponse"),
            }

            let mut wire = common::encode_error_frame(
                backend::BE_NOTICE_RESPONSE,
                &[(b'S', "NOTICE"), (b'C', "00000"), (b'M', &a)],
            );
            let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
            let decoded =
                backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

            match (decoded, pg_msg) {
                (
                    backend::BackendView::NoticeResponse(fields),
                    pg_backend::Message::NoticeResponse(body),
                ) => {
                    let ours: Vec<(u8, String)> =
                        fields.iter().map(|(c, v)| (c, v.to_owned())).collect();
                    assert_eq!(common::collect_pg_error_fields(body.fields()), ours);
                }
                _ => panic!("mismatched NoticeResponse"),
            }
        });
}

#[test]
fn auth_and_backend_key() {
    let lim = limits::FrameLimits::default();

    for mut wire in [
        common::encode_frame_bytes(backend::BE_AUTHENTICATION, &backend::AUTH_OK.to_be_bytes()),
        common::encode_frame_bytes(
            backend::BE_AUTHENTICATION,
            &backend::AUTH_CLEARTEXT_PASSWORD.to_be_bytes(),
        ),
        common::encode_sasl_frame(&["SCRAM-SHA-256", backend::SASL_SCRAM_SHA_256_PLUS]),
    ] {
        let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
        let decoded = backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

        match (decoded, pg_msg) {
            (
                backend::BackendView::Authentication(backend::Authentication::Ok),
                pg_backend::Message::AuthenticationOk,
            )
            | (
                backend::BackendView::Authentication(backend::Authentication::CleartextPassword),
                pg_backend::Message::AuthenticationCleartextPassword,
            ) => {}
            (
                backend::BackendView::Authentication(backend::Authentication::Sasl(mechs)),
                pg_backend::Message::AuthenticationSasl(body),
            ) => {
                let pg_mechs: Vec<&str> = body.mechanisms().collect().unwrap();
                let our_mechs: Vec<&str> = mechs.iter().collect();
                assert_eq!(our_mechs, pg_mechs);
                assert!(mechs.offers_scram_sha_256_plus());
            }
            (ours, _) => panic!("mismatched constant auth message: {ours:?}"),
        }
    }

    bolero::check!()
        .with_type::<(i32, [u8; 4], Vec<u8>)>()
        .for_each(|(pid, key, data_raw)| {
            let col_bytes = &data_raw[..data_raw.len().min(16)];

            let mut frames = Vec::new();

            let mut md5 = BytesMut::new();
            md5.put_u32(backend::AUTH_MD5_PASSWORD);
            md5.put_slice(key);
            frames.push(common::encode_frame_bytes(backend::BE_AUTHENTICATION, &md5));

            let mut sasl_cont = BytesMut::new();
            sasl_cont.put_u32(backend::AUTH_SASL_CONTINUE);
            sasl_cont.put_slice(col_bytes);
            frames.push(common::encode_frame_bytes(
                backend::BE_AUTHENTICATION,
                &sasl_cont,
            ));

            let mut sasl_fin = BytesMut::new();
            sasl_fin.put_u32(backend::AUTH_SASL_FINAL);
            sasl_fin.put_slice(col_bytes);
            frames.push(common::encode_frame_bytes(
                backend::BE_AUTHENTICATION,
                &sasl_fin,
            ));

            frames.push(common::encode_backend_key_frame(*pid, key));

            for mut wire in frames {
                let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
                let decoded =
                    backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

                match (&decoded, pg_msg) {
                    (
                        backend::BackendView::Authentication(
                            backend::Authentication::Md5Password { salt },
                        ),
                        pg_backend::Message::AuthenticationMd5Password(body),
                    ) => assert_eq!(body.salt(), *salt),
                    (
                        backend::BackendView::Authentication(
                            backend::Authentication::SaslContinue(data),
                        ),
                        pg_backend::Message::AuthenticationSaslContinue(body),
                    ) => assert_eq!(body.data(), *data),
                    (
                        backend::BackendView::Authentication(backend::Authentication::SaslFinal(
                            data,
                        )),
                        pg_backend::Message::AuthenticationSaslFinal(body),
                    ) => assert_eq!(body.data(), *data),
                    (
                        backend::BackendView::BackendKeyData(bk),
                        pg_backend::Message::BackendKeyData(body),
                    ) => {
                        assert_eq!(body.process_id(), bk.pid.0);
                        assert_eq!(
                            body.secret_key(),
                            i32::from_be_bytes(bk.secret.as_bytes().try_into().unwrap())
                        );
                    }
                    _ => panic!("mismatched auth or BackendKeyData message"),
                }
            }
        });
}

#[test]
fn copy_and_row_envelopes() {
    let lim = limits::FrameLimits::default();

    bolero::check!()
        .with_type::<(String, u8, Vec<u8>)>()
        .for_each(|(name_raw, fmt_sel, data_raw)| {
            let name = common::sanitize_cstr(name_raw);
            let copy_format = if fmt_sel & 1 == 0 {
                backend::CopyFormat::Text
            } else {
                backend::CopyFormat::Binary
            };
            let col_bytes = &data_raw[..data_raw.len().min(16)];

            let mut row_desc = BytesMut::new();
            row_desc.put_i16(1);
            row_desc.put_slice(name.as_bytes());
            row_desc.put_u8(0);
            row_desc.put_u32(123);
            row_desc.put_i16(1);
            row_desc.put_u32(25);
            row_desc.put_i16(-1);
            row_desc.put_i32(-1);
            row_desc.put_i16(0);

            let mut param_desc = BytesMut::new();
            param_desc.put_i16(2);
            param_desc.put_u32(23);
            param_desc.put_u32(25);

            let mut data_row = BytesMut::new();
            data_row.put_i16(2);
            data_row.put_i32(-1);
            data_row.put_i32(i32::try_from(col_bytes.len()).unwrap());
            data_row.put_slice(col_bytes);

            let mut copy_resp = BytesMut::new();
            copy_resp.put_u8(copy_format.to_byte());
            copy_resp.put_i16(2);
            copy_resp.put_i16(0);
            copy_resp.put_i16(i16::from(copy_format.to_byte()));

            let frames = [
                common::encode_frame_bytes(backend::BE_ROW_DESCRIPTION, &row_desc),
                common::encode_frame_bytes(backend::BE_PARAMETER_DESCRIPTION, &param_desc),
                common::encode_frame_bytes(backend::BE_DATA_ROW, &data_row),
                common::encode_frame_bytes(backend::BE_COPY_IN_RESPONSE, &copy_resp),
                common::encode_frame_bytes(backend::BE_COPY_OUT_RESPONSE, &copy_resp),
                common::encode_frame_bytes(backend::BE_COPY_DATA, col_bytes),
                common::encode_frame_bytes(backend::BE_COPY_DONE, &[]),
            ];

            for mut wire in frames {
                let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
                let decoded =
                    backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

                match (&decoded, pg_msg) {
                    (backend::BackendView::CopyDone, pg_backend::Message::CopyDone) => {}
                    (
                        backend::BackendView::RowDescription { column_count, .. },
                        pg_backend::Message::RowDescription(body),
                    ) => {
                        let pg_fields: Vec<_> = body.fields().collect().unwrap();
                        assert_eq!(pg_fields.len(), usize::from(*column_count));
                        assert_eq!(pg_fields[0].name(), name);
                    }
                    (
                        backend::BackendView::ParameterDescription { param_count, .. },
                        pg_backend::Message::ParameterDescription(body),
                    ) => {
                        let pg_params: Vec<u32> = body.parameters().collect().unwrap();
                        assert_eq!(pg_params.len(), usize::from(*param_count));
                        assert_eq!(pg_params, vec![23, 25]);
                    }
                    (
                        backend::BackendView::DataRow { column_count, .. },
                        pg_backend::Message::DataRow(body),
                    ) => {
                        let pg_ranges: Vec<_> = body.ranges().collect().unwrap();
                        assert_eq!(pg_ranges.len(), usize::from(*column_count));
                        assert!(pg_ranges[0].is_none());
                        let range = pg_ranges[1].clone().unwrap();
                        assert_eq!(&body.buffer()[range], col_bytes);
                    }
                    (
                        backend::BackendView::CopyInResponse(resp),
                        pg_backend::Message::CopyInResponse(body),
                    ) => {
                        assert_eq!(body.format(), resp.format().to_byte());
                        let pg_cols: Vec<u16> = body.column_formats().collect().unwrap();
                        let our_cols: Vec<u16> = resp
                            .raw_column_formats()
                            .as_chunks::<2>()
                            .0
                            .iter()
                            .map(|c| u16::from_be_bytes(*c))
                            .collect();
                        assert_eq!(our_cols, pg_cols);
                    }
                    (
                        backend::BackendView::CopyOutResponse(resp),
                        pg_backend::Message::CopyOutResponse(body),
                    ) => {
                        assert_eq!(body.format(), resp.format().to_byte());
                        let pg_cols: Vec<u16> = body.column_formats().collect().unwrap();
                        let our_cols: Vec<u16> = resp
                            .raw_column_formats()
                            .as_chunks::<2>()
                            .0
                            .iter()
                            .map(|c| u16::from_be_bytes(*c))
                            .collect();
                        assert_eq!(our_cols, pg_cols);
                    }
                    (
                        backend::BackendView::CopyData { data },
                        pg_backend::Message::CopyData(body),
                    ) => assert_eq!(body.data(), *data),
                    _ => panic!("mismatched copy or row message"),
                }
            }
        });
}

#[test]
fn notification_and_parameters() {
    let lim = limits::FrameLimits::default();

    bolero::check!()
        .with_type::<(i32, String, String)>()
        .for_each(|(pid, a_raw, b_raw)| {
            let a = common::sanitize_cstr(a_raw);
            let b = common::sanitize_cstr(b_raw);

            let mut wire = common::encode_parameter_status_frame(&a, &b);
            let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
            let decoded =
                backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

            match (decoded, pg_msg) {
                (
                    backend::BackendView::ParameterStatus { name, value },
                    pg_backend::Message::ParameterStatus(body),
                ) => {
                    assert_eq!(body.name().unwrap(), name.as_str());
                    assert_eq!(body.value().unwrap(), value.as_str());
                }
                _ => panic!("mismatched ParameterStatus"),
            }

            let mut wire = common::encode_notification_frame(*pid, &a, &b);
            let (raw, pg_msg) = common::decode_pair(&mut wire, lim);
            let decoded =
                backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();

            match (decoded, pg_msg) {
                (
                    backend::BackendView::NotificationResponse {
                        process_id,
                        channel,
                        payload,
                    },
                    pg_backend::Message::NotificationResponse(body),
                ) => {
                    assert_eq!(body.process_id(), process_id.0);
                    assert_eq!(body.channel().unwrap(), channel.as_str());
                    assert_eq!(body.message().unwrap(), payload.as_str());
                }
                _ => panic!("mismatched NotificationResponse"),
            }
        });
}
