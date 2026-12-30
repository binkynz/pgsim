use bytes::{BufMut, Bytes, BytesMut};
use pgwire_core::{backend, cancel, frame, frontend, handshake, limits, session, version, wire};

pub fn decode_all_byte_by_byte(bytes: &[u8], lim: limits::FrameLimits) -> Vec<frame::RawFrame> {
    let mut buf = BytesMut::new();
    let mut out = Vec::new();

    for &b in bytes {
        buf.put_u8(b);

        if let Some(f) = frame::RawFrame::decode(&mut buf, lim).unwrap() {
            out.push(f);
        }
    }

    assert!(buf.is_empty());
    out
}

pub fn make_limits(max_frame: usize, max_depth: usize) -> limits::FrameLimits {
    limits::FrameLimits::new(
        limits::MaxFrameBytes::new(max_frame).unwrap(),
        limits::MaxPipelineDepth::new(max_depth).unwrap(),
    )
}

/// Typed session wrapper unifying handshake setup and frontend/backend step assertions.
pub struct TestSession {
    pub inner: session::Session,
}

impl TestSession {
    pub fn begin(
        lim: limits::FrameLimits,
        ver: version::ProtocolVersion,
        params: &[(&str, &str)],
    ) -> Self {
        let auth = Self::authenticate(lim, ver, params);
        let rfq = backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        };

        let inner = match auth.on_backend(&rfq).unwrap() {
            handshake::AuthStep::Ready(s) => s,
            other => panic!("expected Ready, got {other:?}"),
        };

        Self { inner }
    }

    pub fn authenticate(
        lim: limits::FrameLimits,
        ver: version::ProtocolVersion,
        params: &[(&str, &str)],
    ) -> handshake::Authenticating {
        let msg = frame::StartupMessage::new(ver, params.iter().copied());
        let mut buf = BytesMut::from(wire::Encode::encode_to_bytes(&msg, lim).unwrap().as_ref());
        let hs = handshake::Handshake::new(lim);
        let packet = hs.decode(&mut buf).unwrap().unwrap();

        match hs.step(&packet).unwrap() {
            handshake::HandshakeStep::Authenticate(a) => a,
            other => panic!("expected Authenticate, got {other:?}"),
        }
    }

    pub fn step_fe(&mut self, msg: &frontend::FrontendView<'_>) -> session::FrontendEvent {
        match self.inner.on_frontend(msg).unwrap() {
            session::SessionTransition::Continue(event) => event,
            other => panic!("expected Continue, got {other:?}"),
        }
    }

    pub fn step_be(&mut self, msg: &backend::BackendView<'_>) -> session::BackendEvent {
        match self.inner.on_backend(msg).unwrap() {
            session::SessionTransition::Continue(event) => event,
            other => panic!("expected Continue, got {other:?}"),
        }
    }
}

impl std::ops::Deref for TestSession {
    type Target = session::Session;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl std::ops::DerefMut for TestSession {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

/// Typed frame builder eliminating inline raw protocol byte literals in golden tests.
pub struct FrameBuilder {
    limits: limits::FrameLimits,
}

impl FrameBuilder {
    pub const fn new(limits: limits::FrameLimits) -> Self {
        Self { limits }
    }

    pub fn negotiate(&self, newest_minor: i32, options: &[&str]) -> frame::RawFrame {
        let mut p = BytesMut::new();
        p.put_i32(newest_minor);
        p.put_i32(i32::try_from(options.len()).unwrap());

        for opt in options {
            p.put_slice(opt.as_bytes());
            p.put_u8(0);
        }

        frame::RawFrame::from_payload(
            backend::BE_NEGOTIATE_PROTOCOL_VERSION,
            p.freeze(),
            self.limits,
        )
        .unwrap()
    }

    pub fn error(&self, tag: u8, fields: &[(u8, &str)]) -> frame::RawFrame {
        let mut p = BytesMut::new();

        for (code, val) in fields {
            p.put_u8(*code);
            p.put_slice(val.as_bytes());
            p.put_u8(0);
        }

        p.put_u8(0);
        frame::RawFrame::from_payload(tag, p.freeze(), self.limits).unwrap()
    }

    pub fn sasl(&self, mechs: &[&str]) -> frame::RawFrame {
        let mut p = BytesMut::new();
        p.put_u32(backend::AUTH_SASL);

        for mech in mechs {
            p.put_slice(mech.as_bytes());
            p.put_u8(0);
        }

        p.put_u8(0);
        frame::RawFrame::from_payload(backend::BE_AUTHENTICATION, p.freeze(), self.limits).unwrap()
    }

    pub fn notification(&self, pid: i32, channel: &str, payload: &str) -> frame::RawFrame {
        let mut p = BytesMut::new();
        p.put_i32(pid);
        p.put_slice(channel.as_bytes());
        p.put_u8(0);
        p.put_slice(payload.as_bytes());
        p.put_u8(0);
        frame::RawFrame::from_payload(backend::BE_NOTIFICATION_RESPONSE, p.freeze(), self.limits)
            .unwrap()
    }

    pub fn parameter_status(&self, name: &str, value: &str) -> frame::RawFrame {
        let mut p = BytesMut::new();
        p.put_slice(name.as_bytes());
        p.put_u8(0);
        p.put_slice(value.as_bytes());
        p.put_u8(0);
        frame::RawFrame::from_payload(backend::BE_PARAMETER_STATUS, p.freeze(), self.limits)
            .unwrap()
    }

    pub fn backend_key_data(&self, pid: cancel::BackendPid, secret: &[u8]) -> frame::RawFrame {
        let mut p = BytesMut::new();
        p.put_i32(pid.0);
        p.extend_from_slice(secret);
        frame::RawFrame::from_payload(backend::BE_BACKEND_KEY_DATA, p.freeze(), self.limits)
            .unwrap()
    }

    pub fn bind_payload(portal: &str, statement: &str) -> Bytes {
        let mut p = BytesMut::new();
        p.put_slice(portal.as_bytes());
        p.put_u8(0);
        p.put_slice(statement.as_bytes());
        p.put_u8(0);
        // 0 param format codes, 0 params, 0 result format codes.
        p.put_i16(0);
        p.put_i16(0);
        p.put_i16(0);
        p.freeze()
    }
}
