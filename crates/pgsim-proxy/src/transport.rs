//! Safe `SO_LINGER(0)` TCP RST emission and framed PostgreSQL wire stream helpers.

use std::{
    io::ErrorKind,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use bytes::BytesMut;
use pgwire_core::{error as wire_error, frame, limits, wire};
use socket2::SockRef;
#[cfg(feature = "tls")]
use tokio::io::{self, ReadHalf, WriteHalf};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
};

use crate::error;

/// Initial read buffer capacity allocated per framed connection side.
const INITIAL_READ_BUFFER_BYTES: usize = 8192;

/// Plaintext or TLS-wrapped TCP socket carrying framed PostgreSQL wire messages.
#[derive(Debug)]
#[non_exhaustive]
pub enum TransportStream {
    /// Unencrypted TCP socket.
    Plain(TcpStream),
    /// Server-side TLS stream terminating an incoming client connection.
    #[cfg(feature = "tls")]
    ClientTls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
    /// Client-side TLS stream connected to an upstream PostgreSQL server.
    #[cfg(feature = "tls")]
    UpstreamTls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl TransportStream {
    fn tcp_ref(&self) -> &TcpStream {
        match self {
            Self::Plain(tcp) => tcp,
            #[cfg(feature = "tls")]
            Self::ClientTls(tls) => tls.get_ref().0,
            #[cfg(feature = "tls")]
            Self::UpstreamTls(tls) => tls.get_ref().0,
        }
    }

    fn set_nodelay(&self, nodelay: bool) -> std::io::Result<()> {
        self.tcp_ref().set_nodelay(nodelay)
    }

    /// Sets `SO_LINGER(0)` on the underlying [`TcpStream`] and drops the stream to emit a TCP RST.
    ///
    /// Works identically across plaintext and TLS streams with zero `unsafe` code.
    ///
    /// # Errors
    ///
    /// Returns [`std::io::Error`] if setting `SO_LINGER` fails on the socket.
    pub fn abort_with_rst(self) -> std::io::Result<()> {
        set_tcp_linger_zero(self.tcp_ref())?;
        drop(self);

        Ok(())
    }
}

impl AsyncRead for TransportStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Self::ClientTls(tls) => Pin::new(tls.as_mut()).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Self::UpstreamTls(tls) => Pin::new(tls.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TransportStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Self::ClientTls(tls) => Pin::new(tls.as_mut()).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Self::UpstreamTls(tls) => Pin::new(tls.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_flush(cx),
            #[cfg(feature = "tls")]
            Self::ClientTls(tls) => Pin::new(tls.as_mut()).poll_flush(cx),
            #[cfg(feature = "tls")]
            Self::UpstreamTls(tls) => Pin::new(tls.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(tcp) => Pin::new(tcp).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Self::ClientTls(tls) => Pin::new(tls.as_mut()).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Self::UpstreamTls(tls) => Pin::new(tls.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Independent read half preserving native `TcpStream` half-close semantics on plaintext sockets.
#[derive(Debug)]
enum TransportReadHalf {
    Plain(OwnedReadHalf),
    #[cfg(feature = "tls")]
    Tls(ReadHalf<TransportStream>),
}

impl AsyncRead for TransportReadHalf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(r) => Pin::new(r).poll_read(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(r) => Pin::new(r).poll_read(cx, buf),
        }
    }
}

/// Independent write half preserving native `TcpStream` half-close semantics on plaintext sockets.
#[derive(Debug)]
enum TransportWriteHalf {
    Plain(OwnedWriteHalf),
    #[cfg(feature = "tls")]
    Tls(WriteHalf<TransportStream>),
}

impl AsyncWrite for TransportWriteHalf {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_write(cx, buf),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_flush(cx),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_shutdown(cx),
            #[cfg(feature = "tls")]
            Self::Tls(w) => Pin::new(w).poll_shutdown(cx),
        }
    }
}

fn split_transport(stream: TransportStream) -> (TransportReadHalf, TransportWriteHalf) {
    match stream {
        TransportStream::Plain(tcp) => {
            let (r, w) = tcp.into_split();

            (TransportReadHalf::Plain(r), TransportWriteHalf::Plain(w))
        }
        #[cfg(feature = "tls")]
        tls_stream => {
            let (r, w) = io::split(tls_stream);

            (TransportReadHalf::Tls(r), TransportWriteHalf::Tls(w))
        }
    }
}

fn reunite_transport(
    read_half: TransportReadHalf,
    write_half: TransportWriteHalf,
) -> Result<TransportStream, error::ProxyError> {
    match (read_half, write_half) {
        (TransportReadHalf::Plain(r), TransportWriteHalf::Plain(w)) => {
            let tcp = r
                .reunite(w)
                .map_err(|err| error::ProxyError::Io(std::io::Error::other(err.to_string())))?;

            Ok(TransportStream::Plain(tcp))
        }
        #[cfg(feature = "tls")]
        (TransportReadHalf::Tls(r), TransportWriteHalf::Tls(w)) => Ok(r.unsplit(w)),
        #[cfg(feature = "tls")]
        _ => Err(error::ProxyError::Io(std::io::Error::other(
            "cannot reunite mismatched transport halves",
        ))),
    }
}

fn set_tcp_linger_zero(stream: &TcpStream) -> std::io::Result<()> {
    let sock = SockRef::from(stream);
    sock.set_linger(Some(Duration::ZERO))
}

async fn read_frame_from<R, T>(
    reader: &mut R,
    read_buf: &mut BytesMut,
    limits: limits::FrameLimits,
    eof_label: &'static str,
    decode: impl Fn(&mut BytesMut, limits::FrameLimits) -> Result<Option<T>, wire_error::WireError>,
) -> Result<Option<T>, error::ProxyError>
where
    R: AsyncReadExt + Unpin,
{
    loop {
        if let Some(msg) = decode(read_buf, limits)? {
            return Ok(Some(msg));
        }

        let read = reader.read_buf(read_buf).await?;
        if read == 0 {
            if read_buf.is_empty() {
                return Ok(None);
            }

            return Err(error::ProxyError::UnexpectedEof(eof_label));
        }
    }
}

async fn write_bytes_to<W>(writer: &mut W, bytes: &[u8]) -> Result<(), error::ProxyError>
where
    W: AsyncWriteExt + Unpin,
{
    writer.write_all(bytes).await?;
    writer.flush().await?;

    Ok(())
}

/// Sets `SO_LINGER` with a zero timeout on `stream` and drops it to emit a TCP RST.
///
/// Implemented via [`socket2::SockRef`] with zero `unsafe` code.
///
/// # Errors
///
/// Returns [`std::io::Error`] if setting `SO_LINGER` fails on the socket.
pub fn abort_with_rst(stream: TcpStream) -> std::io::Result<()> {
    set_tcp_linger_zero(&stream)?;
    drop(stream);

    Ok(())
}

/// Owned plaintext or TLS stream paired with a [`BytesMut`] decode buffer and
/// [`limits::FrameLimits`].
#[derive(Debug)]
pub struct FramedStream {
    stream: TransportStream,
    read_buf: BytesMut,
    limits: limits::FrameLimits,
}

impl FramedStream {
    /// Wraps a plaintext `stream` with an empty read buffer enforcing `limits`.
    #[must_use]
    pub fn new(stream: TcpStream, limits: limits::FrameLimits) -> Self {
        Self::from_transport(TransportStream::Plain(stream), limits)
    }

    /// Wraps an already-constructed [`TransportStream`] with an empty read buffer enforcing
    /// `limits`.
    #[must_use]
    pub fn from_transport(stream: TransportStream, limits: limits::FrameLimits) -> Self {
        let _ = stream.set_nodelay(true);

        Self {
            stream,
            read_buf: BytesMut::with_capacity(INITIAL_READ_BUFFER_BYTES),
            limits,
        }
    }

    /// Returns the configured [`limits::FrameLimits`].
    #[must_use]
    pub const fn limits(&self) -> limits::FrameLimits {
        self.limits
    }

    /// Splits this stream into independent read and write halves preserving buffered bytes.
    #[must_use]
    pub fn into_split(self) -> (FramedReader, FramedWriter) {
        let (read_half, write_half) = split_transport(self.stream);

        let reader = FramedReader {
            read_half,
            read_buf: self.read_buf,
            limits: self.limits,
        };
        let writer = FramedWriter {
            write_half,
            limits: self.limits,
        };

        (reader, writer)
    }

    /// Reunites previously split halves back into a [`FramedStream`], preserving buffered bytes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] if the halves did not originate from the same stream.
    pub fn reunite(reader: FramedReader, writer: FramedWriter) -> Result<Self, error::ProxyError> {
        let limits = reader.limits;
        let read_buf = reader.read_buf;
        let stream = reunite_transport(reader.read_half, writer.write_half)?;

        Ok(Self {
            stream,
            read_buf,
            limits,
        })
    }

    /// Consumes this wrapper and returns the underlying [`TransportStream`].
    #[must_use]
    pub fn into_inner(self) -> TransportStream {
        self.stream
    }

    /// Returns the underlying [`TransportStream`] and any buffered unread bytes.
    #[must_use]
    pub fn into_parts(self) -> (TransportStream, BytesMut) {
        (self.stream, self.read_buf)
    }

    /// Drops this stream after setting `SO_LINGER(0)` to emit an immediate TCP RST.
    ///
    /// # Errors
    ///
    /// Returns [`std::io::Error`] if setting `SO_LINGER` fails on the socket.
    pub fn abort_with_rst(self) -> std::io::Result<()> {
        self.stream.abort_with_rst()
    }

    /// Reads the next untagged startup-phase packet.
    ///
    /// Cancel-safe: partial bytes remain buffered in `read_buf` if the future is dropped.
    /// Returns `Ok(None)` on clean EOF with no trailing partial bytes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on I/O failure, framing violation, or truncated EOF.
    pub async fn read_startup(
        &mut self,
    ) -> Result<Option<frame::StartupPacket>, error::ProxyError> {
        read_frame_from(
            &mut self.stream,
            &mut self.read_buf,
            self.limits,
            "startup packet",
            frame::StartupPacket::decode,
        )
        .await
    }

    /// Reads the next tagged PostgreSQL v3 frame.
    ///
    /// Cancel-safe: partial bytes remain buffered in `read_buf` if the future is dropped.
    /// Returns `Ok(None)` on clean EOF with no trailing partial bytes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on I/O failure, framing violation, or truncated EOF.
    pub async fn read_frame(&mut self) -> Result<Option<frame::RawFrame>, error::ProxyError> {
        read_frame_from(
            &mut self.stream,
            &mut self.read_buf,
            self.limits,
            "wire frame",
            frame::RawFrame::decode,
        )
        .await
    }

    /// Writes raw bytes to the stream and flushes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] on write or flush failure.
    pub async fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), error::ProxyError> {
        write_bytes_to(&mut self.stream, bytes).await
    }

    /// Writes a single [`frame::RawFrame`] and flushes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] on write or flush failure.
    pub async fn write_frame(&mut self, frame: &frame::RawFrame) -> Result<(), error::ProxyError> {
        self.write_bytes(frame.as_wire_bytes()).await
    }

    /// Encodes and writes a protocol message under [`Self::limits`].
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Wire`] or [`error::ProxyError::Io`] on encode or write failure.
    pub async fn write_encode<E: wire::Encode>(
        &mut self,
        msg: &E,
    ) -> Result<(), error::ProxyError> {
        let encoded = msg.encode_to_bytes(self.limits)?;

        self.write_bytes(&encoded).await
    }

    /// Replies with the single-byte accept response (`b'S'`) for `SSLRequest`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on encode or write failure.
    pub async fn write_ssl_accept(&mut self) -> Result<(), error::ProxyError> {
        self.write_encode(&frame::SslResponse::Accept).await
    }

    /// Replies with the single-byte decline response (`b'N'`) for `SSLRequest`/`GSSENCRequest`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on encode or write failure.
    pub async fn write_ssl_decline(&mut self) -> Result<(), error::ProxyError> {
        self.write_encode(&frame::SslResponse::Decline).await
    }

    /// Sends a PostgreSQL `SSLRequest` (`0x00000008 0x04d2162f`) and awaits the single-byte
    /// server reply.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::UpstreamTlsRefused`] when the server replies `b'N'`,
    /// [`error::ProxyError::Wire`] on any other byte, [`error::ProxyError::UnexpectedEof`] on
    /// premature EOF, or [`error::ProxyError::Io`] on socket failure.
    pub async fn request_upstream_ssl(&mut self) -> Result<(), error::ProxyError> {
        self.write_encode(&frame::SslRequest).await?;

        let response = match self.stream.read_u8().await {
            Ok(byte) => frame::SslResponse::from_byte(byte)?,
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                return Err(error::ProxyError::UnexpectedEof("SSLResponse"));
            }
            Err(err) => return Err(error::ProxyError::Io(err)),
        };

        match response {
            frame::SslResponse::Accept => Ok(()),
            frame::SslResponse::Decline => Err(error::ProxyError::UpstreamTlsRefused),
            _ => Err(error::ProxyError::UpstreamTlsRefused),
        }
    }
}

/// Independent read half of a [`FramedStream`].
#[derive(Debug)]
pub struct FramedReader {
    read_half: TransportReadHalf,
    read_buf: BytesMut,
    limits: limits::FrameLimits,
}

impl FramedReader {
    /// Reads the next tagged PostgreSQL v3 frame.
    ///
    /// Strictly cancel-safe for use inside `tokio::select!`: [`AsyncReadExt::read_buf`] appends
    /// directly into `self.read_buf`, and [`frame::RawFrame::decode`] consumes bytes only once a
    /// complete frame is present. Dropping an in-flight future preserves all already-read bytes.
    ///
    /// Returns `Ok(None)` on clean EOF with no trailing partial bytes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on I/O failure, framing violation, or truncated EOF.
    pub async fn read_frame(&mut self) -> Result<Option<frame::RawFrame>, error::ProxyError> {
        read_frame_from(
            &mut self.read_half,
            &mut self.read_buf,
            self.limits,
            "wire frame",
            frame::RawFrame::decode,
        )
        .await
    }

    /// Reads raw bytes from the socket, draining any already-buffered bytes first.
    ///
    /// Returns `Ok(0)` on clean EOF.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] on socket read failure.
    pub async fn read_raw(&mut self, dst: &mut [u8]) -> Result<usize, error::ProxyError> {
        if !self.read_buf.is_empty() {
            let n = dst.len().min(self.read_buf.len());
            dst[..n].copy_from_slice(&self.read_buf.split_to(n));

            return Ok(n);
        }

        let n = self.read_half.read(dst).await?;

        Ok(n)
    }
}

/// Independent write half of a [`FramedStream`].
#[derive(Debug)]
pub struct FramedWriter {
    write_half: TransportWriteHalf,
    limits: limits::FrameLimits,
}

impl FramedWriter {
    /// Writes raw bytes to the socket and flushes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] on write or flush failure.
    pub async fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), error::ProxyError> {
        write_bytes_to(&mut self.write_half, bytes).await
    }

    /// Writes a single [`frame::RawFrame`] and flushes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] on write or flush failure.
    pub async fn write_frame(&mut self, frame: &frame::RawFrame) -> Result<(), error::ProxyError> {
        self.write_bytes(frame.as_wire_bytes()).await
    }

    /// Encodes and writes a protocol message under the stream's frame limits.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Wire`] or [`error::ProxyError::Io`] on encode or write failure.
    pub async fn write_encode<E: wire::Encode>(
        &mut self,
        msg: &E,
    ) -> Result<(), error::ProxyError> {
        let encoded = msg.encode_to_bytes(self.limits)?;

        self.write_bytes(&encoded).await
    }

    /// Flushes any buffered output bytes.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] on flush failure.
    pub async fn flush(&mut self) -> Result<(), error::ProxyError> {
        self.write_half.flush().await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use super::*;
    use crate::test_support;

    #[tokio::test]
    async fn framed_reader_read_frame_is_cancel_safe_across_partial_writes() {
        let lim = limits::FrameLimits::default();
        let (client, server) = test_support::tcp_pair(lim).await;
        let (mut reader, _) = server.into_split();
        let (_, mut writer) = client.into_split();

        let expected = frame::RawFrame::from_payload(b'Q', b"SELECT 42;\0", lim).unwrap();
        let wire = expected.as_wire_bytes();
        let split = 7;

        // Send only the first part of the frame, then drop read_frame() via timeout.
        writer.write_bytes(&wire[..split]).await.unwrap();
        let first_attempt =
            tokio::time::timeout(Duration::from_millis(30), reader.read_frame()).await;
        assert!(first_attempt.is_err(), "expected timeout on partial frame");
        assert!(
            !reader.read_buf.is_empty(),
            "partial bytes must remain buffered after future cancellation"
        );

        // Send the remaining bytes and verify the complete frame decodes intact.
        writer.write_bytes(&wire[split..]).await.unwrap();
        let decoded = tokio::time::timeout(Duration::from_secs(1), reader.read_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(decoded.tag(), expected.tag());
        assert_eq!(decoded.payload(), expected.payload());
        assert!(reader.read_buf.is_empty());
    }

    #[tokio::test]
    async fn framed_stream_abort_with_rst_resets_peer() {
        let lim = limits::FrameLimits::default();
        let (client, server) = test_support::tcp_pair(lim).await;
        let (mut reader, _) = client.into_split();

        server.abort_with_rst().unwrap();

        let mut buf = [0u8; 16];
        match reader.read_raw(&mut buf).await {
            Err(error::ProxyError::Io(err)) => assert_eq!(err.kind(), ErrorKind::ConnectionReset),
            other => panic!("expected ConnectionReset, got {other:?}"),
        }
    }
}
