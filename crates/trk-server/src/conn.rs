//! Connections that the server can cut off. Axum runs each in a task of its own, which would
//! otherwise outlive the server for as long as the client keeps it waiting.

use axum::{
    extract::connect_info::Connected,
    serve::{IncomingStream, Listener},
};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, pending},
};
use std::{
    io::{self, IoSlice},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::oneshot,
};

/// Ends every connection accepted through a [`Cuttable`] of the same pair.
pub struct Cut(oneshot::Sender<()>);

impl Cut {
    pub fn cut(self) {
        let _ = self.0.send(());
    }
}

pub struct Cuttable<L> {
    listener: L,
    cut: Shared<BoxFuture<'static, ()>>,
}

impl<L: Listener> Cuttable<L> {
    pub fn new(listener: L) -> (Self, Cut) {
        let (cut, signal) = oneshot::channel();
        let signal = async {
            // Dropping the other end is no reason to hang up.
            if signal.await.is_err() {
                pending::<()>().await;
            }
        };
        (Self { listener, cut: signal.boxed().shared() }, Cut(cut))
    }
}

impl<L: Listener> Listener for Cuttable<L> {
    type Io = Connection<L::Io>;
    type Addr = L::Addr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (io, addr) = self.listener.accept().await;
        (Connection { io, cut: Some(self.cut.clone()) }, addr)
    }
    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

/// Peer socket address extracted from a [`Cuttable`] listener.
#[derive(Clone, Copy, Debug)]
pub struct PeerAddr(pub SocketAddr);

impl<L: Listener<Addr = SocketAddr>> Connected<IncomingStream<'_, Cuttable<L>>> for PeerAddr {
    fn connect_info(stream: IncomingStream<'_, Cuttable<L>>) -> Self {
        Self(*stream.remote_addr())
    }
}

pub struct Connection<T> {
    io: T,
    /// `None` once it is cut.
    cut: Option<Shared<BoxFuture<'static, ()>>>,
}

impl<T: Unpin> Connection<T> {
    /// The connection while it is not cut. Its task is woken when that changes.
    fn open(&mut self, cx: &mut Context<'_>) -> io::Result<Pin<&mut T>> {
        if self.cut.as_mut().is_some_and(|cut| cut.poll_unpin(cx).is_ready()) {
            self.cut = None;
        }
        if self.cut.is_some() { Ok(Pin::new(&mut self.io)) } else { Err(io::ErrorKind::ConnectionAborted.into()) }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Connection<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.open(cx)?.poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Connection<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        self.open(cx)?.poll_write(cx, data)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.open(cx)?.poll_write_vectored(cx, data)
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.open(cx)?.poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.open(cx)?.poll_shutdown(cx)
    }
}
