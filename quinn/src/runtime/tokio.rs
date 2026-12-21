use std::{
    fmt,
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Instant,
};

use tokio::{
    io::Interest,
    time::{Sleep, sleep_until},
};

use super::{AsyncTimer, AsyncUdpSocket, Runtime, UdpSender, log_sendmsg_error};

/// A Quinn runtime for Tokio
#[derive(Debug)]
pub struct TokioRuntime;

impl Runtime for TokioRuntime {
    fn new_timer(&self, t: Instant) -> Pin<Box<dyn AsyncTimer>> {
        Box::pin(sleep_until(t.into()))
    }

    fn spawn(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        tokio::spawn(future);
    }

    fn wrap_udp_socket(&self, sock: std::net::UdpSocket) -> io::Result<Box<dyn AsyncUdpSocket>> {
        Ok(Box::new(Arc::new(UdpSocketInner {
            inner: udp::UdpSocketState::new((&sock).into())?,
            io: tokio::net::UdpSocket::from_std(sock)?,
        })))
    }

    fn now(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }
}

impl AsyncTimer for Sleep {
    fn reset(self: Pin<&mut Self>, t: Instant) {
        Self::reset(self, t.into())
    }
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        Future::poll(self, cx)
    }
}

#[derive(Debug)]
struct UdpSocketInner {
    io: tokio::net::UdpSocket,
    inner: udp::UdpSocketState,
}

impl UdpSocketInner {
    fn try_send(&self, transmit: &udp::Transmit<'_>) -> io::Result<()> {
        self.io.try_io(Interest::WRITABLE, || {
            self.inner.try_send((&self.io).into(), transmit)
        })
    }
}

impl AsyncUdpSocket for Arc<UdpSocketInner> {
    fn create_sender(&self) -> Pin<Box<dyn UdpSender>> {
        Box::pin(TokioSender::new(self.clone(), |socket| {
            let socket = socket.clone();
            async move { socket.io.writable().await }
        }))
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &mut [io::IoSliceMut<'_>],
        meta: &mut [udp::RecvMeta],
    ) -> Poll<io::Result<usize>> {
        loop {
            ready!(self.io.poll_recv_ready(cx))?;
            match self.io.try_io(Interest::READABLE, || {
                self.inner.recv((&self.io).into(), bufs, meta)
            }) {
                Ok(res) => return Poll::Ready(Ok(res)),
                // `try_io` clears readiness only for `WouldBlock`. Looping on any other
                // error would spin: readiness stays asserted, so `poll_recv_ready`
                // completes at once and the recv fails again, without ever yielding.
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.io.local_addr()
    }

    fn may_fragment(&self) -> bool {
        self.inner.may_fragment()
    }

    fn max_receive_segments(&self) -> usize {
        self.inner.gro_segments()
    }
}

pin_project_lite::pin_project! {
    // Each sender keeps its own writable future so that concurrent senders don't overwrite
    // each other's wakers. The factory lets us replace the anonymous future in place
    // without boxing it on every send.
    struct TokioSender<MakeWritable, Writable> {
        socket: Arc<UdpSocketInner>,
        last_send_error: Option<Instant>,
        make_writable: MakeWritable,
        #[pin]
        writable: Writable,
    }
}

impl<MakeWritable, Writable> TokioSender<MakeWritable, Writable>
where
    MakeWritable: Fn(&Arc<UdpSocketInner>) -> Writable,
    Writable: Future<Output = io::Result<()>>,
{
    fn new(socket: Arc<UdpSocketInner>, make_writable: MakeWritable) -> Self {
        Self {
            writable: make_writable(&socket),
            socket,
            last_send_error: None,
            make_writable,
        }
    }

    // Inject the send operation so tests can exercise errors without filling a UDP buffer.
    fn poll_send_with(
        self: Pin<&mut Self>,
        transmit: &udp::Transmit<'_>,
        cx: &mut Context<'_>,
        mut try_send: impl FnMut(&UdpSocketInner, &udp::Transmit<'_>) -> io::Result<()>,
    ) -> Poll<io::Result<()>> {
        let mut this = self.project();
        loop {
            let result = ready!(this.writable.as_mut().poll(cx));
            // Reset the stored Future so that the next iteration can poll it again.
            this.writable.set((this.make_writable)(this.socket));
            result?;

            match try_send(this.socket, transmit) {
                // try_io clears stale readiness on WouldBlock. Poll the new future to
                // register our waker again or retry if the socket is already writable.
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => log_sendmsg_error(this.last_send_error, &e, transmit),
                Ok(()) => {}
            }
            return Poll::Ready(Ok(()));
        }
    }
}

impl<MakeWritable, Writable> UdpSender for TokioSender<MakeWritable, Writable>
where
    MakeWritable: Fn(&Arc<UdpSocketInner>) -> Writable + Send + Sync + 'static,
    Writable: Future<Output = io::Result<()>> + Send + Sync + 'static,
{
    fn poll_send(
        self: Pin<&mut Self>,
        transmit: &udp::Transmit<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_send_with(transmit, cx, UdpSocketInner::try_send)
    }

    fn max_transmit_segments(&self) -> usize {
        self.socket.inner.max_gso_segments()
    }
}

impl<MakeWritable, Writable> fmt::Debug for TokioSender<MakeWritable, Writable> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TokioSender")
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future,
        io::ErrorKind,
        net::{Ipv4Addr, UdpSocket},
        pin::pin,
        task::Waker,
    };

    use super::*;

    #[tokio::test]
    async fn non_would_block_send_errors_are_logged_and_ignored() {
        let (socket, tx) = setup();
        let mut sender = pin!(TokioSender::new(socket, |_| future::ready(Ok(()))));
        let mut cx = Context::from_waker(Waker::noop());

        let mut send = || {
            let result = sender
                .as_mut()
                .poll_send_with(&tx, &mut cx, |_, _| Err(ErrorKind::PermissionDenied.into()));
            assert!(matches!(result, Poll::Ready(Ok(()))));
            sender.last_send_error.unwrap()
        };
        let first = send();
        assert_eq!(send(), first);
    }

    fn setup() -> (Arc<UdpSocketInner>, udp::Transmit<'static>) {
        let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let tx = udp::Transmit {
            destination: sock.local_addr().unwrap(),
            ecn: None,
            contents: b"test",
            segment_size: None,
            src_ip: None,
        };
        let socket = Arc::new(UdpSocketInner {
            inner: udp::UdpSocketState::new((&sock).into()).unwrap(),
            io: tokio::net::UdpSocket::from_std(sock).unwrap(),
        });
        (socket, tx)
    }
}
