// SPDX-License-Identifier: Apache-2.0

use std::io;
use std::io::{IoSlice, IoSliceMut};
use std::net::{Shutdown, SocketAddr};

use socket2::SockRef;
use tokio::io::Interest;
use tokio::net::TcpStream;

use crate::Transport;

/// Raw TCP byte transport.
pub struct TcpTransport {
    stream: TcpStream,
}

impl TcpTransport {
    pub fn new(stream: TcpStream) -> Self {
        Self { stream }
    }

    pub async fn connect_endpoint(remote: SocketAddr) -> io::Result<Self> {
        let socket = if remote.is_ipv4() {
            tokio::net::TcpSocket::new_v4()?
        } else {
            tokio::net::TcpSocket::new_v6()?
        };
        socket.set_nodelay(true)?;
        socket.connect(remote).await.map(Self::new)
    }

    pub async fn readable(&self) -> io::Result<()> {
        self.stream.readable().await
    }

    pub async fn writable(&self) -> io::Result<()> {
        self.stream.writable().await
    }

    pub fn shutdown(&self) -> io::Result<()> {
        match SockRef::from(&self.stream).shutdown(Shutdown::Both) {
            Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(()),
            result => result,
        }
    }

    #[cfg(test)]
    pub(crate) fn try_write(&self, source: &[u8]) -> io::Result<usize> {
        self.stream.try_write(source)
    }
}

impl Transport for TcpTransport {
    #[inline]
    fn try_read_vectored(&self, destination: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        // `try_read_vectored` keeps readiness set after a successful read. A
        // short read means the socket is drained, so clear readiness ourselves
        // (as tokio's `poll_read` does); otherwise the next `readable()` returns
        // immediately and costs a wasted `readv` that fails with EAGAIN. Tokio
        // ignores the clear if a newer readiness event arrived in the meantime.
        let capacity: usize = destination.iter().map(|slice| slice.len()).sum();
        let mut read = 0;
        let result = self.stream.try_io(Interest::READABLE, || {
            read = self.stream.try_read_vectored(destination)?;
            // Zero is EOF and must stay observable by the next read.
            if read != 0 && read < capacity {
                Err(io::ErrorKind::WouldBlock.into())
            } else {
                Ok(())
            }
        });
        match result {
            Ok(()) => Ok(read),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock && read != 0 => Ok(read),
            Err(error) => Err(error),
        }
    }

    #[inline]
    fn try_write_vectored(&self, source: &[IoSlice<'_>]) -> io::Result<usize> {
        self.stream.try_write_vectored(source)
    }
}
