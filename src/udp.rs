use std::{io::ErrorKind::InvalidData, net::SocketAddr, task::{Poll::{self, Pending, Ready}, ready}};

use bytes::Bytes;
use etherparse::PacketBuilder;
use futures::{SinkExt, StreamExt, channel::mpsc::{UnboundedReceiver, UnboundedSender}};
use smoltcp::wire::UdpPacket;

use crate::stack::{FilterType, IpPacket};

pub struct UdpSocket {
    udp_rx: UnboundedReceiver<IpPacket<Bytes>>,
    stack_tx: UnboundedSender<Bytes>,
    filter_fn: FilterType,
}

impl UdpSocket {
    pub fn new(
        udp_rx: UnboundedReceiver<IpPacket<Bytes>>,
        stack_tx: UnboundedSender<Bytes>,
        filter_fn: FilterType,
    ) -> UdpSocket {
        UdpSocket { udp_rx, stack_tx, filter_fn }
    }

    pub fn split(self) -> (ReadHalf, WriteHalf) {
        (
            ReadHalf {
                udp_rx: self.udp_rx,
                filter_fn: self.filter_fn,
            },
            WriteHalf {
                stack_tx: self.stack_tx,
            },
        )
    }

    pub fn before_poll(&mut self) -> (&mut UnboundedReceiver<IpPacket<Bytes>>, &mut FilterType) {
        (&mut self.udp_rx, &mut self.filter_fn)
    }
}

pub struct ReadHalf {
    udp_rx: UnboundedReceiver<IpPacket<Bytes>>,
    filter_fn: FilterType,
}

#[derive(Clone)]
pub struct WriteHalf {
    stack_tx: UnboundedSender<Bytes>,
}

impl WriteHalf {
    pub(crate) fn into_inner(self) -> UnboundedSender<Bytes> {
        self.stack_tx
    }
}

impl ReadHalf {
    pub fn repair(self, write: WriteHalf) -> UdpSocket {
        UdpSocket { udp_rx: self.udp_rx, stack_tx: write.into_inner(), filter_fn: self.filter_fn }
    }

    pub fn before_poll(&mut self) -> (&mut UnboundedReceiver<IpPacket<Bytes>>, &mut FilterType) {
        (&mut self.udp_rx, &mut self.filter_fn)
    }
}

impl futures::Stream for ReadHalf {
    type Item = (Vec<u8>, SocketAddr, SocketAddr);

    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        let (udp_rx, filter_fn) = self.before_poll();
        udp_poll(udp_rx, filter_fn, cx)
    }
}

impl futures::Sink<(Vec<u8>, SocketAddr, SocketAddr)> for WriteHalf {
    
    type Error = std::io::Error;

    fn poll_ready(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        
        self.stack_tx.poll_ready(cx).map(|f| f.map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stack pipe is disconnected")))
    }

    fn start_send(mut self: std::pin::Pin<&mut Self>, item: (Vec<u8>, SocketAddr, SocketAddr)) -> Result<(), Self::Error> {
        let (data, src, dst) = item;

        self.stack_tx.start_send(build_udp_msg(data, src, dst)?).map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stack pipe is disconnected"))
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.stack_tx.poll_flush_unpin(cx)
        .map(|f| f.map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stack pipe is disconnected")))
        
    }

    fn poll_close(mut self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.stack_tx.disconnect();
        Ready(Ok(()))
    }
}

impl futures::Stream for UdpSocket {
    type Item = (Vec<u8>, SocketAddr, SocketAddr);

    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        let (udp_rx, filter_fn) = self.before_poll();
        udp_poll(udp_rx, filter_fn, cx)
    }
}

impl futures::Sink<(Vec<u8>, SocketAddr, SocketAddr)> for UdpSocket {
    
    type Error = std::io::Error;

    fn poll_ready(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        
        self.stack_tx.poll_ready(cx).map(|f| f.map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stack pipe is disconnected")))
    }

    fn start_send(mut self: std::pin::Pin<&mut Self>, item: (Vec<u8>, SocketAddr, SocketAddr)) -> Result<(), Self::Error> {
        let (data, src, dst) = item;
        
        self.stack_tx.start_send(build_udp_msg(data, src, dst)?).map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stack pipe is disconnected"))
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.stack_tx.poll_flush_unpin(cx)
        .map(|f| f.map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "stack pipe is disconnected")))
        
    }

    fn poll_close(mut self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.stack_tx.disconnect();
        Ready(Ok(()))
    }
}

pub fn udp_poll(udp_rx: &mut UnboundedReceiver<IpPacket<Bytes>>, filter_fn: &mut FilterType, cx: &mut std::task::Context<'_>) -> Poll<Option<(Vec<u8>, SocketAddr, SocketAddr)>> {
    let Some(packet) = ready!(udp_rx.poll_next_unpin(cx)) else {
        return Poll::Ready(None);
    };
    
    

    let src_addr = packet.src_addr();
    let dst_addr = packet.dst_addr();

    let range = packet.size();
    let frame = packet.take();

    let Ok(packet) = UdpPacket::new_checked(&frame[range]) else {
        cx.waker().wake_by_ref();
        return Pending;
    };

    if let Some(f) = &filter_fn
        && !f(src_addr, packet.dst_port())
    {
        cx.waker().wake_by_ref();
        return Pending;
    }

    let srcaddr = SocketAddr::new(src_addr, packet.src_port());
    let dstaddr = SocketAddr::new(dst_addr, packet.dst_port());

    Ready(Some((packet.payload().to_vec(), srcaddr, dstaddr)))
}

pub fn build_udp_msg(data: Vec<u8>, src: SocketAddr, dst: SocketAddr) -> std::io::Result<Bytes> {
    let builder = match (src, dst) {
        (SocketAddr::V4(src), SocketAddr::V4(dst)) => {
            PacketBuilder::ipv4(src.ip().octets(), dst.ip().octets(), 20)
                .udp(src.port(), dst.port())
        }
        (SocketAddr::V6(src), SocketAddr::V6(dst)) => {
            PacketBuilder::ipv6(src.ip().octets(), dst.ip().octets(), 20)
                .udp(src.port(), dst.port())
        }
        _ => {
            return Err(std::io::Error::new(InvalidData, "src or destination type unmatch"));
        }
    };

    let mut msg = Vec::with_capacity(builder.size(data.len()));
    builder
        .write(&mut msg, &data)
        .map_err(|err| std::io::Error::other(format!("PacketBuilder::write: {err}")))?;
    Ok(msg.into())
}