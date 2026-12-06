use std::{
    collections::HashMap, net::{Ipv4Addr, SocketAddr, SocketAddrV4}, pin::Pin, sync::Arc, time::Duration,
};

use futures::{SinkExt, StreamExt, task::AtomicWaker};
use kasesiki_netstack::{stack::StackBuilder, tcp};
use tokio::{
    io::copy_bidirectional, net::{TcpSocket, TcpStream, UdpSocket}, sync::mpsc::{self, UnboundedSender}, time::{Instant, Sleep, sleep},
};

pub struct Timer {
    inner: Pin<Box<Sleep>>,
}

impl tcp::Timer for Timer {
    fn reset(&mut self, dur: kasesiki_netstack::Duration) {
        self.inner.as_mut().reset(Instant::now() + dur.into());
    }
}

impl Future for Timer {
    type Output = ();

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let a = unsafe { self.map_unchecked_mut(|f| &mut f.inner) };
        a.poll(cx)
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let waker = Arc::new(AtomicWaker::new());
    let s = sleep(Instant::now().elapsed());

    let (stack, mut tcplistener, Some(udpsocket)) = StackBuilder::default()
        .timeout(None)
        .set_enable_udp(true)
        .filter_fn(Some(Box::new(|_addr, _port| true)))
        .build(waker.clone(), Timer { inner: Box::pin(s) })? else { panic!() };

    let mut cfg = tun2::Configuration::default();
    cfg.layer(tun2::Layer::L3);
    let fd = -1;
    if fd >= 0 {
        cfg.raw_fd(fd);
    } else {
        cfg.tun_name("tun7")
            .address("10.10.10.2")
            .destination("10.10.10.1")
            .mtu(tun2::DEFAULT_MTU);
        #[cfg(not(any(target_arch = "mips", target_arch = "mips64",)))]
        {
            cfg.netmask("255.255.255.0");
        }
        cfg.up();
    }

    let device = tun2::create_as_async(&cfg).unwrap();
    let framed = device.into_framed();
    let (mut tun_sink, mut tun_stream) = framed.split();

    let (mut stackr, mut stackw) = stack.split();
    let a = tokio::spawn(async move {
        while let Some(Ok(buf)) = tun_stream.next().await {
            if let Err(err) = stackr.send(buf.into()).await {
                println!("{err}")
            }
            waker.wake();
        }
    });

    let b = tokio::spawn(async move {
        while let Some(byte) = stackw.next().await {
            tun_sink.send(byte.into()).await.unwrap();
        }
    });

    tokio::spawn(async move {
        while let Some((mut stream, src, dst)) = tcplistener.next().await {
            tokio::spawn(async move {
                println!("new tcp connection: {:?} => {:?}", src, dst);
                match new_tcp_stream(dst).await {
                    Ok(mut remote_stream) => {
                        let _ = copy_bidirectional(&mut stream, &mut remote_stream).await;
                    }
                    Err(e) => println!(
                        "failed to new tcp stream {:?}=>{:?}, err: {:?}",
                        src, dst, e
                    ),
                }
            });
        }
    });

    tokio::spawn(async move {
        let (mut read, write) = udpsocket.split();
        let mut routetable: HashMap<(SocketAddr, SocketAddr), UnboundedSender<Vec<u8>>> = HashMap::new();

        while let Some((payload, src, dst)) = read.next().await {
            println!("udp payload len: {}, src: {}, dst: {}", payload.len(), src, dst);
            
            if let Some(tx) = routetable.get(&(src, dst)) {
                if !tx.is_closed() {
                    tx.send(payload).unwrap();
                    routetable.remove(&(src, dst));
                }
            } else {

                let mut tmp_write = write.clone();

                let (w, mut r) = mpsc::unbounded_channel();
                routetable.insert((src, dst), w);

                tokio::spawn(async move {
                    let real_dst = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), dst.port()));
                    let socket = UdpSocket::bind(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 0))).await.unwrap();
                    socket.connect(real_dst).await.unwrap();
                    socket.send(&payload).await.unwrap();

                    let mut buf = [0u8; 1500];
                    
                    loop {
                        tokio::select! {
                            _ = async {
                                while let Some(x) = r.recv().await {
                                    socket.send(&x).await.unwrap();
                                }
                            } => {}
                            Ok(size) = socket.recv(&mut buf) => {
                                let e = tmp_write.send((buf[..size].to_vec(), dst, src)).await;
                                if let Err(e) = e {
                                    println!("udp error: {e}");
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_secs(28)) => break
                        };
                    }
                });
            }
            

        }
    });

    let _ = tokio::join!(a, b);

    Ok(())
}

async fn new_tcp_stream<'a>(addr: SocketAddr) -> std::io::Result<TcpStream> {
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)?;
    socket.set_keepalive(true)?;
    socket.set_tcp_nodelay(true)?;
    socket.set_nonblocking(true)?;

    let stream = TcpSocket::from_std_stream(socket.into())
        .connect(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(127, 0, 0, 1),
            addr.port(),
        )))
        .await?;

    Ok(stream)
}
