//! First-frame protection for a negotiated E2 round. A complete tunnel
//! frame goes through the normal writer twice. No session operation is repeated.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use futures::{Sink, StreamExt, future};
use std::{
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use super::{ACTIVE, TcpHolePunchAdmission, TcpPunchTransport};
use crate::{
    connectivity::hole_punch::diagnostics::tunnel_protocol,
    packet::{PacketType, TCP_TUNNEL_HEADER_SIZE, ZCPacket},
    tunnel::{SinkError, Tunnel, ZCPacketSink, wrapper::TunnelWrapper},
};

// Include the TCP tunnel length field. Larger frames follow the original path.
const MAX_FRAME_BYTES: usize = 1024;
const SPACING: Duration = Duration::from_millis(48);

pub(super) struct Allowance {
    used: AtomicBool,
    identity: Option<tokio::sync::watch::Sender<Option<bool>>>,
}

impl Allowance {
    pub(super) fn checked_identity(&self, valid: bool) {
        if let Some(result) = &self.identity {
            result.send_replace(Some(valid));
        }
    }
}

pub(super) fn budget(transport: TcpPunchTransport, opt_in: Option<&str>) -> Option<Arc<Allowance>> {
    let spaced = match opt_in {
        Some("1") => false,
        Some("2") => true,
        _ => return None,
    };
    (transport == TcpPunchTransport::FakeTcp).then(|| {
        Arc::new(Allowance {
            used: AtomicBool::new(false),
            identity: spaced.then(|| tokio::sync::watch::channel(None).0),
        })
    })
}

fn handshake(packet: &ZCPacket, sender: TcpHolePunchAdmission) -> Option<&[u8]> {
    let header = packet.peer_manager_header()?;
    let expected = match sender {
        TcpHolePunchAdmission::Client => PacketType::NoiseHandshakeMsg1,
        TcpHolePunchAdmission::Server => PacketType::NoiseHandshakeMsg2,
    };
    if (header.packet_type != PacketType::HandShake as u8 && header.packet_type != expected as u8)
        || packet.batch_len() != 1
        || packet.payload_len() == 0
        || header.len.get() as usize != packet.payload_len()
    {
        return None;
    }
    let frame = packet.tunnel_payload();
    (frame.len() <= MAX_FRAME_BYTES - TCP_TUNNEL_HEADER_SIZE).then_some(frame)
}

// Flush the original *before* starting the delay. An iterator that simply
// sleeps between two items could leave both in the underlying write buffer.
// No background tasks. The first flush owns the timer and the sole copy.
struct FirstWriter {
    inner: Pin<Box<dyn ZCPacketSink>>,
    admission: TcpHolePunchAdmission,
    allowance: Arc<Allowance>,
    first_write: bool,
    pending: Option<ZCPacket>,
    due: bool,
    timer: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

// Only the client has proof that its initial request reached the peer.
// Server-side admission alone cannot acknowledge the reply. Rejection,
// on the other hand, always cancels the still-pending extra write.
fn cancel_copy(role: TcpHolePunchAdmission, outcome: Option<bool>) -> bool {
    outcome == Some(false) || (role == TcpHolePunchAdmission::Client && outcome == Some(true))
}

impl FirstWriter {
    fn poll_copy(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), SinkError>> {
        if self.pending.is_none() {
            return Poll::Ready(Ok(()));
        }
        if let Some(signal) = &self.allowance.identity {
            if !self.due && self.timer.is_none() {
                if let Err(e) = ready!(self.inner.as_mut().poll_flush(cx)) {
                    self.pending = None;
                    return Poll::Ready(Err(e));
                }
                let mut result = signal.subscribe();
                let role = self.admission;
                self.timer = Some(Box::pin(async move {
                    tokio::select! {
                        biased;
                        _ = result.wait_for(|v| cancel_copy(role, *v)) => {}
                        _ = tokio::time::sleep(SPACING) => {}
                    }
                }));
            }
            if let Some(timer) = self.timer.as_mut() {
                ready!(timer.as_mut().poll(cx));
                self.timer = None;
                self.due = true;
            }
            if cancel_copy(self.admission, *signal.borrow()) {
                self.pending = None;
                tracing::debug!("enhanced_tcp stage=first_cancel admission={:?}", self.admission);
                return Poll::Ready(Ok(()));
            }
        }
        let ready = ready!(self.inner.as_mut().poll_ready(cx));
        let frame = self.pending.take().expect("one pending handshake");
        self.timer = None;
        ready?;
        let len = frame.tunnel_payload().len() + TCP_TUNNEL_HEADER_SIZE;
        self.inner.as_mut().start_send(frame)?;
        tracing::debug!(
            "enhanced_tcp stage=first_copy protocol=faketcp admission={:?} bytes={} spaced={}",
            self.admission,
            len,
            self.allowance.identity.is_some()
        );
        Poll::Ready(Ok(()))
    }
}

impl Sink<ZCPacket> for FirstWriter {
    type Error = SinkError;
    fn start_send(mut self: Pin<&mut Self>, item: ZCPacket) -> Result<(), Self::Error> {
        let copy = (std::mem::take(&mut self.first_write)
            && handshake(&item, self.admission).is_some()
            && !self.allowance.used.swap(true, Ordering::Relaxed))
        .then(|| item.clone());
        self.inner.as_mut().start_send(item)?;
        self.pending = copy;
        Ok(())
    }
    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        ready!(self.poll_copy(cx))?;
        self.inner.as_mut().poll_ready(cx)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        ready!(self.poll_copy(cx))?;
        self.inner.as_mut().poll_flush(cx)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.pending = None;
        self.timer = None;
        self.inner.as_mut().poll_close(cx)
    }
}

pub(crate) fn protect(
    tunnel: Box<dyn Tunnel>,
    admission: TcpHolePunchAdmission,
) -> Box<dyn Tunnel> {
    // Resolve eligibility here, before MpscTunnel spawns an unscoped writer.
    let Ok(Some(sent)) = ACTIVE.try_with(|(_, _, sent)| sent.clone()) else {
        return tunnel;
    };
    let info = tunnel.info();
    if info.as_ref().and_then(|i| tunnel_protocol(&i.tunnel_type)) != Some("faketcp") {
        return tunnel;
    }
    tracing::debug!("enhanced_tcp stage=first_guard protocol=faketcp admission={admission:?}");
    let (reader, writer) = tunnel.split();
    let remote = match admission {
        TcpHolePunchAdmission::Client => TcpHolePunchAdmission::Server,
        TcpHolePunchAdmission::Server => TcpHolePunchAdmission::Client,
    };

    let writer = FirstWriter {
        inner: writer,
        admission,
        allowance: sent,
        first_write: true,
        pending: None,
        due: false,
        timer: None,
    };

    // One bounded, socket-local comparison. A late copy may follow ordinary
    // traffic. Compare the entire peer header and body, never a packet type alone.
    // A heartbeat can overtake the first response on the way to the client.
    let mut first_read = true;
    let mut original: Option<Box<[u8]>> = None;
    let reader = reader.filter_map(move |item| {
        if (first_read || original.is_some())
            && let Ok(packet) = &item
            && let Some(frame) = handshake(packet, remote)
        {
            if std::mem::take(&mut first_read) {
                original = Some(frame.into());
            } else if original.as_deref() == Some(frame) {
                tracing::debug!(
                    "enhanced_tcp stage=first_suppress protocol=faketcp admission={admission:?} bytes={}",
                    frame.len() + TCP_TUNNEL_HEADER_SIZE
                );
                original = None;
                return future::ready(None);
            }
        }
        future::ready(Some(item))
    });

    Box::new(TunnelWrapper::new_with_associate_data(
        reader,
        writer,
        info,
        Some(Box::new(tunnel)),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        packet::PEER_MANAGER_HEADER_SIZE,
        proto::common::TunnelInfo,
        tunnel::{StreamItem, TunnelError},
    };
    use TcpHolePunchAdmission::{Client, Server};
    use futures::{SinkExt, stream};
    use std::sync::Mutex;

    type Writes = Arc<Mutex<Vec<ZCPacket>>>;

    fn frame(kind: PacketType, body: &[u8]) -> ZCPacket {
        let mut packet = ZCPacket::new_with_payload(body);
        packet.fill_peer_manager_hdr(7, 0, kind as u8);
        packet
    }

    fn mock(label: Option<&str>, incoming: Vec<StreamItem>) -> (Box<dyn Tunnel>, Writes) {
        let writes = Writes::default();
        let output = writes.clone();
        let writer = futures::sink::unfold((), move |(), packet| {
            output.lock().unwrap().push(packet);
            future::ready(Ok::<_, TunnelError>(()))
        });
        let info = label.map(|label| TunnelInfo {
            tunnel_type: label.to_owned(),
            ..Default::default()
        });
        let tunnel = TunnelWrapper::new(stream::iter(incoming), writer, info);
        (Box::new(tunnel), writes)
    }

    async fn install(
        tunnel: Box<dyn Tunnel>,
        role: TcpHolePunchAdmission,
        sent: Option<Arc<Allowance>>,
    ) -> Box<dyn Tunnel> {
        ACTIVE
            .scope((77, Default::default(), sent), async {
                protect(tunnel, role)
            })
            .await
    }

    fn opted_in() -> Option<Arc<Allowance>> {
        budget(TcpPunchTransport::FakeTcp, Some("1"))
    }

    #[tokio::test(start_paused = true)]
    async fn first_copy_survives_a_twenty_ms_loss_window() {
        let (tunnel, writes) = mock(Some("faketcp_linux_bpf"), vec![]);
        let guarded = install(
            tunnel,
            Client,
            budget(TcpPunchTransport::FakeTcp, Some("2")),
        )
        .await;
        let (_, mut writer) = guarded.split();
        let first = frame(PacketType::HandShake, b"hello");
        let mut sending = Box::pin(writer.send(first));
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {},
            result = &mut sending => panic!("both frames already in the same burst: {result:?}"),
        }
        assert_eq!(
            writes.lock().unwrap().len(),
            1,
            "the original has already been flushed"
        );
        sending.await.unwrap();
        assert_eq!(writes.lock().unwrap().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn identity_resolution_cancels_only_unneeded_copies() {
        for (role, valid, expected) in [
            (Client, true, 1),
            (Server, true, 2),
            (Client, false, 1),
            (Server, false, 1),
        ] {
            let (tunnel, writes) = mock(Some("faketcp_linux_bpf"), vec![]);
            let sent = budget(TcpPunchTransport::FakeTcp, Some("2"));
            let guarded = install(tunnel, role, sent.clone()).await;
            let (_, mut writer) = guarded.split();
            let hello = frame(PacketType::HandShake, b"hello");
            let mut sending = Box::pin(writer.send(hello));
            assert!(futures::poll!(&mut sending).is_pending());
            assert_eq!(writes.lock().unwrap().len(), 1);
            ACTIVE
                .scope((77, Default::default(), sent), async {
                    assert_eq!(
                        super::super::matches_peer(if valid { 77 } else { 76 }, true),
                        valid
                    );
                })
                .await;
            sending.await.unwrap();
            assert_eq!(writes.lock().unwrap().len(), expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn closing_during_spacing_drops_the_copy_and_never_rearms() {
        let sent = budget(TcpPunchTransport::FakeTcp, Some("2"));
        for cancel in [true, false] {
            let (tunnel, writes) = mock(Some("faketcp"), vec![]);
            let guarded = install(tunnel, Client, sent.clone()).await;
            let (_, mut writer) = guarded.split();
            let hello = frame(PacketType::HandShake, b"hello");
            writer.feed(hello).await.unwrap();
            if cancel {
                assert!(futures::poll!(writer.flush()).is_pending());
                writer.close().await.unwrap();
                tokio::time::advance(SPACING * 2).await;
            } else {
                writer.flush().await.unwrap();
            }
            assert_eq!(writes.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn requires_active_paired_faketcp_and_preserves_metadata() {
        for opt in [None, Some(""), Some("0"), Some("true"), Some("1 ")] {
            assert!(budget(TcpPunchTransport::FakeTcp, opt).is_none());
        }
        assert!(budget(TcpPunchTransport::Tcp, Some("1")).is_none());
        for (label, active, sent) in [
            (Some("faketcp_linux_bpf"), false, opted_in()),
            (Some("faketcp_linux_bpf"), true, None),
            (Some("tcp"), true, opted_in()),
            (Some("faketcp_unknown"), true, opted_in()),
            (None, true, opted_in()),
        ] {
            let packet = frame(PacketType::HandShake, b"hello");
            let (tunnel, writes) = mock(label, vec![Ok(packet.clone()), Ok(packet.clone())]);
            let info = tunnel.info();
            let guarded = if active {
                install(tunnel, Client, sent).await
            } else {
                protect(tunnel, Client)
            };
            assert_eq!(guarded.info(), info);
            let (reader, mut writer) = guarded.split();
            writer.send(packet).await.unwrap();
            assert_eq!(reader.count().await, 2);
            assert_eq!(writes.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn one_copy_per_round_survives_fallback_without_rearming() {
        for (role, kind) in [
            (Client, PacketType::HandShake),
            (Server, PacketType::HandShake),
            (Client, PacketType::NoiseHandshakeMsg1),
            (Server, PacketType::NoiseHandshakeMsg2),
        ] {
            let sent = opted_in();
            for expected in [2, 1] {
                let (tunnel, writes) = mock(Some("faketcp_linux_bpf"), vec![]);
                let info = tunnel.info();
                let guarded = install(tunnel, role, sent.clone()).await;
                assert_eq!(guarded.info(), info);
                let (_, mut writer) = guarded.split();
                let hello = frame(kind, b"original");
                writer.send(hello.clone()).await.unwrap();
                writer.send(frame(kind, b"later")).await.unwrap();
                writer.send(frame(PacketType::Data, b"one")).await.unwrap();
                let writes = writes.lock().unwrap();
                assert_eq!(writes.len(), expected + 2);
                for copy in &writes[..expected] {
                    assert_eq!(copy.tunnel_payload(), hello.tunnel_payload());
                }
                assert_eq!(writes[expected].payload(), b"later");
                assert_eq!(writes[expected + 1].payload(), b"one");
            }
        }
    }

    #[tokio::test]
    async fn exact_copy_is_absorbed_even_after_data_and_errors_pass_through() {
        for (role, kind) in [
            (Client, PacketType::HandShake),
            (Server, PacketType::HandShake),
            (Client, PacketType::NoiseHandshakeMsg2),
            (Server, PacketType::NoiseHandshakeMsg1),
        ] {
            let first = frame(kind, b"handshake");
            let mut different_peer = first.clone();
            different_peer
                .mut_peer_manager_header()
                .unwrap()
                .from_peer_id
                .set(9);
            let data = frame(PacketType::Data, b"handshake");
            let incoming = vec![
                Ok(frame(PacketType::Ping, b"early")),
                Ok(first.clone()),
                Ok(different_peer.clone()),
                Ok(frame(kind, b"different")),
                Ok(data.clone()),
                Ok(first.clone()),
                Ok(data.clone()),
                Ok(frame(PacketType::NoiseHandshakeMsg3, b"last")),
                Err(TunnelError::Shutdown),
            ];
            let (tunnel, _) = mock(Some("faketcp"), incoming);
            let guarded = install(tunnel, role, opted_in()).await;
            let (mut reader, _) = guarded.split();
            for want in [
                frame(PacketType::Ping, b"early"),
                first,
                different_peer,
                frame(kind, b"different"),
                data.clone(),
                data,
                frame(PacketType::NoiseHandshakeMsg3, b"last"),
            ] {
                let actual = reader.next().await.unwrap().unwrap();
                assert_eq!(actual.tunnel_payload(), want.tunnel_payload());
            }
            assert!(matches!(
                reader.next().await,
                Some(Err(TunnelError::Shutdown))
            ));
            assert!(reader.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn missing_first_copy_never_synthesizes_a_handshake() {
        for received in 0usize..=2 {
            let incoming = (0..received)
                .map(|_| Ok(frame(PacketType::HandShake, b"hello")))
                .collect();
            let (tunnel, _) = mock(Some("faketcp_linux_bpf"), incoming);
            let guarded = install(tunnel, Server, opted_in()).await;
            assert_eq!(guarded.split().0.count().await, received.min(1));
        }
    }

    #[tokio::test]
    async fn size_limit_and_first_write_only_exclude_other_packets() {
        const LIMIT: usize = MAX_FRAME_BYTES - TCP_TUNNEL_HEADER_SIZE - PEER_MANAGER_HEADER_SIZE;
        let valid = frame(PacketType::HandShake, &[1; LIMIT]);
        assert!(handshake(&valid, Client).is_some());
        let mut malformed = valid.clone();
        malformed.mut_peer_manager_header().unwrap().len.set(1);
        for packet in [
            frame(PacketType::HandShake, &[1; LIMIT + 1]),
            frame(PacketType::HandShake, b""),
            frame(PacketType::Data, b"payload"),
            frame(PacketType::Ping, b"ping"),
            frame(PacketType::RelayHandshake, b"relay"),
            frame(PacketType::NoiseHandshakeMsg2, b"opposite"),
            frame(PacketType::NoiseHandshakeMsg3, b"third"),
            ZCPacket::batch(vec![valid.clone(), valid.clone()]),
            ZCPacket::new_nic_packet(),
            malformed,
        ] {
            let (tunnel, writes) = mock(Some("faketcp"), vec![]);
            let guarded = install(tunnel, Client, opted_in()).await;
            let (_, mut writer) = guarded.split();
            writer.send(packet).await.unwrap();
            writer.send(valid.clone()).await.unwrap();
            assert_eq!(writes.lock().unwrap().len(), 2);
        }
    }
}
