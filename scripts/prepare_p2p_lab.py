"""Prepare a detached C/D/E test tree. Never builds, installs or starts a service.

Run from an EasyTier checkout with Python 3.10+ and Git:
    python scripts/prepare_p2p_lab.py <new-directory-outside-the-checkout>

Only --tcp-step-v1 adds the optional signed TCP step to the two messages
in the exported copy. It requires the same opt-in on both test processes.

Only the caller-selected, new directory gets test hooks. Use the printed
private Cargo target directory. Do not run the resulting test build on a
host network. Tests use two enrolled members in a QEMU guest with -nic none.
"""
from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
PUNCH = "easytier-core/src/connectivity/hole_punch/"
# Also support reviewing the uncommitted experiment before adding any files.
MODULES = (
    "tcp/lab.rs",
    "tcp/trial.rs",
    "tcp/initial_frame.rs",
    "tcp/paired.rs",
    "tcp/schedule.rs",
    "tcp/hybrid.rs",
    "udp/sequence.rs",
    "udp/paired.rs",
    "udp/client/paired.rs",
    "udp/lab.rs",
    "udp/study.rs",
)
BOUNDARY = re.compile(r"(?m)^[ \t]*#\[cfg\(test\)\] // CDE-LAB\n")


def instrument(name: str, text: str) -> str:
    """Use exact context for in-guest fault injection and timing observations."""
    inserts: list[tuple[int, str]] = []
    for before, after, addition in INSTRUMENTATION.get(name, ()):
        anchor = before + after
        if not anchor.strip() or text.count(anchor) != 1:
            raise ValueError(f"Unexpected instrumentation context in {name}: {anchor!r}")
        inserts.append((text.index(anchor) + len(before), addition))
    # Locate all anchors before insertion. Two events can share a source line.
    for index, addition in sorted(inserts, reverse=True):
        text = text[:index] + addition + text[index:]
    return text


STEP_PROTO = "easytier-proto/proto/peer_rpc.proto"
STEP_INPUTS = {STEP_PROTO, PUNCH + "tcp.rs", PUNCH + "tcp/lab.rs"}


def export_step(name: str, data: bytes) -> bytes:
    """Modify only the detached test copy. No new RPC or other address field."""
    if name not in STEP_INPUTS:
        return data
    text = data.decode("utf-8").replace("\r\n", "\n")

    def change(old: str, new: str) -> None:
        nonlocal text
        if text.count(old) != 1:
            raise ValueError(f"Unexpected TCP step context in {name}: {old!r}")
        text = text.replace(old, new)

    if name == STEP_PROTO:
        for kind, addr in (("Request", "connector"), ("Response", "listener")):
            original = (
                f"message TcpHolePunch{kind} {{ common.SocketAddr {addr}_mapped_addr = 1; }}"
            )
            change(original, original[:-1] + "optional sint32 tcp_step_v1 = 2; }")
    elif name.endswith("lab.rs"):
        change("const STEP_WIRE: bool = false;", "const STEP_WIRE: bool = true;")
    else:
        # The real mapped address remains untouched. Only the requester
        # produces an offer, and the responder only replies to a valid offer.
        outgoing = "        let req = TcpHolePunchRequest {\n"
        change(outgoing, """        let offered_step =
            lab::step_offer(&round, local_port, local_mapped_addr, self.stun.as_ref())?;
""" + outgoing + "            tcp_step_v1: offered_step,\n")
        reply = "        let remote_mapped_addr = remote_mapped_addr.into();\n"
        change(reply, reply + """        lab::step_exchange(
            &mut round, local_port, local_mapped_addr, remote_mapped_addr,
            offered_step, response.tcp_step_v1, self.stun.as_ref(),
        )?;
""")
        inbound = "        let local_port = select_local_port(\n"
        change(inbound, """        lab::check_request(&round, input.tcp_step_v1)?;
""" + inbound)
        server = '            "tcp hole punch rpc responding with listener mapped addr and start connecting"\n        );\n'
        change(server, server + """        let reply_step = lab::step_exchange(
            &mut round, local_port, local_mapped_addr, remote_mapped_addr,
            None, input.tcp_step_v1, self.stun.as_ref(),
        )?;
""")
        for head in ("return Ok", "Ok"):
            opening = "\n        " + ("    " if head.startswith("return") else "")
            make = opening + head + "(TcpHolePunchResponse {"
            change(make, make + opening + "    tcp_step_v1: reply_step,")
    return text.encode("utf-8")


def prepare(folder: Path, *, tcp_step_v1: bool = False) -> None:
    folder = folder.resolve()
    if folder.is_relative_to(ROOT) or folder.exists():
        raise ValueError("Choose a new output directory outside the checkout")
    tracked = subprocess.check_output(
        ["git", "ls-files", "--cached", "-z"], cwd=ROOT
    ).decode("utf-8")
    entries = set(tracked.strip("\0").split("\0"))
    entries.update(PUNCH + path for path in MODULES)
    if not set(INSTRUMENTATION).issubset(entries):
        raise ValueError("Missing laboratory inputs in this checkout")
    if tcp_step_v1 and not STEP_INPUTS.issubset(entries):
        raise ValueError("Missing inputs for optional TCP step export")
    folder.mkdir(parents=True)
    (folder / "target").mkdir()
    target = folder / "src"
    checksums = []
    hooks = 0
    for name in sorted(entries):
        if name.startswith(("docs/", ".github/")):
            continue
        path = (ROOT / name).resolve()
        dest = target / name
        if not path.is_relative_to(ROOT) or not dest.resolve().is_relative_to(target):
            raise ValueError(f"Out-of-tree path: {name}")
        data = path.read_bytes()
        if name.endswith(".rs") and name.startswith(("easytier-core/", "easytier/")):
            code = data.decode("utf-8").replace("\r\n", "\n")
            if name.startswith(PUNCH) or name in (
                "easytier-core/src/peers/peer_manager.rs",
                "easytier-core/src/connectivity/stun/collector.rs",
            ):
                code, count = BOUNDARY.subn("", code)
                hooks += count
            if name in INSTRUMENTATION or "// CDE-LAB" in data.decode("utf-8"):
                data = instrument(name, code).encode("utf-8")
        if tcp_step_v1:
            data = export_step(name, data)
        checksums.append(f"{hashlib.sha256(data).hexdigest()}  {name}\n")
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.open("xb") as stream:
            stream.write(data)
    if not hooks:
        raise ValueError("No C/D/E test hooks in this source tree")
    (folder / "source.sha256").write_text("".join(checksums), encoding="utf-8")
    print(f"Prepared {hooks} test-only hooks in {target}")
    print(f"Use a dedicated CARGO_TARGET_DIR={folder / 'target'}")


# (text before insertion, text after insertion, laboratory-only Rust)
# These entries never reach a normal build. Keep payloads out of traces.
INSTRUMENTATION = {
    # Exact frame-window fault injection, entirely downstream of the
    # network. The gateway's independent length-based tests remain separate.
    "easytier-core/src/connectivity/hole_punch/tcp/initial_frame.rs": (
        (
            '',
            '    let reader = reader.filter_map(move |item| {\n',
            r'''    let burst_ms = match std::env::var("KDU_E_FAULT").as_deref() {
        Ok("burst20") => Some(20u128),
        Ok("burst80") => Some(80u128),
        _ => None,
    };
    let mut erased: Option<(std::time::Instant,Box<[u8]>)> = None;
''',
        ),
        (
            '    let reader = reader.filter_map(move |item| {\n',
            '',
            r'''        if let Some(window)=burst_ms
            && let Ok(packet)=&item
            && let Some(frame)=handshake(packet,remote)
        {
            let first=erased.is_none();
            let (start,original)=erased.get_or_insert_with(||(std::time::Instant::now(),frame.into()));
            let age=start.elapsed().as_millis();
            let identical=original.as_ref()==frame;
            let drop_frame=identical && age<window;
            tracing::info!("CDE_E stage=erasure window_ms={} first={} age_ms={} identical={} drop={} bytes={}",
                window, first, age, identical, drop_frame, frame.len()+TCP_TUNNEL_HEADER_SIZE);
            if drop_frame {return future::ready(None);}
        }
''',
        ),
    ),
    "easytier-core/src/connectivity/hole_punch/tcp/hybrid.rs": (
        (
            "",
            "    let pending = host.connect_tcp(options);\n",
            r'''    let _occupied = if std::env::var("KDU_E_FAULT").as_deref() == Ok("occupied") {
        let existing = tokio::net::TcpSocket::new_v4()?;
        let result=existing.bind(bind);
        tracing::info!(?result, ?bind, "CDE_E fault=occupied");
        result?;
        Some(existing)
    } else { None };
    if std::env::var("KDU_E_FAULT").as_deref() == Ok("early") && r.role == Role::Initiator {
        tracing::info!("CDE_E fault=early");
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    }
''',
        ),
    ),
    "easytier-core/src/connectivity/hole_punch/tcp.rs": (
        (
            '',
            '        let connection =\n',
            r'''        let _occupied = if observation.is_some() && std::env::var("KDU_E_FAULT").as_deref() == Ok("occupied") {
            let existing = tokio::net::TcpSocket::new_v4()?;
            let result=existing.bind(bind_addr);
            tracing::info!(?result, ?bind_addr, "CDE_E fault=occupied");
            result?;
            Some(existing)
        } else {None};
        if observation.is_some() && max_attempts==1 && std::env::var("KDU_E_FAULT").as_deref() == Ok("early") {
            tracing::info!("CDE_E fault=early");
            tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        }
''',
        ),
        (
            '',
            '        let listener = self\n',
            r'''        if round.is_some() && std::env::var("KDU_E_FAULT").as_deref() == Ok("late") {
            tracing::info!("CDE_E fault=late");
            tokio::time::sleep(std::time::Duration::from_millis(1300)).await;
        }
''',
        ),
    ),
    "easytier-core/src/connectivity/hole_punch/udp/server.rs": (
        (
            '',
            '        let Ok(mut locked_task) = self.task.try_lock() else {\n',
            r'''        if permit.is_some() && std::env::var("KDU_E_FAULT").as_deref() == Ok("busy") {
            tracing::info!("CDE_U fault=busy");
            return busy_resp;
        }
''',
        ),
    ),
    "easytier-core/src/peers/peer_manager.rs": (
        (
            '        }\n',
            '        Ok((peer_id, conn_id))\n',
            r'''
        if origin == PeerConnectionOrigin::TcpHolePunch {
            tracing::info!("CDE_E stage=admission side=client local_id={} peer={} same_network={}", self.my_peer_id, peer_id, is_local_network);
        }
''',
        ),
        (
            '        tracing::info!("add tunnel as server done");\n',
            '',
            r'''
        if origin == PeerConnectionOrigin::TcpHolePunch {
            tracing::info!("CDE_E stage=admission side=server local_id={} peer={} same_network={}", self.my_peer_id, peer_id, is_local_network);
        }
''',
        ),
    ),
    "easytier-core/src/connectivity/hole_punch/tcp/lab.rs": (
        (
            '    let expected = round.peer;\n',
            '',
            r'''    let expected = if std::env::var("KDU_E_FAULT").as_deref() == Ok("wrongid") {expected ^ 1} else {expected};
''',
        ),
    ),
    "easytier/src/socket/fake_tcp/mod.rs": (
        (
            '    read_state: FakeTcpReadState,\n',
            '',
            r'''    cde_seen_payload: bool,
''',
        ),
        (
            '            read_state: FakeTcpReadState::Buffered(received),\n',
            '',
            r'''            cde_seen_payload: false,
''',
        ),
        (
            '                    output.put_slice(&buffer.split_to(length));\n',
            '',
            r'''                    if length != 0 && !this.cde_seen_payload {
                        this.cde_seen_payload = true;
                        tracing::info!("CDE_E stage=first_payload protocol=faketcp local={} remote={}", this.socket.local_addr(), this.socket.remote_addr());
                    }
''',
        ),
        (
            '',
            '        Ok(Self {\n',
            r'''        tracing::info!("CDE_E stage=receive_ready protocol=faketcp route=accept local={} remote={}", local_addr, peer_addr);
''',
        ),
        (
            '',
            '            let socket = self\n',
            r'''            easytier_core::connectivity::hole_punch::record_driver_progress(true);
            tracing::info!("CDE_E stage=os_tcp protocol=faketcp route=accept local={} remote={}", self.local_addr, remote_addr);
''',
        ),
        (
            '',
            '    let os_stream = os_socket.connect(remote_addr).await?;\n',
            r'''    if std::env::var("KDU_E_FAULT").as_deref() == Ok("prewait") {tracing::info!("CDE_E fault=prewait"); tokio::time::sleep(std::time::Duration::from_millis(3600)).await;}
    easytier_core::connectivity::hole_punch::record_driver_progress(false);
    tracing::info!("CDE_E stage=receive_ready protocol=faketcp route=connect local={} remote={}", local_addr, remote_addr);
''',
        ),
        (
            '    let os_stream = os_socket.connect(remote_addr).await?;\n',
            '',
            r'''    easytier_core::connectivity::hole_punch::record_driver_progress(true);
    tracing::info!("CDE_E stage=os_tcp protocol=faketcp route=connect local={} remote={}", local_addr, remote_addr);
    if std::env::var("KDU_E_FAULT").as_deref() == Ok("postwait") {tracing::info!("CDE_E fault=postwait");tokio::time::sleep(std::time::Duration::from_millis(3600)).await;}
''',
        ),
    ),
}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--tcp-step-v1", action="store_true",
                        help="Allow signed TCP steps in this detached paired test export only")
    args = parser.parse_args()
    prepare(args.folder, tcp_step_v1=args.tcp_step_v1)
