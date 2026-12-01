"""End-to-end tests over real UDP between the console Dialer and MockPhone."""

from __future__ import annotations

import asyncio
import socket
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mockphone.phone import MockPhone, PhoneConfig  # noqa: E402
from sipconsole.dialer import Dialer, DialerConfig  # noqa: E402


PORT = 5600


async def _setup(phone_config: PhoneConfig | None = None):
    global PORT
    PORT += 1
    console_port = PORT
    PORT += 1
    phone_port = PORT
    config = phone_config or PhoneConfig(
        provisional_delay=0.05, final_delay=0.4, retransmit_200=0,
    )
    phone = MockPhone(config, port=phone_port)
    await phone.start()
    dialer = Dialer(DialerConfig(
        sip_bind_host="127.0.0.1",
        sip_bind_port=console_port,
        advertise_host="127.0.0.1",
        phone_host="127.0.0.1",
        phone_port=phone_port,
    ))
    await dialer.start()
    return dialer, phone


async def _teardown(dialer: Dialer, phone: MockPhone) -> None:
    await dialer.stop()
    await phone.stop()


TOPO_PORT = 6400


async def _setup_topology(gw_config: PhoneConfig | None = None,
                          ext_config: PhoneConfig | None = None):
    """Gateway (original INVITE receiver) + separate Contact extension."""
    global TOPO_PORT
    TOPO_PORT += 1
    console_port = TOPO_PORT
    TOPO_PORT += 1
    gw_port = TOPO_PORT
    TOPO_PORT += 1
    ext_port = TOPO_PORT
    gw = MockPhone(gw_config or PhoneConfig(
        provisional_delay=0.05, final_delay=0.25, retransmit_200=0,
        contact_host="127.0.0.1", contact_port=ext_port,
    ), port=gw_port)
    ext = MockPhone(ext_config or PhoneConfig(
        provisional_delay=0.05, final_delay=0.2), port=ext_port)
    await gw.start()
    await ext.start()
    dialer = Dialer(DialerConfig(
        sip_bind_host="127.0.0.1",
        sip_bind_port=console_port,
        advertise_host="127.0.0.1",
        phone_host="127.0.0.1",
        phone_port=gw_port,
    ))
    await dialer.start()
    return dialer, gw, ext, gw_port, ext_port


async def _teardown_topology(dialer: Dialer, gw: MockPhone, ext: MockPhone) -> None:
    await dialer.stop()
    await gw.stop()
    await ext.stop()


def _inject_200(dialer: Dialer, call, contact_host: str, contact_port: int = 5060):
    """Inject a forged INVITE 200 (as if relayed by the gateway)."""
    from sipconsole import sip
    response = sip.make_response(
        call.invitation, 200, to_tag=sip.make_tag(),
        extra_headers=[("Contact", f"<sip:ext@{contact_host}:{contact_port}>")],
    )
    dialer.on_datagram(response.to_bytes(), ("127.0.0.1", 1))


async def wait_for(predicate, timeout: float = 3.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached in time")


def methods(phone: MockPhone, call_no: int, direction: str = "in") -> list[str]:
    return [entry["method"] or str(entry["status"])
            for entry in phone.received_for(call_no) if entry["direction"] == direction]


def run(coro):
    return asyncio.run(coro)


def test_normal_dial_answer_hangup():
    async def scenario():
        dialer, phone = await _setup()
        try:
            call = await dialer.dial("8000")
            await wait_for(lambda: call.state == "answered")
            await wait_for(lambda: call.ack_count == 1)
            await wait_for(lambda: methods(phone, call.call_no) == ["INVITE", "ACK"])
            dialer.hangup(call.call_no)
            await wait_for(lambda: call.state == "ended")
            await wait_for(lambda: methods(phone, call.call_no) == ["INVITE", "ACK", "BYE"])
            assert call.bye_count == 1
            assert dialer.current_call_no is None
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_hangup_during_ringing_sends_cancel_then_dial_next():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.05, final_delay=0.3,
            final_after_cancel_delay=0.4, retransmit_200=0))
        try:
            call = await dialer.dial("8001")
            await wait_for(lambda: call.provisional_received)
            dialer.hangup(call.call_no)
            assert dialer.current_call_no is None
            second = await dialer.dial("8002")       # redial while first is pending
            await wait_for(lambda: "CANCEL" in methods(phone, call.call_no))
            await wait_for(lambda: call.cancel_confirmed)
            await wait_for(lambda: call.final_received)
            await wait_for(lambda: call.state == "ended")
            assert methods(phone, call.call_no) == ["INVITE", "CANCEL", "ACK"]
            assert second.call_no == call.call_no + 1
            # second call is untouched by the first call's 487
            await wait_for(lambda: second.state == "answered")
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_cancel_200_does_not_ack_invite_487():
    """The CANCEL 200 must not be mistaken for the INVITE final response."""
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.05, final_delay=0.5,
            final_after_cancel_delay=0.7, retransmit_200=0))
        try:
            call = await dialer.dial("8003")
            await wait_for(lambda: call.provisional_received)
            dialer.hangup(call.call_no)
            await wait_for(lambda: call.cancel_confirmed)
            assert not call.final_received
            assert call.state == "cancelling"
            await wait_for(lambda: call.final_received, timeout=2.0)
            assert call.ack_count == 1  # ACK to 487, not to the CANCEL 200
            assert "ACK" in methods(phone, call.call_no)
            assert call.final_response.status_code == 487
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_old_invite_200_after_hangup_ack_and_single_bye():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.05, final_delay=0.3,
            final_after_cancel_delay=0.6, retransmit_200=3,
            retransmit_interval=0.2, answer_after_cancel=True))
        try:
            call = await dialer.dial("8004")
            await wait_for(lambda: call.provisional_received)
            dialer.hangup(call.call_no)
            # 200 races in despite CANCEL; retransmitted three more times.
            await wait_for(lambda: call.ack_count >= 4, timeout=3.0)
            await wait_for(lambda: call.bye_count == 1)
            await wait_for(lambda: call.state == "ended")
            assert call.bye_count == 1, "exactly one BYE per dialog"
            sent = methods(phone, call.call_no)
            assert sent[0] == "INVITE" and sent[1] == "CANCEL"
            assert sent.count("BYE") == 1
            assert sent.count("ACK") == 4  # original 200 + 3 retransmissions
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_stale_responses_do_not_touch_current_call():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.3, final_delay=0.6,
            final_after_cancel_delay=0.5))
        try:
            old = await dialer.dial("8005")
            dialer.hangup(old.call_no)
            current = await dialer.dial("8006")
            assert dialer.current_call_no == current.call_no

            # Inject a forged 200 for the old INVITE directly at the dialer.
            # Its Contact is the real answering endpoint (the mock phone), so
            # the Contact-routed ACK/BYE really land on that phone.
            forged = _forge_200_for(dialer, old)
            dialer.on_datagram(forged, ("127.0.0.1", 1))
            await wait_for(lambda: old.ack_count == 1, timeout=2.0)
            await wait_for(lambda: old.bye_count == 1, timeout=2.0)

            assert dialer.current_call_no == current.call_no
            assert current.state != "ended"
            assert current.final_response is None
            assert old.ack_count == 1
            assert old.bye_count == 1
            # and the phone really got the BYE on the old dialog
            await wait_for(lambda: "BYE" in methods(phone, old.call_no))
            assert "BYE" not in methods(phone, current.call_no)
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def _forge_200_for(dialer: Dialer, call) -> bytes:
    from sipconsole import sip
    invite = call.invitation
    assert invite is not None
    # Contact points at the original mock phone (the answering endpoint here).
    contact = f"<sip:phone@{dialer.config.phone_host}:{dialer.config.phone_port}>"
    response = sip.make_response(invite, 200, to_tag=sip.make_tag(),
                                 extra_headers=[("Contact", contact)])
    return response.to_bytes()


def test_retransmitted_provisional_does_not_resend_cancel():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.05, final_delay=0.5,
            final_after_cancel_delay=0.6))
        try:
            call = await dialer.dial("8007")
            await wait_for(lambda: call.provisional_received)
            dialer.hangup(call.call_no)
            await wait_for(lambda: call.cancel_sent)
            phone.send_provisional_retransmit(call)
            await asyncio.sleep(0.05)
            assert methods(phone, call.call_no).count("CANCEL") == 1
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_hangup_before_provisional_cancels_on_first_provisional():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.2, final_delay=0.5,
            final_after_cancel_delay=0.6))
        try:
            call = await dialer.dial("8008")
            dialer.hangup(call.call_no)  # no provisional yet
            assert call.state == "hangup_pending"
            assert not call.cancel_sent
            await wait_for(lambda: call.cancel_sent, timeout=2.0)
            await wait_for(lambda: call.state == "ended")
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_busy_and_rejected_finals():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.05, final_delay=0.2, final_status=486))
        try:
            call = await dialer.dial("8009")
            await wait_for(lambda: call.state == "failed")
            assert call.ack_count == 1
            assert dialer.current_call_no is None
            # Seat is free again for the next call.
            nxt = await dialer.dial("8010")
            await wait_for(lambda: nxt.state == "failed")
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_dial_while_seat_occupied_is_rejected():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.05, final_delay=0.3))
        try:
            call = await dialer.dial("8011")
            with pytest.raises(Exception) as info:
                await dialer.dial("8012")
            assert "seat busy" in str(info.value)
            dialer.hangup(call.call_no)
            await wait_for(lambda: call.state == "ended")
            third = await dialer.dial("8013")
            assert third.call_no == call.call_no + 1
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_several_old_calls_pending_while_new_call_dials():
    """Two hung-up calls are still waiting for the phone; a third can dial."""
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.25, final_delay=0.4,
            final_after_cancel_delay=0.5))
        try:
            first = await dialer.dial("8014")
            dialer.hangup(first.call_no)          # no provisional yet
            second = await dialer.dial("8015")
            dialer.hangup(second.call_no)         # no provisional yet
            third = await dialer.dial("8016")     # seat free again
            assert [c.call_no for c in dialer.calls.values()] == [1, 2, 3]
            assert dialer.current_call_no == third.call_no

            # Both old calls CANCEL on their first provisional; third answers.
            await wait_for(lambda: first.cancel_sent and second.cancel_sent)
            await wait_for(lambda: first.state == "ended"
                           and second.state == "ended")
            await wait_for(lambda: third.state == "answered")
            assert third.call_id != first.call_id != second.call_id
            for old in (first, second):
                got = methods(phone, old.call_no)
                assert got == ["INVITE", "CANCEL", "ACK"], got
        finally:
            await _teardown(dialer, phone)
    run(scenario())


def test_duplicate_200_after_answered_hangup_keeps_single_bye():
    async def scenario():
        dialer, phone = await _setup(PhoneConfig(
            provisional_delay=0.05, final_delay=0.2,
            retransmit_200=2, retransmit_interval=0.35))
        try:
            call = await dialer.dial("8017")
            await wait_for(lambda: call.state == "answered")
            await wait_for(lambda: call.ack_count == 1)
            dialer.hangup(call.call_no)
            await wait_for(lambda: call.state == "ended")
            # One more 200 arrives after the BYE: ACKed, but no second BYE.
            await wait_for(lambda: call.ack_count == 3, timeout=3.0)
            assert call.bye_count == 1
            await asyncio.sleep(0.5)
            sent = methods(phone, call.call_no)
            assert sent.count("BYE") == 1
            assert sent.count("ACK") == 3
        finally:
            await _teardown(dialer, phone)
    run(scenario())


# ===========================================================================
# No-Record-Route Contact routing (the gateway bug fix)
# ===========================================================================

def test_2xx_ack_and_bye_go_to_contact_extension_not_gateway():
    """The 200 Contact is the extension's address: ACK (CSeq n ACK) and the
    single BYE must be delivered there; the gateway keeps only INVITE."""
    async def scenario():
        dialer, gw, ext, _gw_port, ext_port = await _setup_topology()
        try:
            call = await dialer.dial("1001")
            await wait_for(lambda: call.state == "answered", timeout=3.0)
            await wait_for(lambda: call.ack_count == 1, timeout=3.0)
            await wait_for(lambda: methods(ext, call.call_no) == ["ACK"],
                           timeout=3.0)

            ext_in = [e for e in ext.received_for(call.call_no)
                      if e["direction"] == "in"]
            ack = next(e for e in ext_in if e["method"] == "ACK")
            assert ack["cseq"] == f"{call.invite_cseq} ACK"
            assert ack["first_line"] == (
                f"ACK sip:phone@127.0.0.1:{ext_port} SIP/2.0")
            assert call.dialog_addr == ("127.0.0.1", ext_port)
            assert call.snapshot()["contact_addr"] == f"127.0.0.1:{ext_port}"

            # The gateway (original INVITE receiver) must not see ACK/BYE.
            assert methods(gw, call.call_no) == ["INVITE"]

            dialer.hangup(call.call_no)
            await wait_for(lambda: call.state == "ended", timeout=3.0)
            await wait_for(lambda: methods(ext, call.call_no) == ["ACK", "BYE"],
                           timeout=3.0)
            assert call.bye_count == 1
            assert methods(gw, call.call_no) == ["INVITE"]
            # Extension answered the BYE with 200 (recorded outgoing).
            assert any(e["direction"] == "out" and e["status"] == 200
                       for e in ext.received_for(call.call_no))
        finally:
            await _teardown_topology(dialer, gw, ext)
    run(scenario())


def test_contact_resolve_failure_retains_acks_and_retries_on_retransmitted_200():
    """DNS fails for the first 200 copies: error is visible in the call query
    and ACKs stay queued.  When a later 200 arrives and resolution succeeds,
    every retained ACK is flushed to the Contact and the gated single BYE
    follows to the same address."""
    async def scenario():
        gw_cfg = PhoneConfig(provisional_delay=10.0, final_delay=10.0)
        dialer, gw, ext, _gw_port, ext_port = await _setup_topology(gw_cfg)
        attempts = {"n": 0}
        allow_recovery = asyncio.Event()

        async def fake_resolve(host, port):
            attempts["n"] += 1
            if attempts["n"] <= 2:
                raise socket.gaierror(-2, "Name or service not known")
            # Third attempt (triggered by the third 200) blocks until the
            # test has observed the failure state and the retained backlog.
            await allow_recovery.wait()
            return ("127.0.0.1", ext_port)

        dialer.resolve_contact = fake_resolve  # type: ignore[method-assign]
        try:
            call = await dialer.dial("1002")
            dialer.hangup(call.call_no)  # hung up before the 200s arrive
            for _ in range(3):
                _inject_200(dialer, call, "contact.example", 5060)
                await asyncio.sleep(0.05)

            await wait_for(lambda: call.contact_resolve_error is not None,
                           timeout=2.0)
            assert call.ack_count == 0
            assert call.bye_count == 0
            assert call.ack_pending == 3
            assert ext.received_for(call.call_no) == []
            summary = " ".join(e["summary"] for e in call.snapshot()["events"])
            assert "Contact 主机解析失败" in summary

            # Let the third resolution succeed; the pump flushes all three
            # retained ACKs, then starts the BYE gated behind the first ACK.
            allow_recovery.set()
            await wait_for(lambda: call.ack_count == 3, timeout=3.0)
            await wait_for(lambda: call.bye_count == 1, timeout=3.0)
            await wait_for(lambda: call.state == "ended", timeout=3.0)
            assert call.ack_pending == 0
            assert call.dialog_addr == ("127.0.0.1", ext_port)
            assert methods(ext, call.call_no) == ["ACK", "ACK", "ACK", "BYE"]
            assert "BYE" not in methods(gw, call.call_no)
            assert attempts["n"] >= 3
        finally:
            allow_recovery.set()
            await _teardown_topology(dialer, gw, ext)
    run(scenario())


def test_real_dns_failure_is_shown_and_signaling_stays_pending():
    """A real unresolvable Contact name surfaces the error via the snapshot
    while the pending ACK/BYE are not delivered."""
    async def scenario():
        gw_cfg = PhoneConfig(provisional_delay=10.0, final_delay=10.0)
        dialer, gw, ext, _gw_port, _ext_port = await _setup_topology(gw_cfg)
        try:
            call = await dialer.dial("1003")
            dialer.hangup(call.call_no)
            _inject_200(dialer, call, "no-such-extension.invalid", 5060)
            await wait_for(lambda: call.contact_resolve_error is not None,
                           timeout=3.0)
            assert "gaierror" in (call.contact_resolve_error or "")
            assert call.snapshot()["contact_resolve_error"]
            assert call.ack_count == 0
            assert call.ack_pending == 1
            assert call.bye_count == 0
            assert ext.received_for(call.call_no) == []
        finally:
            await _teardown_topology(dialer, gw, ext)
    run(scenario())


def test_real_contact_hostname_resolves_ipv4_and_routes_ack_bye():
    """A Contact carrying a real hostname (like Compose's `extension`) is
    resolved via AF_INET and ACK/BYE are delivered to the resolved address."""
    async def scenario():
        gw_cfg = PhoneConfig(provisional_delay=0.05, final_delay=0.2,
                             contact_host="localhost", contact_port=0)
        dialer, gw, ext, _gw_port, ext_port = await _setup_topology(gw_cfg)
        gw.config.contact_port = ext_port  # Contact -> the extension port
        try:
            call = await dialer.dial("1005")
            await wait_for(lambda: call.state == "answered", timeout=3.0)
            await wait_for(lambda: call.ack_count == 1, timeout=3.0)
            await wait_for(lambda: methods(ext, call.call_no) == ["ACK"],
                           timeout=3.0)
            ack = next(e for e in ext.received_for(call.call_no)
                       if e["direction"] == "in" and e["method"] == "ACK")
            assert ack["first_line"] == (
                f"ACK sip:phone@localhost:{ext_port} SIP/2.0")
            assert call.dialog_addr[0] == "127.0.0.1"
            assert call.dialog_addr[1] == ext_port
            assert call.contact_resolve_error is None

            dialer.hangup(call.call_no)
            await wait_for(lambda: call.state == "ended", timeout=3.0)
            await wait_for(lambda: methods(ext, call.call_no) == ["ACK", "BYE"],
                           timeout=3.0)
            assert methods(gw, call.call_no) == ["INVITE"]
        finally:
            await _teardown_topology(dialer, gw, ext)
    run(scenario())


def test_slow_contact_resolution_does_not_block_hangup_and_redial():
    """While the Contact hostname lookup is in flight for call 1, the operator
    can hang up and dial call 2 immediately.  The resolution result belongs to
    call 1 only; call 2 completes on its own Contact target."""
    async def scenario():
        gw_cfg = PhoneConfig(
            provisional_delay=0.05, final_delay=0.3,
            final_after_cancel_delay=10.0,
            contact_host="127.0.0.1", contact_port=0,  # filled by helper port
        )
        # The helper sets contact_port=ext_port only in its default config;
        # build here explicitly after ports are known is not possible before
        # construction, so construct with a placeholder and patch via config.
        dialer, gw, ext, gw_port, ext_port = await _setup_topology(gw_cfg)
        gw.config.contact_port = ext_port
        started = asyncio.Event()
        release = asyncio.Event()
        resolved_hosts: list[str] = []

        async def gated_resolve(host, port):
            resolved_hosts.append(host)
            if host == "slow.example":
                started.set()
                await release.wait()
            return ("127.0.0.1", ext_port)

        dialer.resolve_contact = gated_resolve  # type: ignore[method-assign]
        try:
            call1 = await dialer.dial("1004")
            await wait_for(lambda: call1.provisional_received, timeout=2.0)
            dialer.hangup(call1.call_no)  # -> CANCEL to gateway
            await wait_for(lambda: call1.cancel_sent, timeout=2.0)

            _inject_200(dialer, call1, "slow.example", 5060)
            await wait_for(started.is_set, timeout=2.0)
            await asyncio.sleep(0.05)
            assert call1.ack_count == 0  # resolution still blocked

            # Seat is free immediately; redial while call 1 is resolving.
            call2 = await dialer.dial("2004")
            assert dialer.current_call_no == call2.call_no
            await wait_for(lambda: call2.state == "answered", timeout=3.0)
            await wait_for(lambda: call2.ack_count == 1, timeout=3.0)
            dialer.hangup(call2.call_no)
            await wait_for(lambda: call2.state == "ended", timeout=3.0)
            assert methods(ext, call2.call_no) == ["ACK", "BYE"]
            assert methods(gw, call2.call_no) == ["INVITE"]

            # Call 1's lookup is still the only slow one; release it.
            assert resolved_hosts == ["slow.example"]
            release.set()
            await wait_for(lambda: call1.ack_count == 1, timeout=3.0)
            await wait_for(lambda: call1.bye_count == 1, timeout=3.0)
            await wait_for(lambda: call1.state == "ended", timeout=3.0)
            assert methods(ext, call1.call_no) == ["ACK", "BYE"]
            # Call 1's CANCEL went to the gateway; its Contact-routed ACK/BYE
            # never came back to the gateway.
            assert methods(gw, call1.call_no) == ["INVITE", "CANCEL"]
        finally:
            release.set()
            await _teardown_topology(dialer, gw, ext)
    run(scenario())
