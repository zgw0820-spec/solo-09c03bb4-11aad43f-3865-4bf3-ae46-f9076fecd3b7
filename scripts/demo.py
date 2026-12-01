#!/usr/bin/env python3
"""Gateway-vs-extension signaling demo for the Contact-routing fix.

Topology brought up by ``docker compose up --build -d``::

    console (sipconsole)
       |  INVITE / CANCEL / ACK(non-2xx)   ->  phone  = mock gateway  (:8080 HTTP, UDP 5060 -> host 5061)
       |  ACK per 200 / BYE (Contact addr) ->  extension = mock handset (:8081 HTTP, UDP 5060 -> host 5062)

The gateway's 200 carries ``Contact: <sip:...@extension:5060>`` and there is
no Record-Route, so the fixed console must send 2xx ACKs and the BYE straight
to the extension.  This script verifies, via the HTTP APIs of all three
services:

  Phase 1  call 1001: 180 -> hang up (CANCEL to gateway) -> racing 200 x3.
           Gateway log shows only INVITE+CANCEL; extension log shows one ACK
           per 200 copy (ACK before BYE) and exactly one BYE.
           Call 1002 is dialled immediately (seat released by hangup) and
           completes the same way.
  Phase 2  call 1003: the gateway advertises an unresolvable Contact host.
           The console call query shows contact_resolve_error and retained
           ACKs (ack_pending); after the gateway is reconfigured to advertise
           the reachable extension on its next 200 retransmission, the pump
           retries and flushes every retained ACK, then sends the single BYE.
  Phase 3  call 1004 is dialled after the resolution episode and completes
           normally (redial after failure).

Usage (Compose defaults):
    python3 scripts/demo.py
Local non-Compose run with the topology launcher:
    python3 scripts/demo.py --console http://127.0.0.1:8000 \
        --gateway http://127.0.0.1:8080 --extension http://127.0.0.1:8081 \
        --good-contact-host 127.0.0.1 --good-contact-port 5062
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

CONSOLE = "http://127.0.0.1:8000"
GATEWAY = "http://127.0.0.1:8080"
EXTENSION = "http://127.0.0.1:8081"


def _req(method: str, url: str, payload: dict | None = None, timeout: float = 10.0):
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"} if data else {})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode(errors="replace")
        raise SystemExit(f"{method} {url} -> {exc.code}: {body}") from exc


def get_call(console: str, call_no: int) -> dict:
    return _req("GET", f"{console}/calls/{call_no}")


def wait_state(console: str, call_no: int, state: str, timeout: float = 8.0) -> dict:
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        last = get_call(console, call_no)
        if last.get("state") == state:
            return last
        time.sleep(0.05)
    raise SystemExit(f"call {call_no} never reached {state!r}; "
                     f"last state {last.get('state')!r}")


def wait_call_field(console: str, call_no: int, field: str, predicate,
                    timeout: float = 8.0) -> dict:
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        last = get_call(console, call_no)
        if predicate(last.get(field)):
            return last
        time.sleep(0.05)
    raise SystemExit(f"call {call_no} field {field!r} never satisfied; "
                     f"last={last.get(field)!r} snapshot={json.dumps(last, ensure_ascii=False)[:400]}")


def received(base: str, call_no: int) -> list[dict]:
    payload = _req("GET", f"{base}/received?call_no={call_no}")
    rows = payload.get("received") or []
    if rows and isinstance(rows[0], dict) and "received" in rows[0]:
        return rows[0]["received"]
    return rows


def wait_log(base: str, call_no: int, predicate, timeout: float = 8.0) -> list[dict]:
    deadline = time.time() + timeout
    last: list[dict] = []
    while time.time() < deadline:
        last = received(base, call_no)
        if predicate(last):
            return last
        time.sleep(0.05)
    raise SystemExit(f"{base} did not record expected signals for call {call_no}; "
                     f"last={[x.get('method') or x.get('status') for x in last]}")


def inbound(log: list[dict]) -> list[str]:
    return [x["method"] for x in log if x.get("direction") == "in"]


def invite_200_copies(log: list[dict]) -> int:
    """Count outgoing INVITE 200 copies.

    The gateway also sends a 200 to CANCEL (CSeq ``n CANCEL``) and possibly
    to BYE, so the CSeq method must be checked -- status 200 alone is not enough.
    """
    total = 0
    for entry in log:
        if entry.get("direction") != "out" or entry.get("status") != 200:
            continue
        cseq = (entry.get("cseq") or "").upper()
        if cseq.endswith("INVITE"):
            total += 1
    return total


def first_index(log: list[dict], method: str, direction: str = "in") -> int:
    for i, entry in enumerate(log):
        if entry.get("method") == method and entry.get("direction") == direction:
            return i
    return -1


def check(condition: bool, message: str) -> None:
    if not condition:
        raise SystemExit(f"FAIL: {message}")
    print(f"   ✓ {message}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--console", default=CONSOLE)
    parser.add_argument("--gateway", default=GATEWAY,
                        help="Mock gateway HTTP API (original INVITE receiver)")
    parser.add_argument("--extension", default=EXTENSION,
                        help="Mock extension HTTP API (Contact answering end)")
    parser.add_argument("--good-contact-host", default="extension")
    parser.add_argument("--good-contact-port", type=int, default=5060)
    parser.add_argument("--bad-contact-host", default="ext-missing.invalid")
    parser.add_argument("--bad-contact-port", type=int, default=5060)
    args = parser.parse_args()

    print("=" * 78)
    print("SIP Contact-routing demo: console -> gateway (INVITE/CANCEL)")
    print("                        console -> extension (ACK/BYE @ Contact)")
    print(f"console={args.console} gateway={args.gateway} extension={args.extension}")
    print("=" * 78)

    _req("POST", f"{args.gateway}/reset")
    _req("POST", f"{args.extension}/reset")

    # ------------------------------------------------------------------ Phase 1
    print("\n[Phase 1] race hangup + immediate redial, healthy Contact")
    _req("POST", f"{args.gateway}/scenario", {
        "provisional_delay": 0.2,
        "final_delay": 0.4,
        "final_status": 200,
        "retransmit_200": 2,
        "retransmit_interval": 0.3,
        "answer_after_cancel": True,
        "final_after_cancel_delay": 0.5,
        "contact_host": args.good_contact_host,
        "contact_port": args.good_contact_port,
    })

    print("1) dial 1001 (call 1)")
    call1 = _req("POST", f"{args.console}/calls", {"number": "1001"})
    no1 = call1["call_no"]
    print(f"   call_no={no1} state={call1['state']}")
    wait_log(args.gateway, no1,
             lambda r: any(x.get("direction") == "out" and x.get("status") == 180
                           for x in r))

    print("2) 180 seen -> hang up call 1 (CANCEL must go to the gateway)")
    hung1 = _req("POST", f"{args.console}/calls/{no1}/hangup")
    seat = _req("GET", f"{args.console}/seat")
    print(f"   state={hung1['state']} cancel_sent={hung1['cancel_sent']} "
          f"seat_current={seat['current_call_no']}")
    check(hung1["cancel_sent"] is True, "CANCEL sent after 180")
    check(seat["current_call_no"] is None, "seat released immediately on hangup")

    print("3) dial 1002 (call 2) immediately while call 1 awaits its 200 race")
    call2 = _req("POST", f"{args.console}/calls", {"number": "1002"})
    no2 = call2["call_no"]
    print(f"   call_no={no2} state={call2['state']}")
    check(no2 == no1 + 1, f"redial got call_no {no2}")

    print("4) wait for call 1's 200 + 2 retransmissions; ACKs/BYE land at extension")
    ext1 = wait_log(args.extension, no1,
                    lambda r: inbound(r).count("ACK") >= 3 and "BYE" in inbound(r),
                    timeout=10.0)
    gw1 = received(args.gateway, no1)
    c1 = wait_state(args.console, no1, "ended", timeout=8.0)
    print(f"   console call1: state={c1['state']} ack_count={c1['ack_count']} "
          f"bye_count={c1['bye_count']} contact_addr={c1['contact_addr']}")
    print(f"   gateway  inbound: {inbound(gw1)}")
    print(f"   extension inbound: {inbound(ext1)}")

    gw1_in = inbound(gw1)
    ext1_in = inbound(ext1)
    gw_200_copies = invite_200_copies(gw1)
    check(gw1_in == ["INVITE", "CANCEL"],
          f"gateway received only INVITE+CANCEL, got {gw1_in}")
    check(ext1_in.count("BYE") == 1, "extension received exactly one BYE")
    check(ext1_in.count("ACK") == gw_200_copies == c1["ack_count"],
          f"one ACK per INVITE 200 copy (gateway sent {gw_200_copies} 200s, "
          f"extension ACKs={ext1_in.count('ACK')}, console ack_count={c1['ack_count']})")
    ack_i = first_index(ext1, "ACK")
    bye_i = first_index(ext1, "BYE")
    check(0 <= ack_i < bye_i, "first ACK reached the extension before the BYE")
    check(c1["bye_count"] == 1, "console sent exactly one BYE per dialog")
    check(bool(c1["contact_addr"]),
          f"console recorded the resolved Contact target {c1['contact_addr']}")

    print("5) call 2 is unaffected and completes against the same Contact end")
    c2 = wait_state(args.console, no2, "answered", timeout=8.0)
    _req("POST", f"{args.console}/calls/{no2}/hangup")
    c2 = wait_state(args.console, no2, "ended", timeout=8.0)
    ext2 = wait_log(args.extension, no2, lambda r: "BYE" in inbound(r), timeout=8.0)
    gw2 = received(args.gateway, no2)
    print(f"   console call2: state={c2['state']} ack_count={c2['ack_count']} "
          f"bye_count={c2['bye_count']}")
    print(f"   gateway  inbound: {inbound(gw2)}")
    print(f"   extension inbound: {inbound(ext2)}")
    check(inbound(gw2) == ["INVITE"], f"call2 gateway saw only INVITE: {inbound(gw2)}")
    check(inbound(ext2).count("BYE") == 1 and inbound(ext2).count("ACK") >= 1,
          "call2 ACK+BYE delivered to the extension")
    seat = _req("GET", f"{args.console}/seat")
    check(seat["current_call_no"] is None, "seat free after call 2 ended")

    # ------------------------------------------------- Phase 2: DNS failure retry
    print("\n[Phase 2] Contact hostname resolution failure -> retain -> retry/backfill")
    _req("POST", f"{args.gateway}/scenario", {
        "provisional_delay": 0.15,
        "final_delay": 0.25,
        "final_status": 200,
        "retransmit_200": 5,
        "retransmit_interval": 0.5,
        "answer_after_cancel": True,
        "final_after_cancel_delay": 0.3,
        "contact_host": args.bad_contact_host,
        "contact_port": args.bad_contact_port,
    })

    print(f"6) dial 1003 (call 3) with unresolvable Contact {args.bad_contact_host}")
    call3 = _req("POST", f"{args.console}/calls", {"number": "1003"})
    no3 = call3["call_no"]
    wait_log(args.gateway, no3,
             lambda r: any(x.get("direction") == "out" and x.get("status") == 180
                           for x in r))
    _req("POST", f"{args.console}/calls/{no3}/hangup")
    print("   hung up call 3; waiting for the first 200 and a resolution error ...")

    bad = wait_call_field(
        args.console, no3, "contact_resolve_error",
        lambda v: bool(v), timeout=10.0)
    print(f"   call3 query: contact_resolve_error={bad['contact_resolve_error']}")
    print(f"   call3 query: ack_count={bad['ack_count']} ack_pending={bad['ack_pending']} "
          f"state={bad['state']}")
    check(bool(bad["contact_resolve_error"]),
          "resolution failure is visible in GET /calls/{n}")
    check(bad["ack_count"] == 0 and bad["ack_pending"] >= 1,
          "ACK signaling is retained (not sent) while resolution fails")

    print(f"7) reconfigure gateway Contact -> {args.good_contact_host}:"
          f"{args.good_contact_port}; the next retransmitted 200 retries delivery")
    _req("POST", f"{args.gateway}/scenario", {
        "contact_host": args.good_contact_host,
        "contact_port": args.good_contact_port,
    })

    expected_200_copies = 1 + 5  # initial 200 + retransmit_200=5
    deadline = time.time() + 15.0
    c3 = bad
    gw3: list[dict] = []
    ext3: list[dict] = []
    while time.time() < deadline:
        c3 = get_call(args.console, no3)
        gw3 = received(args.gateway, no3)
        ext3 = received(args.extension, no3)
        n200 = invite_200_copies(gw3)
        ext_acks = inbound(ext3).count("ACK")
        if (n200 >= expected_200_copies
                and c3.get("ack_count") == n200
                and ext_acks == n200
                and inbound(ext3).count("BYE") == 1
                and c3.get("ack_pending") == 0
                and c3.get("state") == "ended"):
            break
        time.sleep(0.1)
    else:
        raise SystemExit(
            f"phase 2 did not settle: state={c3.get('state')} "
            f"ack={c3.get('ack_count')} pending={c3.get('ack_pending')} "
            f"gw_200={invite_200_copies(gw3)} ext_in={inbound(ext3)}")

    gw3_in = inbound(gw3)
    ext3_in = inbound(ext3)
    gw_200_copies_3 = invite_200_copies(gw3)
    print(f"   console call3: state={c3['state']} ack_count={c3['ack_count']} "
          f"bye_count={c3['bye_count']} pending={c3['ack_pending']} "
          f"contact_addr={c3['contact_addr']}")
    print(f"   gateway sent {gw_200_copies_3} INVITE 200s; gateway inbound: {gw3_in}")
    print(f"   extension inbound: {ext3_in}")
    check(c3["contact_addr"] is not None,
          f"resolution succeeded and dialog address recorded: {c3['contact_addr']}")
    check(c3["ack_pending"] == 0, "all retained ACKs were flushed")
    check(c3["ack_count"] == gw_200_copies_3 == ext3_in.count("ACK"),
          f"backfill delivered one ACK per 200 ({gw_200_copies_3}): "
          f"console={c3['ack_count']} extension={ext3_in.count('ACK')}")
    check(ext3_in.count("BYE") == 1 and c3["bye_count"] == 1,
          "exactly one BYE after the first delivered ACK")
    check(not any(m in ("ACK", "BYE") for m in gw3_in),
          f"no ACK/BYE went back to the gateway after the fix: {gw3_in}")

    # ------------------------------------------------------------------ Phase 3
    print("\n[Phase 3] redial after the resolution episode")
    _req("POST", f"{args.gateway}/scenario", {
        "provisional_delay": 0.15,
        "final_delay": 0.3,
        "retransmit_200": 0,
        "answer_after_cancel": False,
        "contact_host": args.good_contact_host,
        "contact_port": args.good_contact_port,
    })
    call4 = _req("POST", f"{args.console}/calls", {"number": "1004"})
    no4 = call4["call_no"]
    c4 = wait_state(args.console, no4, "answered", timeout=8.0)
    _req("POST", f"{args.console}/calls/{no4}/hangup")
    c4 = wait_state(args.console, no4, "ended", timeout=8.0)
    ext4 = wait_log(args.extension, no4, lambda r: "BYE" in inbound(r), timeout=8.0)
    print(f"   call {no4}: state={c4['state']} ack_count={c4['ack_count']} "
          f"bye_count={c4['bye_count']}; extension inbound={inbound(ext4)}")
    check(c4["state"] == "ended" and c4["bye_count"] == 1,
          "post-failure redial completes with ACK + one BYE")

    print("\n" + "=" * 78)
    print("OK: every 200 copy ACKed at the Contact address; BYE once to the")
    print("    same address after the first ACK; gateway kept INVITE/CANCEL only;")
    print("    DNS failure shown in the call query, ACKs retained and retried on")
    print("    the next 200; hangup/redial and post-failure redial both work.")
    print("=" * 78)
    return 0


if __name__ == "__main__":
    sys.exit(main())
