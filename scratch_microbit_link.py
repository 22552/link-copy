#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""scratch_microbit_link.py

A minimal Scratch Link *server* which can "trick" Scratch's micro:bit extension.

What it does:
- Listens on ws://127.0.0.1:20111 (default Scratch Link port) and speaks JSON-RPC 2.0.
- Implements a small subset of Scratch Link BLE methods described in Scratch Link docs.
- Instead of talking to a *real* BLE micro:bit, it exposes a *virtual* peripheral backed
  by a Python IO backend.

This is the correct direction for "scratchをだます": Scratch talks to Scratch Link,
not directly to the micro:bit.

References:
- Scratch Link is a helper app which exposes a local WebSocket server. citeturn3search2turn3search1
- Scratch Link BLE JSON-RPC methods like getServices/write etc are documented. citeturn3search0

NOTE:
- Scratch's micro:bit extension expects specific UUIDs (not fully documented here).
  This server focuses on the Scratch Link side plumbing + a virtual peripheral model.
  To fully work with the official micro:bit extension, we must match the service/
  characteristic UUIDs and message formats it uses.

Next step (once you confirm the exact Scratch environment):
- Capture the JSON-RPC traffic from Scratch to Scratch Link when connecting to a real micro:bit,
  then implement the same set of methods/UUIDs.

Dependencies:
- websockets (pip install websockets)

"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
import websockets

# ------------------------------
# Virtual peripheral model
# ------------------------------

@dataclass
class VirtualPeripheral:
    peripheral_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = "microbit-virtual"
    rssi: int = -40
    connected: bool = False

    # services: uuid -> characteristics uuid -> bytes
    gatt: Dict[str, Dict[str, bytes]] = field(default_factory=dict)

    def list_services(self) -> List[str]:
        return list(self.gatt.keys())


# ------------------------------
# IO backend: provide sensor values / accept outputs
# ------------------------------

class MicrobitBackend:
    """Backend to emulate micro:bit behavior.

    In a complete implementation, we'd encode/decode exactly what micro:bit Scratch firmware
    uses over BLE (service F005 mentioned in community docs is a hint). citeturn2search0

    For now, we store characteristic values and allow read/notify/write.
    """

    def __init__(self) -> None:
        self.peripheral = VirtualPeripheral()

        # micro:bit Scratch firmware commonly exposes a vendor-specific BLE service.
        # Community references mention 0xF005 as the primary service. citeturn2search0
        # However the *exact* characteristic UUIDs used by the official Scratch micro:bit
        # extension can vary. We keep defaults here but allow dynamic creation on demand.
        self.primary_service = "0000f005-0000-1000-8000-00805f9b34fb"
        self.rx_char = "5261da01-fa7e-42ab-850b-7c80220097cc"
        self.tx_char = "5261da02-fa7e-42ab-850b-7c80220097cc"

        self.peripheral.gatt[self.primary_service] = {
            self.rx_char: b"",
            self.tx_char: b"",
        }
    def scan_results(self) -> List[Dict[str, Any]]:
        return [{
            "peripheralId": self.peripheral.peripheral_id,
            "name": self.peripheral.name,
            "rssi": self.peripheral.rssi,
            "advertisement": {
            "serviceUuids": [
                "0000f005-0000-1000-8000-00805f9b34fb"
            ]
        }
        }]

    def connect(self, peripheral_id: str) -> bool:
        if peripheral_id != self.peripheral.peripheral_id:
            return False
        self.peripheral.connected = True
        return True

    def disconnect(self, peripheral_id: str) -> bool:
        if peripheral_id != self.peripheral.peripheral_id:
            return False
        self.peripheral.connected = False
        return True

    def read(self, service_uuid: Optional[str], char_uuid: str) -> bytes:
        svc = service_uuid or self.primary_service
        return self.peripheral.gatt.get(svc, {}).get(char_uuid, b"")

    def write(self, service_uuid: Optional[str], char_uuid: str, data: bytes) -> None:
        svc = service_uuid or self.primary_service
        if svc not in self.peripheral.gatt:
            self.peripheral.gatt[svc] = {}
        self.peripheral.gatt[svc][char_uuid] = data


# ------------------------------
# Scratch Link BLE JSON-RPC server
# ------------------------------

class JsonRpcError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _b64e(b: bytes) -> str:
    return base64.b64encode(b).decode("ascii")


def _b64d(s: str) -> bytes:
    return base64.b64decode(s.encode("ascii"))


async def serve_ws(host: str, port: int) -> None:
    try:
        import websockets
    except Exception as e:
        raise RuntimeError("pip install websockets") from e

    backend = MicrobitBackend()
    notify_tasks: Dict[tuple, asyncio.Task] = {}
    async def handler(ws):
        # Scratch Link expects a plain ws:// server. citeturn3search2turn3search1
        async for msg in ws:
            print("<< RECV:", msg)
            try:
                req = json.loads(msg)
            except Exception:
                await ws.send(json.dumps({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}))
                continue

            rid = req.get("id")
            method = req.get("method")
            params = req.get("params") or {}

            try:
                result = await dispatch(method, params, backend, ws)
                if result is None:
                    result = {}

                resp = {"jsonrpc": "2.0", "id": rid, "result": result}
            except JsonRpcError as je:
                resp = {"jsonrpc": "2.0", "id": rid, "error": {"code": je.code, "message": je.message}}
            except Exception as e:
                resp = {"jsonrpc": "2.0", "id": rid, "error": {"code": -32000, "message": str(e)}}
            print(">> SEND:", resp)
            await ws.send(json.dumps(resp))

    async def dispatch(method: str, params: Dict[str, Any], backend: MicrobitBackend, ws):
        # Methods based on Scratch Link BLE docs. citeturn3search0
        nonlocal notify_tasks
        print("DISPATCH:", repr(method))
        if method == "setSensor":
            name = params.get("name")
            value = params.get("value")

            if name in ["tilt_x", "tilt_y", "button_a", "button_b", "gesture"]:
                sensors[name] = int(value)

            elif name.startswith("touch"):
                index = int(name[-1])
                sensors["touch"][index] = int(value)

            return True
        if method == "discover":
            results = backend.scan_results()

            for r in results:
                await ws.send(json.dumps({
            "jsonrpc": "2.0",
            "method": "didDiscoverPeripheral",
            "params": r
                }))

        if method == "getServices":
            return backend.peripheral.list_services()

        if method in ("discover", "scan"):
            # Different Scratch versions/extensions may use discover/scan.
            return backend.scan_results()

        if method == "connect":
            pid = params.get("peripheralId") or params.get("id")
            if not pid:
                raise JsonRpcError(-32602, "missing peripheralId")
            ok = backend.connect(str(pid))
            if not ok:
                raise JsonRpcError(-32001, "unknown peripheral")
            return True

        if method == "disconnect":
            pid = params.get("peripheralId") or params.get("id")
            if not pid:
                raise JsonRpcError(-32602, "missing peripheralId")
            backend.disconnect(str(pid))
            return True
        if method == "startNotifications":
            svc = params.get("serviceId")
            ch = params.get("characteristicId")

            if isinstance(svc, int):
                svc = f"0000{svc:04x}-0000-1000-8000-00805f9b34fb"

            if not ch:
                raise JsonRpcError(-32602, "missing characteristicId")

            b = backend.read(svc, str(ch))

            await ws.send(json.dumps({
                "jsonrpc": "2.0",
                "method": "didUpdateCharacteristicValue",
                "params": {
                    "serviceId": svc,
                    "characteristicId": ch,
                    "message": _b64e(b),
                    "encoding": "base64"
                }
            }))

            return True
        if method == "stopNotifications":
            svc = params.get("serviceId")
            ch = params.get("characteristicId")

            if isinstance(svc, int):
                svc = f"0000{svc:04x}-0000-1000-8000-00805f9b34fb"

            key = (svc, ch)
            task = notify_tasks.pop(key, None)
            if task:
                task.cancel()

            return True
        if method == "read":
            svc = params.get("serviceId")
            ch = params.get("characteristicId")
            start_notify = params.get("startNotifications", False)

            if isinstance(svc, int):
                svc = f"0000{svc:04x}-0000-1000-8000-00805f9b34fb"
            if start_notify:
                key = (svc, ch)

                if key not in notify_tasks:
                    notify_tasks[key] = asyncio.create_task(
                        notify_loop(ws, svc, ch)
                    )

                data = b"\x00" * 10

                return {
                    "message": _b64e(data),
                    "encoding": "base64"
                }
        if method == "write":
            svc = params.get("serviceId")
            ch = params.get("characteristicId")
            msg = params.get("message")
            enc = params.get("encoding")

            if not ch:
                raise JsonRpcError(-32602, "missing characteristicId")

            if msg is None:
                raise JsonRpcError(-32602, "missing message")

            if enc == "base64":
                data = _b64d(str(msg))
            else:
                data = str(msg).encode("utf-8")
            if data[0]==129:
               print("UTF8:", data[1:].decode("utf-8", errors="replace"))
            elif data[0]==130:
               for i in data[1:]:
                   print(str(format(i,"05b"))[::-1])
            backend.write(str(svc) if svc else None, str(ch), data)

            return True

        if method in ("startNotifications", "notify"):
            # Not implemented: would require mapping characteristic -> notifications.
            return True

        if method == "stopNotifications":
            return True

        if method == "ping":
            return {"ts": time.time()}

        raise JsonRpcError(-32601, f"method not found: {method}")

    print(f"ScratchLink micro:bit virtual server on ws://{host}:{port}")

    async with websockets.serve(handler, host, port, max_size=2**20):
        await asyncio.Future()  # run forever
sensors = {
    "tilt_x": 0,
    "tilt_y": 0,
    "button_a": 0,
    "button_b": 0,
    "touch": [0, 0, 0],
    "gesture": 0,
}
async def notify_loop(ws, svc, ch):
    import math

    angle = 0

    print("NOTIFY LOOP STARTED", svc, ch)

    while True:
        try:
            tilt_x = sensors["tilt_x"]
            tilt_y = sensors["tilt_y"]

            data = (
    tilt_x.to_bytes(2, "big", signed=True) +
    tilt_y.to_bytes(2, "big", signed=True) +
    bytes([
        sensors["button_a"],
        sensors["button_b"],
        sensors["touch"][0],
        sensors["touch"][1],
        sensors["touch"][2],
        sensors["gesture"],
    ])
            )
            await ws.send(json.dumps({
                "jsonrpc": "2.0",
                "method": "characteristicDidChange",
                "params": {
                    "serviceId": svc,
                    "characteristicId": ch,
                    "message": _b64e(data),
                    "encoding": "base64"
                }
            }))

            await asyncio.sleep(0.1)

        except Exception as e:
            print("NOTIFY ERROR:", e)
            break
def _cli() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=20111)
    args = ap.parse_args()

    asyncio.run(serve_ws(args.host, args.port))
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli())