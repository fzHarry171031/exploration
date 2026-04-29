#!/usr/bin/env python3
"""
Battery Dashboard CAN Server

Reads CAN messages, decodes signals using the project DBC files,
and serves them as JSON over WebSocket to the dashboard.

Usage:
  python can_server.py --simulate                                  # No hardware needed
  python can_server.py --interface pcan --channel PCAN_USBBUS1    # PEAK USB dongle
  python can_server.py --interface pcan_gateway --channel 50000   # PCAN-Ethernet Gateway DR (UDP)
  python can_server.py --interface socketcan --channel can0
  python can_server.py --interface kvaser --channel 0
  python can_server.py --interface slcan --channel COM3

  # Multiple buses:
  python can_server.py --bus BMS:pcan_gateway:50000 --bus IVT:pcan_gateway:50001

  # Log decoded messages to CSV:
  python can_server.py --simulate --log
  python can_server.py --interface pcan --channel PCAN_USBBUS1 --log

  Log files are written to logs/<YYYY-MM-DD_HH-MM-SS>.csv alongside this script.
  Each row: timestamp_unix, bus, msg_id, msg_name, signals (compact JSON).

PCAN-Ethernet Gateway DR setup:
  In the gateway web UI (browse to its IP, default 192.168.1.10, login admin/admin):
    Network > CAN      — set Nominal Bit Rate = 500 kbit/s, click Save Settings
    Routing > Add Route:
      Direction:        Send CAN > IP
      CAN Interface:    Channel 1
      Protocol:         UDP
      IP Address:       <this PC's IP address>
      Port:             50000
      Frames per Packet: 1
      Status:           check Active
      Click Add Route

Options:
  --interface IFACE       python-can interface type (default: socketcan)
  --channel CHAN          CAN channel / device (default: can0)
  --bitrate BR            CAN bitrate in bps (default: 500000)
  --bus NAME:IFACE:CHAN[:BITRATE]
                          CAN bus definition, repeatable. Overrides --interface/--channel.
  --dbc PATH              Additional DBC file to load (can repeat)
  --port PORT             WebSocket port (default: 8765)
  --simulate              Run with simulated data instead of real CAN
  --verbose               Log every decoded message
"""
import argparse
import asyncio
from collections import deque
import csv
from datetime import datetime
import json
import logging
import math
import pathlib
import socket
import struct
import time

try:
    import cantools
    import can
    import websockets
except ImportError as e:
    raise SystemExit(
        f"Missing dependency: {e}\n"
        "Install with:  pip install cantools python-can websockets"
    )

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)
logging.getLogger("websockets.server").setLevel(logging.CRITICAL)

# ─────────────────────────────────────────────────────────
# DBC file discovery — paths relative to this script
# ─────────────────────────────────────────────────────────
_HERE = pathlib.Path(__file__).parent
_REPO = _HERE / ".." / ".." / "2026_pda_commissioning"

DEFAULT_DBC_PATHS = [
    _REPO / "pmu/bsp/impl/driver/CMS/dbc/FZ_BMSM_v1_CAN_Database.dbc",
    _REPO / "smu/src/lib/dbc/BMSM_CMS_DBC/FZ_BMSM_v1_CAN_Database.dbc",
    _REPO / "smu/src/lib/IVT-S/IVT-S_31012025_SysHMD.dbc",
    _REPO / "smu/src/lib/IVT-S/IVT-S_31012025_SysLMD.dbc",
    _REPO / "pmu/bsp/impl/driver/IVT30-Pro/dbc/E-400013_S_CI-0133_IH_IVT_30_Platform.dbc",
]

# ─────────────────────────────────────────────────────────
# Shared state
# ─────────────────────────────────────────────────────────
state: dict = {}
clients: set = set()

MAX_LOG_PER_BUS = 200
can_log: dict[str, deque] = {}
_log_seq: int = 0
_csv_logger: "CsvLogger | None" = None

# ─────────────────────────────────────────────────────────
# Simulation bus / message definitions
# (frame_id, message_name, rate_hz, signal_keys)
# ─────────────────────────────────────────────────────────
_SIM_BUS_MESSAGES: dict[str, list[tuple]] = {
    "BMS": [
        (0x100, "BMS_PackState",    10, ["SocMean", "SocMin", "SocMax", "SOH", "PackVoltage", "BusVoltage", "PackCurrent", "PackChargeTargetVoltage"]),
        (0x101, "BMS_CellVoltages", 10, ["CellVoltMin", "CellVoltMean", "CellVoltMax", "CellVoltTot"]),
        (0x102, "BMS_CellTemps",     5, ["CellTempMin", "CellTempMean", "CellTempMax", "AmbientTemp"]),
        (0x103, "BMS_Limits",        2, ["AllowedPowerCharge", "AllowedPowerDischarge", "AllowedCurrentCharge", "AllowedCurrentDischarge"]),
        (0x104, "BMS_Safety",        1, ["MinIsoRes", "PackHvPathResistance", "LvInputVoltage"]),
        (0x105, "BMS_DCIR",          1, ["CellDcirMin", "CellDcirMean", "CellDcirMax"]),
        (0x106, "BMS_Capacity",      1, ["CapacityMin", "CapacityMean", "CapacityMax", "CapacityCumSumDischarged"]),
        (0x107, "BMS_Environment",   2, ["CurrentSensorHeat", "CurrentSensorHvDcdcOut"]),
        (0x92,  "BMSM_FwBuildId",  0.2, ["GitHash0", "GitHash1", "GitHash2", "GitHash3", "GitHash4", "GitHash5", "GitHash6", "GitHash7"]),
        (0x93,  "BMSM_FwVersionNum", 0.2, ["FwVersionMajor", "FwVersionMinor", "FwVersionPatch", "FwConfigNum"]),
    ],
    "IVT": [
        (0x521, "IVT_Current",      20, ["IVT_Result_I"]),
        (0x522, "IVT_Voltage_U1",   10, ["IVT_Result_U1"]),
        (0x523, "IVT_Voltage_U2",   10, ["IVT_Result_U2"]),
        (0x524, "IVT_Energy",        1, ["IVT_Result_Wh", "IVT_Result_As"]),
    ],
}

# ─────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────
def _sanitize_payload(d: dict) -> dict:
    out = {}
    for k, v in d.items():
        if isinstance(v, list):
            out[k] = [_sanitize(x) for x in list(v)]
        else:
            out[k] = _sanitize(v)
    return out


def _sanitize(v) -> float | int | str | None:
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return None
        return round(v, 4)
    if isinstance(v, bool):
        return v
    if isinstance(v, int):
        return int(v)  # unwrap NamedSignalValue → plain int
    if isinstance(v, bytes):
        return v.hex()
    return str(v)


def _add_log_entry(bus_name: str, frame_id: int, msg_name: str, signals: dict):
    global _log_seq
    if bus_name not in can_log:
        can_log[bus_name] = deque(maxlen=MAX_LOG_PER_BUS)
    ts = time.time()
    sanitized = {k: _sanitize(v) for k, v in signals.items()}
    can_log[bus_name].append({
        "seq":     _log_seq,
        "ts":      ts,
        "id":      f"0x{frame_id:03X}",
        "name":    msg_name,
        "signals": sanitized,
    })
    _log_seq += 1
    if _csv_logger is not None:
        _csv_logger.write(ts, bus_name, frame_id, msg_name, sanitized)


# ─────────────────────────────────────────────────────────
# CSV logger
# ─────────────────────────────────────────────────────────
class CsvLogger:
    def __init__(self, log_dir: pathlib.Path, log_every: int = 10):  # CSV write rate: 1-in-N messages per message type
        log_dir.mkdir(parents=True, exist_ok=True)
        ts = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        self._path = log_dir / f"{ts}.csv"
        self._file = open(self._path, "w", newline="", buffering=65536)
        self._writer = csv.writer(self._file)
        self._writer.writerow(["timestamp", "bus", "msg_id", "msg_name", "signals"])
        self._log_every = log_every
        self._counters: dict[str, int] = {}
        log.info("Logging decoded CAN messages to %s (1-in-%d)", self._path, log_every)

    def write(self, ts: float, bus_name: str, frame_id: int, msg_name: str, signals: dict):
        key = f"{bus_name}/{msg_name}"
        n = self._counters.get(key, 0)
        self._counters[key] = n + 1
        if n % self._log_every != 0:
            return
        self._writer.writerow([
            f"{ts:.6f}",
            bus_name,
            f"0x{frame_id:03X}",
            msg_name,
            json.dumps(signals, separators=(",", ":")),
        ])

    def close(self):
        self._file.close()
        log.info("CAN log saved: %s", self._path)


# ─────────────────────────────────────────────────────────
# DBC loading
# ─────────────────────────────────────────────────────────
def load_databases(extra_paths: list[str]) -> list:
    paths = list(DEFAULT_DBC_PATHS) + [pathlib.Path(p) for p in extra_paths]
    seen_messages: set[int] = set()
    databases = []

    for p in paths:
        p = p.resolve()
        if not p.exists():
            log.debug("DBC not found, skipping: %s", p)
            continue
        try:
            db = cantools.database.load_file(str(p))
            new_msgs = [m for m in db.messages if m.frame_id not in seen_messages]
            if not new_msgs:
                continue
            seen_messages.update(m.frame_id for m in new_msgs)
            databases.append(db)
            log.info("Loaded %s  (%d messages)", p.name, len(new_msgs))
        except Exception as exc:
            log.warning("Failed to load %s: %s", p.name, exc)

    if not databases:
        log.warning("No DBC files loaded — signals will not be decoded")
    return databases


def try_decode(databases: list, msg_id: int, data: bytes) -> dict | None:
    for db in databases:
        try:
            return db.decode_message(msg_id, data)
        except (KeyError, cantools.database.errors.DecodeError):
            continue
    return None


def get_message_name(databases: list, frame_id: int) -> str:
    for db in databases:
        try:
            return db.get_message_by_frame_id(frame_id).name
        except Exception:
            continue
    return f"0x{frame_id:03X}"


# ─────────────────────────────────────────────────────────
# CAN reader task
# ─────────────────────────────────────────────────────────
_WINDOWS_INTERFACES = """
  On Windows, SocketCAN is not available. Use one of:
    PEAK PCAN USB:          --interface pcan         --channel PCAN_USBBUS1
    PEAK Ethernet Gateway:  --interface pcan_gateway --channel 50000
    Kvaser:                 --interface kvaser        --channel 0
    Vector:                 --interface vector        --channel 0
    IXXAT:                  --interface ixxat         --channel 0
    SLCAN (COM port):       --interface slcan         --channel COM3
  Or run without hardware:  --simulate
"""

# ─────────────────────────────────────────────────────────
# PCAN-Ethernet Gateway DR — UDP receiver
# ─────────────────────────────────────────────────────────

# Gateway UDP packets are 36 bytes:
#   [0:16]  outer header (length, type, zeros, timestamp)
#   [16:20] gateway routing channel ID (constant, not the CAN frame ID)
#   [20]    MSGTYPE flags  (0x01=RTR, 0x02=Extended, 0x04=Error)
#   [21]    DLC (0-8)
#   [22:24] padding (zeros)
#   [24:28] CAN arbitration ID (big-endian uint32)
#   [28:36] CAN data (8 bytes, padded)
_GW_HEADER_SIZE = 20
_GW_FRAME = struct.Struct(">BBxxI8s")  # MSGTYPE, DLC, 2-pad, CAN_ID, data


class PcanGatewayBus:
    """UDP socket receiver for the PCAN-Ethernet Gateway DR.

    Configure the gateway: Routing > Add Route, direction Send CAN > IP,
    protocol UDP, port = the port number passed as --channel.
    Set 'Frames per Packet' to 1.
    """

    def __init__(self, port: int):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("", port))
        self._sock.settimeout(0.1)
        self._count = 0
        log.info("PCAN Gateway: listening for UDP frames on port %d", port)

    def recv(self, timeout: float = 0.1) -> "can.Message | None":
        try:
            raw, addr = self._sock.recvfrom(4096)
        except socket.timeout:
            return None
        self._count += 1
        if self._count <= 10:
            log.info("PCAN Gateway: packet #%d from %s  len=%d  hex=%s",
                     self._count, addr, len(raw), raw.hex())
        if len(raw) < _GW_HEADER_SIZE + _GW_FRAME.size:
            log.warning("PCAN Gateway: short packet (%d bytes), skipping", len(raw))
            return None
        msgtype, dlc, arb_id, data = _GW_FRAME.unpack_from(raw, _GW_HEADER_SIZE)
        return can.Message(
            arbitration_id=arb_id,
            is_extended_id=bool(msgtype & 0x02),
            is_remote_frame=bool(msgtype & 0x01),
            is_error_frame=bool(msgtype & 0x04),
            data=data[:min(dlc, 8)],
            timestamp=time.time(),
        )

    def shutdown(self):
        self._sock.close()

async def can_reader(databases: list, bus_name: str, interface: str, channel: str, bitrate: int, verbose: bool):
    if interface == "pcan_gateway":
        try:
            port = int(channel)
        except ValueError:
            log.error("pcan_gateway: --channel must be a UDP port number (e.g. 50000), got %r", channel)
            return
        try:
            bus = PcanGatewayBus(port)
        except Exception as exc:
            log.error("Failed to open UDP socket on port %s: %s", channel, exc)
            return
        log.info("CAN bus '%s' — PCAN-Ethernet Gateway DR on UDP port %d", bus_name, port)
    else:
        log.info("Opening CAN bus '%s' — interface=%s  channel=%s  bitrate=%d", bus_name, interface, channel, bitrate)
        try:
            bus = can.interface.Bus(interface=interface, channel=channel, bitrate=bitrate)
        except Exception as exc:
            log.error("Failed to open CAN bus '%s': %s", bus_name, exc)
            if interface == "socketcan":
                log.error(_WINDOWS_INTERFACES)
            log.warning("Bus '%s' falling back to simulation", bus_name)
            await simulation_loop()
            return

    loop = asyncio.get_event_loop()
    decoded_count = 0
    total_count = 0
    unknown_ids: dict[int, int] = {}

    while True:
        msg = await loop.run_in_executor(None, bus.recv, 0.1)
        if msg is None:
            await asyncio.sleep(0)
            continue

        total_count += 1
        decoded = try_decode(databases, msg.arbitration_id, msg.data)
        if decoded:
            state.update(decoded)
            decoded_count += 1
            msg_name = get_message_name(databases, msg.arbitration_id)
            _add_log_entry(bus_name, msg.arbitration_id, msg_name, decoded)
            if verbose or decoded_count % 5000 == 0:
                log.info("[%s] ID 0x%X → %s", bus_name, msg.arbitration_id, decoded)

            # Reassemble 3-per-frame rolling cell voltage array into state['cell_voltages']
            if msg.arbitration_id == 0x8D:
                idx = int(decoded.get('CellVolt0PosIndex', 0))
                if 'cell_voltages' not in state:
                    state['cell_voltages'] = [None] * 72
                cells = state['cell_voltages']
                for j, key in enumerate(('CellVolt0', 'CellVolt1', 'CellVolt2')):
                    if key in decoded and 0 <= idx + j < 72:
                        cells[idx + j] = round(float(decoded[key]), 4)
        else:
            cnt = unknown_ids.get(msg.arbitration_id, 0) + 1
            unknown_ids[msg.arbitration_id] = cnt
            if cnt == 1:
                log.warning("[%s] Unknown CAN ID 0x%X (DLC=%d data=%s)",
                            bus_name, msg.arbitration_id, len(msg.data), msg.data.hex())

        if total_count % 1000 == 0:
            log.info("[%s] %d packets received, %d decoded, unknown IDs: %s",
                     bus_name, total_count, decoded_count,
                     {f"0x{k:X}": v for k, v in unknown_ids.items()})

        await asyncio.sleep(0)


# ─────────────────────────────────────────────────────────
# Simulation task
# ─────────────────────────────────────────────────────────
async def simulation_loop():
    log.info("Simulation mode — no CAN hardware required")
    t0 = time.time()
    _last_sent: dict[str, dict[str, float]] = {bus: {} for bus in _SIM_BUS_MESSAGES}

    while True:
        t = time.time() - t0
        full_state = _sim_state(t)
        state.update(full_state)
        now = time.time()

        for bus_name, messages in _SIM_BUS_MESSAGES.items():
            for frame_id, msg_name, rate_hz, keys in messages:
                last = _last_sent[bus_name].get(msg_name, 0.0)
                if now - last >= 1.0 / rate_hz:
                    _last_sent[bus_name][msg_name] = now
                    signals = {k: full_state[k] for k in keys if k in full_state}
                    _add_log_entry(bus_name, frame_id, msg_name, signals)

        await asyncio.sleep(0.02)


def _sim_state(t: float) -> dict:
    cycle_pos = (t % 600) / 600
    soc_base  = 20 + 60 * cycle_pos
    charging  = cycle_pos < 0.7
    soc       = soc_base + 2 * math.sin(t / 10)
    pack_v    = 580 + soc_base * 1.6 + 5 * math.sin(t / 15)
    pack_i    = (120 + 20 * math.sin(t / 20)) if charging else (-80 - 30 * math.sin(t / 25))
    cell_v    = pack_v / 168

    return {
        "SocMean": soc,
        "SocMin":  soc - 1.5,
        "SocMax":  soc + 1.5,
        "SOH":     95.2 + 0.5 * math.sin(t / 1000),
        "PackVoltage":             pack_v,
        "BusVoltage":              pack_v + (2.5 if charging else -1.2) + 0.3 * math.sin(t / 7),
        "PackCurrent":             pack_i,
        "PackChargeTargetVoltage": 690.0,
        "MinIsoRes":               4800 + 200 * math.sin(t / 100),
        "PackHvPathResistance":    1.2 + 0.05 * math.sin(t / 50),
        "CellVoltMin":   cell_v - 0.013 - 0.004 * math.sin(t / 40),
        "CellVoltMean":  cell_v,
        "CellVoltMax":   cell_v + 0.016 + 0.004 * math.sin(t / 35),
        "CellVoltTot":   pack_v,
        "CellTempMin":   22 + 4 * math.sin(t / 300) + (2 if charging else 0),
        "CellTempMean":  26 + 6 * math.sin(t / 280) + (3 if charging else 0),
        "CellTempMax":   30 + 7 * math.sin(t / 260) + (4 if charging else 0),
        "AmbientTemp":   21 + math.sin(t / 500),
        "AllowedPowerCharge":    max(0.0, 280 - max(0, (soc - 90) * 20)),
        "AllowedPowerDischarge": max(0.0, 450 - max(0, (20 - soc) * 15)),
        "AllowedCurrentCharge":    420.0,
        "AllowedCurrentDischarge": 750.0,
        "CellDcirMin":   195 - 5  * math.sin(t / 200),
        "CellDcirMean":  215 + 5  * math.sin(t / 200),
        "CellDcirMax":   240 + 10 * math.sin(t / 200),
        "CapacityMin":   278.0,
        "CapacityMean":  285.0,
        "CapacityMax":   292.0,
        "CapacityCumSumDischarged": 1247 + t * 0.02,
        "LvInputVoltage":        24.3 + 0.1 * math.sin(t / 20),
        "CurrentSensorHeat":      0.5 + 0.1 * math.sin(t / 30),
        "CurrentSensorHvDcdcOut": 2.1 + 0.3 * math.sin(t / 25),
        "IVT_Result_I":  pack_i * 1000 + 50 * math.sin(t / 5),
        "IVT_Result_U1": pack_v * 1000,
        "IVT_Result_U2": (pack_v + 2.0) * 1000,
        "IVT_Result_Wh": 98500 + t * 0.5,
        "IVT_Result_As": 354600 + t * 1.8,
        "cell_voltages": [
            round(cell_v + 0.002 * math.sin(t / 10 + i * 0.31) + 0.001 * math.sin(t / 40 + i * 0.07), 4)
            for i in range(72)
        ],
        # Firmware version & git hash (static, transmitted every 5 s)
        "FwVersionMajor": 1, "FwVersionMinor": 2, "FwVersionPatch": 3, "FwConfigNum": 0,
        # "a1b2c3d" in ASCII
        "GitHash0": 97, "GitHash1": 49, "GitHash2": 98, "GitHash3": 50,
        "GitHash4": 99, "GitHash5": 51, "GitHash6": 100, "GitHash7": 0,
    }


# ─────────────────────────────────────────────────────────
# WebSocket handler — pushes state + delta CAN log at 10 Hz
# ─────────────────────────────────────────────────────────
async def ws_handler(websocket):
    addr = websocket.remote_address
    log.info("Dashboard connected: %s", addr)
    clients.add(websocket)
    last_seq_per_bus: dict[str, int] = {}

    try:
        while True:
            payload = _sanitize_payload(dict(state))

            # Send only log entries this client hasn't seen yet
            new_log: dict[str, list] = {}
            for bus, dq in can_log.items():
                entries = list(dq)
                last = last_seq_per_bus.get(bus, -1)
                fresh = [e for e in entries if e["seq"] > last]
                if fresh:
                    new_log[bus] = fresh
                    last_seq_per_bus[bus] = fresh[-1]["seq"]
            if new_log:
                payload["_can_log"] = new_log

            await websocket.send(json.dumps(payload))
            await asyncio.sleep(0.1)
    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as exc:
        log.error("WebSocket handler error (client %s): %s", addr, exc, exc_info=True)
    finally:
        clients.discard(websocket)
        log.info("Dashboard disconnected: %s", addr)


# ─────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────
async def main(args):
    global _csv_logger
    if args.log:
        _csv_logger = CsvLogger(_HERE / "logs")

    databases = load_databases(args.dbc or [])

    # Build bus list from --bus NAME:IFACE:CHAN[:BITRATE], or fall back to --interface/--channel
    buses: list[tuple[str, str, str, int]] = []
    if args.bus:
        for spec in args.bus:
            parts = spec.split(":")
            if len(parts) < 3:
                log.error("Invalid --bus format '%s' (expected NAME:IFACE:CHAN[:BITRATE])", spec)
                continue
            name, iface, chan = parts[0], parts[1], parts[2]
            bitrate = int(parts[3]) if len(parts) > 3 else args.bitrate
            buses.append((name, iface, chan, bitrate))
    elif not args.simulate:
        buses = [("CAN", args.interface, args.channel, args.bitrate)]

    tasks = []
    if args.simulate:
        tasks.append(asyncio.create_task(simulation_loop()))
    else:
        for name, iface, chan, br in buses:
            tasks.append(asyncio.create_task(
                can_reader(databases, name, iface, chan, br, args.verbose)
            ))

    log.info("WebSocket server listening on ws://localhost:%d", args.port)
    log.info("Open battery-dashboard/dashboard.html in your browser")

    try:
        async with websockets.serve(ws_handler, "localhost", args.port):
            await asyncio.gather(*tasks)
    finally:
        if _csv_logger:
            _csv_logger.close()


if __name__ == "__main__":
    import sys
    _default_iface   = "socketcan"    if sys.platform != "win32" else "pcan"
    _default_channel = "can0"         if sys.platform != "win32" else "PCAN_USBBUS1"
    p = argparse.ArgumentParser(description="Battery Dashboard CAN → WebSocket server")
    p.add_argument("--interface", default=_default_iface,
                   help="python-can interface type (pcan, kvaser, socketcan, slcan, ixxat, vector, …)")
    p.add_argument("--channel",   default=_default_channel,
                   help="CAN channel / device name")
    p.add_argument("--bitrate",   type=int, default=500_000,
                   help="CAN bitrate in bps (default: 500000)")
    p.add_argument("--bus",       action="append", metavar="NAME:IFACE:CHAN[:BITRATE]",
                   help="CAN bus definition (repeatable). Example: BMS:pcan:PCAN_USBBUS1 or IVT:pcan:PCAN_USBBUS2:250000")
    p.add_argument("--dbc",       action="append", metavar="PATH",
                   help="Extra DBC file to load (repeatable)")
    p.add_argument("--port",      type=int, default=8765,
                   help="WebSocket port (default: 8765)")
    p.add_argument("--simulate",  action="store_true",
                   help="Use simulated data — no CAN hardware required")
    p.add_argument("--verbose",   action="store_true",
                   help="Log every decoded CAN message")
    p.add_argument("--log",       action="store_true",
                   help="Write decoded CAN messages to logs/<timestamp>.csv")
    asyncio.run(main(p.parse_args()))
