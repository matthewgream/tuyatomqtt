#!/usr/bin/env python3

# -----------------------------------------------------------------------------------------------------------------------------------------
# tuyatomqtt: Tuya devices (smart plugs and switches) to MQTT and back, on the local network - no cloud while it runs.
#
# Each device configured (device.<id>=<name>) is talked to directly, by tinytuya, over a connection kept open: what it says of
# itself (a switch turned, its power) comes as it happens, and requests go the same way. A device's address is found from its own
# broadcasts (UDP 6666/6667 - and 7000, a 3.5's answer to the discovery asked for every 30 s), so a new DHCP lease is followed;
# ip.<name> fixes one. A device takes one local connection at a time: while this runs, other local tools can't reach it. Its local key, and what its
# data points mean (their names, units and scale), come from the Tuya cloud, once: --sync (an IoT platform project's API key: the
# tinytuya wizard's tinytuya.json, put in the state directory as cloud.json) writes them to devices.json there, root only. Again
# whenever a device is added, or paired anew (its key changes).
#
#   <topic>/devices/<name>   retained, each device: {"id","name","label","order","actions":[…],"confirm","cycle_seconds","off_minutes",
#                            "product","model","ip","version","available","on","countdown","power_w","voltage_v","current_ma",
#                            "values":{<code>: <value, scaled; dp_<n> if not mapped>},"ts"} ("on" and the rest only where it has them) -
#                            at start, on a change, each refresh; one that isn't configured any more, cleared (its retained topic)
#   <topic>/events           {"type":"switch","device","on","was"} | {"type":"available","device","available"} as they happen;
#                            {"type":"request","ok",...} each request's outcome
#   <topic>/status           retained: online / offline - and afresh each refresh (its beat)
#   <topic>/request          {"device":<name|id>,"action":"on|off|toggle|cycle"[,"seconds":<n>]} - cycle: off, then on again after
#                            seconds (cycle-seconds, 15): by the device's own countdown, set once it's off, where it has one (so it
#                            comes back even if this stops meanwhile), and by this, a few seconds later, if it hasn't
#
# actions.<name> (none, or a list: on,off,toggle,cycle) holds a device to those: a power strip's network switch to cycle, say.
# off-minutes.<name> turns a device off if it's left on: each time it's turned on (asked here, at its button, in the app), and at
# each request to turn it on, its own countdown is set, so it's off by then even if this stops meanwhile. cycle-seconds.<name>, its
# cycle's (else cycle-seconds). For its clients, published with it (a console's button, say: a client makes its own of a device as it
# comes): label.<name> (as it's shown; else its name), confirm.<name>=true (a press of it to be confirmed: the client asks it), and
# its actions, off-minutes and cycle - in the configuration's order.
#
# Settings: a key=value config file (--config <file>, default tuyatomqtt.cfg), each also a --key value flag:
#   mqtt-server=mqtt://localhost mqtt-client=tuyatomqtt mqtt-topic=tuya state-dir=/var/lib/tuyatomqtt device.<id>=<name>
#   ip.<name>=<address> actions.<name>=<list> off-minutes.<name>=<n> cycle-seconds.<name>=<n> label.<name>=<text> confirm.<name>=true
#   poll=60 (each device's power and state asked: the connection's alive while they're
#   answered) refresh=3600 cycle-seconds=15 debug=false
# -----------------------------------------------------------------------------------------------------------------------------------------

import asyncio
import json
import logging
import os
import queue
import secrets
import signal
import select
import socket
import sys
import threading
import time
from pathlib import Path
from urllib.parse import urlparse

import aiomqtt
import tinytuya
import tinytuya.scanner

CONFIG_FILE_DEFAULT = "tuyatomqtt.cfg"
RECONNECT_MIN, RECONNECT_MAX = 5, 300
HEARTBEAT = 10  # seconds: a device's connection kept alive (they drop an idle one after ~30 s); its answers aren't seen
RECEIVE = 1  # seconds a wait for a device's word lasts: requests are taken between
UNSEEN = 30  # seconds after the start before a device not yet seen is said to be unreachable
DISCOVER = 30  # seconds between discovery broadcasts (to port 7000: a 3.5 answers only those)
CYCLE_BACKSTOP = 5  # seconds after a cycle's countdown should have turned it on, before this does
EVENTS_QUEUED = 1000
ACTIONS = ("on", "off", "toggle", "cycle")
SECRET = ("key", "local_key", "apikey", "apisecret")  # never logged
GONE_CODES = ("901", "905", "914")  # tinytuya's: can't connect, offline, the wrong key or version: the connection's tried afresh
POWER = {"cur_power": "power_w", "cur_voltage": "voltage_v", "cur_current": "current_ma"}  # codes, and their plain names here


# ---- settings


def config_load(argv):
    flags, i = {}, 1
    while i < len(argv):
        if argv[i].startswith("--"):
            key = argv[i][2:]
            if i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                flags[key] = argv[i + 1]
                i += 1
            else:
                flags[key] = "true"
        i += 1
    file = flags.pop("config", CONFIG_FILE_DEFAULT)
    config = {}
    try:
        for line in Path(file).read_text().splitlines():
            text = line.strip()
            if text and not text.startswith("#") and "=" in text:
                key, value = text.split("=", 1)
                config[key.strip()] = value.strip()
    except OSError as e:
        print(f"config: could not load '{file}': {e}", file=sys.stderr)
    config.update(flags)
    shown = {k: ("<set>" if k.split(".")[0].lower() in SECRET else v) for k, v in config.items()}
    print(f"config: file='{file}', " + ", ".join(f"{k}='{v}'" for k, v in shown.items()))
    return config


config = config_load(sys.argv)
MQTT_SERVER = config.get("mqtt-server", "mqtt://localhost")
MQTT_CLIENT = config.get("mqtt-client", "tuyatomqtt")
TOPIC = config.get("mqtt-topic", "tuya")
STATE_DIR = Path(config.get("state-dir", "/var/lib/tuyatomqtt"))
DEVICES_FILE = Path(config.get("devices-file", str(STATE_DIR / "devices.json")))
CLOUD_FILE = Path(config.get("cloud-file", str(STATE_DIR / "cloud.json")))
POLL = max(int(config.get("poll", "60")), 10)
REFRESH = max(int(config.get("refresh", "3600")), 60)
CYCLE_SECONDS = min(max(int(config.get("cycle-seconds", "15")), 3), 600)
NAMES = {k[len("device.") :]: v for k, v in config.items() if k.startswith("device.")}
IPS = {k[len("ip.") :]: v for k, v in config.items() if k.startswith("ip.")}
ALLOWED = {
    k[len("actions.") :]: tuple(a.strip() for a in v.split(",") if a.strip() in ACTIONS) for k, v in config.items() if k.startswith("actions.")
}
OFF_MINUTES = {k[len("off-minutes.") :]: int(v) for k, v in config.items() if k.startswith("off-minutes.") and v.strip().isdigit() and int(v) > 0}
CYCLES = {k[len("cycle-seconds.") :]: min(max(int(v), 3), 600) for k, v in config.items() if k.startswith("cycle-seconds.") and v.strip().isdigit()}
LABELS = {k[len("label.") :]: v for k, v in config.items() if k.startswith("label.") and v}
CONFIRM = {k[len("confirm.") :] for k, v in config.items() if k.startswith("confirm.") and v.lower() in ("true", "1", "yes")}
DEBUG = config.get("debug", "false") in ("true", "1")
SILENT = 2 * POLL + 15  # seconds without a word from a device (each poll is answered): its connection's gone

logging.basicConfig(level=logging.DEBUG if DEBUG else logging.WARNING, format="%(name)s: %(message)s")
logging.getLogger("tinytuya").setLevel(logging.WARNING)  # even with debug: its debug has the keys, and the session keys
log = print


def now():
    return int(time.time())


def save_json(path, data):  # root only: it holds keys
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(temp, path)


# ---- --sync: the devices, their keys and data points, from the cloud


def sync():
    try:
        cloud = json.loads(CLOUD_FILE.read_text())
    except (OSError, ValueError) as e:
        log(f"sync: {CLOUD_FILE}: {e} (the tinytuya wizard's tinytuya.json, there, root only)")
        return 1
    c = tinytuya.Cloud(apiRegion=cloud.get("apiRegion"), apiKey=cloud.get("apiKey"), apiSecret=cloud.get("apiSecret"), apiDeviceID=cloud.get("apiDeviceID"))
    if getattr(c, "error", None):
        log(f"sync: the cloud: {c.error}")
        return 1
    devices = c.getdevices(verbose=False, include_map=True)
    if isinstance(devices, dict):  # its error
        log(f"sync: the cloud: {devices.get('Payload') or devices.get('Error') or devices}")
        return 1
    save_json(DEVICES_FILE, devices)
    log(f"sync: {len(devices)} devices on the account, kept in {DEVICES_FILE} (root only):")
    for d in devices:
        bridged = NAMES.get(d.get("id", ""))
        log(
            f"  {d.get('name')!r}: id {d.get('id')}, {d.get('product_name') or d.get('category')}, key {'yes' if d.get('key') else 'none'}, "
            f"{len(d.get('mapping') or {})} data points{', bridged as ' + bridged if bridged else ''}"
        )
    for i in set(NAMES) - {d.get("id") for d in devices}:
        log(f"  device.{i}: not on the account")
    return 0


# ---- the devices' broadcasts: where each is


class Seen(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True, name="seen")
        self.at = {}  # id -> (ip, version): the last said (a device says nothing while connected to: kept)
        self.lock = threading.Lock()

    def where(self, dev_id):
        with self.lock:
            return self.at.get(dev_id, (None, None))

    def run(self):
        sockets = []
        for port in (tinytuya.UDPPORT, tinytuya.UDPPORTS, tinytuya.UDPPORTAPP):  # 6666 (3.1), 6667 (3.3 on), 7000 (3.5's answers)
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            if hasattr(socket, "SO_REUSEPORT"):  # beside a tinytuya scan
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            try:
                s.bind(("", port))
                sockets.append(s)
            except OSError as e:
                log(f"seen: UDP {port}: {e} (devices that say they're there only on it won't be found)")
        asked = 0
        while True:
            if time.time() - asked >= DISCOVER:
                asked = time.time()
                try:
                    tinytuya.scanner.send_discovery_request()
                except Exception as e:  # noqa: BLE001 - only the 3.5s need it
                    log(f"seen: discovery: {e}")
            try:
                ready, _, _ = select.select(sockets, [], [], 5)
            except OSError:
                time.sleep(1)
                continue
            for s in ready:
                try:
                    data, (address, _) = s.recvfrom(4096)
                    said = json.loads(tinytuya.decrypt_udp(data))
                except Exception:  # noqa: BLE001 - another's broadcast, or a broken one
                    continue
                dev_id = said.get("gwId") or said.get("id")
                if not dev_id or said.get("from") == "app":  # (an app's discovery: this one's own, say)
                    continue
                ip = said.get("ip") or address
                with self.lock:
                    before = self.at.get(dev_id, (None,))[0]
                    self.at[dev_id] = (ip, float(said.get("version") or 3.3))
                if before != ip and dev_id in NAMES:
                    log(f"seen: {NAMES[dev_id]} at {ip} (protocol {said.get('version')})")


# ---- a device: its connection, kept open, in a thread of its own (tinytuya's calls block)


class Device(threading.Thread):
    def __init__(self, bridge, dev_id, name, info):
        super().__init__(daemon=True, name=name)
        self.bridge, self.id, self.name = bridge, dev_id, name
        self.order = list(NAMES).index(dev_id)  # (the configuration's)
        self.label, self.confirm, self.cycle_seconds = LABELS.get(name, name), name in CONFIRM, CYCLES.get(name, CYCLE_SECONDS)
        self.key = info.get("key", "")
        self.product, self.model = info.get("product_name") or info.get("category") or "", info.get("model") or ""
        self.mapping = {str(n): m for n, m in (info.get("mapping") or {}).items()}  # dp -> {"code","type","values":{"unit","scale"}}
        for m in self.mapping.values():
            if isinstance(m.get("values"), str):  # (some cloud answers have it as JSON text)
                try:
                    m["values"] = json.loads(m["values"])
                except ValueError:
                    m["values"] = {}
        self.codes = {m.get("code"): n for n, m in self.mapping.items() if m.get("code")}
        self.switch = self.codes.get("switch_1") or self.codes.get("switch") or "1"
        self.countdown = self.codes.get("countdown_1") or self.codes.get("countdown")
        most = ((self.mapping.get(self.countdown) or {}).get("values") or {}).get("max") or 86400
        self.off_after = min(OFF_MINUTES.get(name, 0) * 60, most) if self.countdown else 0  # seconds; 0: none
        self.arm = False  # its countdown to be set, to turn it off after off_after
        if OFF_MINUTES.get(name) and not self.countdown:
            log(f"{name}: off-minutes: it has no countdown, so it's not turned off")
        self.dps = {}
        self.ip, self.version = None, None
        self.available = None
        self.requests = queue.Queue()
        self.cycle_on = None  # when a cycle's on is this one's to send, if it isn't on by then
        self.started = time.time()
        self.stopping = False

    def allowed(self):
        return ALLOWED.get(self.name, ACTIONS)

    # what it says, as published
    def state(self):
        dps = dict(self.dps)  # (a copy: the device's thread changes it)
        values = {}
        for n, raw in dps.items():
            m = self.mapping.get(n, {})
            code = m.get("code") or f"dp_{n}"
            scale = ((m.get("values") or {}).get("scale") or 0) if m.get("type") == "Integer" else 0
            values[code] = raw / 10**scale if scale and isinstance(raw, (int, float)) and not isinstance(raw, bool) else raw
        state = {"id": self.id, "name": self.name, "label": self.label, "order": self.order, "actions": list(self.allowed()), "confirm": self.confirm, "cycle_seconds": self.cycle_seconds}
        state |= {"product": self.product, "model": self.model, "ip": self.ip, "version": self.version, "available": bool(self.available)}
        if isinstance(dps.get(self.switch), bool):
            state["on"] = dps[self.switch]
        if self.countdown and self.countdown in dps:
            state["countdown"] = dps[self.countdown]
        if self.off_after:
            state["off_minutes"] = self.off_after // 60
        for code, plain in POWER.items():
            if code in values:
                state[plain] = values[code]
        return {**state, "values": values}

    def merge(self, dps, publish=True):
        was = self.dps.get(self.switch)
        changed = any(self.dps.get(str(n)) != v for n, v in dps.items())
        self.dps.update({str(n): v for n, v in dps.items()})
        if changed and publish:
            self.bridge.publish_device(self)
        if self.off_after and self.dps.get(self.switch) is True and was is not True:  # turned on; or found on, and not counting down
            self.arm = was is False or not self.dps.get(self.countdown)
        if str(self.switch) in {str(n) for n in dps} and was is not None and was != self.dps.get(self.switch):
            self.bridge.event({"type": "switch", "device": self.name, "on": self.dps.get(self.switch), "was": was})
            log(f"{self.name}: {'on' if self.dps.get(self.switch) else 'off'}")
        return changed

    def set_available(self, available, why=""):
        if available != self.available:
            if self.available is not None or not available:
                self.bridge.event({"type": "available", "device": self.name, "available": available, **({"why": why} if why else {})})
            log(f"{self.name}: {'connected' if available else 'not reached'}{' (' + why + ')' if why else ''}")
            self.available = available
            self.bridge.publish_device(self)
            return True
        return False

    def where(self):
        ip, version = self.bridge.seen.where(self.id)
        return IPS.get(self.name) or ip or self.ip, version or self.version or 3.3

    # a request: done here, on this thread's connection; its outcome said
    def handle(self, d, request):
        action, seconds = request["action"], request.get("seconds", self.cycle_seconds)
        on = self.dps.get(self.switch)
        if action == "toggle":
            action = "off" if on else "on"
        if action == "cycle":  # off; then, apart (a switch's change can end a countdown), its countdown: from off, it turns it on
            self.answer(d.set_value(self.switch, False))
            if self.countdown:
                self.answer(d.set_value(self.countdown, seconds))
            self.cycle_on = time.time() + seconds + (CYCLE_BACKSTOP if self.countdown else 0)
        else:
            self.answer(d.set_value(self.switch, action == "on"))
            if action == "on" and self.off_after:  # (already on: its time's begun again)
                self.arm = True
        log(f"request: {self.name}: {action}{f' ({seconds} s)' if action == 'cycle' else ''} done")
        self.bridge.event({"type": "request", "ok": True, "device": self.name, "action": action, **({"seconds": seconds} if action == "cycle" else {})})

    def answer(self, reply):
        if isinstance(reply, dict) and reply.get("Err"):
            raise RuntimeError(f"the device: {reply.get('Error')} ({reply.get('Err')})")
        if isinstance(reply, dict) and isinstance(reply.get("dps"), dict):
            self.merge(reply["dps"])

    def refused(self, request, why):
        log(f"request: {self.name}: refused: {why}")
        self.bridge.event({"type": "request", "ok": False, "device": self.name, "error": why, "request": request})

    def run(self):
        delay = RECONNECT_MIN
        while not self.stopping:
            ip, version = self.where()
            if not ip:
                if time.time() - self.started >= UNSEEN:
                    self.set_available(False, "not seen on the network")
                time.sleep(2)
                continue
            self.ip, self.version = ip, version
            d = None
            try:
                d = tinytuya.Device(self.id, ip, self.key, version=version, connection_timeout=5, connection_retry_limit=1, connection_retry_delay=1, persist=True)
                d.set_socketPersistent(True)
                status = d.status()
                if not isinstance(status, dict) or "dps" not in status:
                    raise ConnectionError(f"{(status or {}).get('Error', 'no status')} ({(status or {}).get('Err', '-')})")
                d.set_socketTimeout(RECEIVE)
                changed = self.merge(status["dps"], publish=False)  # (published once, as available)
                if not self.set_available(True) and changed:
                    self.bridge.publish_device(self)
                delay = RECONNECT_MIN
                beat = polled = heard = time.time()
                while not self.stopping:
                    try:
                        request = self.requests.get_nowait()
                        try:
                            self.handle(d, request)
                        except Exception as e:  # noqa: BLE001 - said, and the connection's tried again
                            self.refused(request, str(e))
                            raise
                    except queue.Empty:
                        pass
                    t = time.time()
                    if self.cycle_on and t >= self.cycle_on:
                        self.cycle_on = None
                        if self.dps.get(self.switch) is not True:
                            log(f"{self.name}: a cycle's on{', its countdown having not,' if self.countdown else ''} sent")
                            self.answer(d.set_value(self.switch, True))
                    if self.arm and not self.cycle_on:  # (a cycle's countdown first)
                        self.arm = False
                        if self.dps.get(self.switch) is True:
                            self.answer(d.set_value(self.countdown, self.off_after))
                            log(f"{self.name}: on: off in {self.off_after // 60} min, by its countdown")
                    if t - polled >= POLL:  # its power measured afresh (not said unless asked), and all it has: always answered
                        polled = t
                        asked = [int(n) for c, n in self.codes.items() if c in POWER]
                        if asked:
                            d.updatedps(asked, nowait=True)
                        d.status(nowait=True)
                    if t - beat >= HEARTBEAT:
                        beat = t
                        d.heartbeat(nowait=True)
                    data = d.receive()  # (None: nothing said in RECEIVE)
                    if isinstance(data, dict):
                        if isinstance(data.get("dps"), dict):
                            heard = t
                            self.merge(data["dps"])
                        elif data.get("Err"):
                            if str(data.get("Err")) in GONE_CODES:
                                raise ConnectionError(f"{data.get('Error')} ({data.get('Err')})")
                            if DEBUG:
                                log(f"{self.name}: {data.get('Error')} ({data.get('Err')})")
                    if t - heard >= SILENT:
                        raise ConnectionError(f"nothing from it in {SILENT}s")
            except Exception as e:  # noqa: BLE001 - not reached, or gone: again in a while
                self.set_available(False, str(e))
            finally:
                if d is not None:
                    try:
                        d.close()
                    except Exception:  # noqa: BLE001
                        pass
            if self.cycle_on:  # a cycle's on still to send (if it's needed): soon, not after the backoff
                delay = RECONNECT_MIN
            time.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX)


# ---- the bridge: MQTT, and the devices' threads


class Bridge:
    def __init__(self, loop):
        self.loop = loop
        self.mqtt = None
        self.out = asyncio.Queue()  # (subtopic, payload, retain), from the threads
        self.events = asyncio.Queue(maxsize=EVENTS_QUEUED)
        self.seen = Seen()
        self.devices = {}  # id -> Device

    # from any thread
    def publish_device(self, device):
        state = {**device.state(), "ts": now()}
        self.loop.call_soon_threadsafe(self.out.put_nowait, (f"devices/{device.name}", state, True))

    def event(self, payload):
        payload = {**payload, "ts": now()}
        if DEBUG:
            log(f"event: {json.dumps(payload)}")

        def put():
            try:
                self.events.put_nowait(payload)
            except asyncio.QueueFull:
                pass

        self.loop.call_soon_threadsafe(put)

    async def publish(self, subtopic, payload, retain=False):
        if self.mqtt is not None:
            try:
                await self.mqtt.publish(f"{TOPIC}/{subtopic}", payload if isinstance(payload, str) else json.dumps(payload), retain=retain)
            except aiomqtt.MqttError as e:
                log(f"mqtt: publish {subtopic}: {e}")

    def begin(self):
        try:
            known = {d["id"]: d for d in json.loads(DEVICES_FILE.read_text()) if "id" in d}
        except (OSError, ValueError) as e:
            raise RuntimeError(f"{DEVICES_FILE}: {e} (--sync first)") from e
        for dev_id, name in NAMES.items():
            if dev_id not in known:
                log(f"device.{dev_id} ({name}): not in {DEVICES_FILE} (--sync again?)")
                continue
            if not known[dev_id].get("key"):
                log(f"{name}: no local key in {DEVICES_FILE}")
                continue
            self.devices[dev_id] = Device(self, dev_id, name, known[dev_id])
        if not self.devices:
            raise RuntimeError("no devices to bridge (device.<id>=<name>)")
        self.seen.start()
        for device in self.devices.values():
            device.start()

    # ---- requests: {"device","action"[,"seconds"]}

    def request(self, payload):
        try:
            request = json.loads(payload)
            if not isinstance(request, dict):
                raise ValueError("not a JSON object")
        except ValueError as e:
            self.event({"type": "request", "ok": False, "error": f"not understood: {e}", "request": payload[:200]})
            return
        which = str(request.get("device", "")).lower()
        device = next((d for d in self.devices.values() if which in (d.name.lower(), d.id.lower())), None)
        if device is None:
            self.event({"type": "request", "ok": False, "error": f"no device '{request.get('device')}' (known: {', '.join(d.name for d in self.devices.values())})", "request": request})
            return
        action = request.get("action")
        if action not in ACTIONS:
            device.refused(request, f"action: one of {', '.join(ACTIONS)}")
        elif action not in device.allowed():
            device.refused(request, f"{action}: not allowed here ({', '.join(device.allowed()) or 'none'})")
        elif not device.available:
            device.refused(request, "not connected")
        else:
            seconds = request.get("seconds", device.cycle_seconds)
            if action == "cycle" and not (isinstance(seconds, int) and 3 <= seconds <= 600):
                device.refused(request, "seconds: 3 to 600")
                return
            device.requests.put({"action": action, "seconds": seconds})

    # ---- MQTT

    async def mqtt_forever(self):
        url = urlparse(MQTT_SERVER if "://" in MQTT_SERVER else f"mqtt://{MQTT_SERVER}")
        will = aiomqtt.Will(f"{TOPIC}/status", "offline", retain=True)
        while True:
            try:
                async with aiomqtt.Client(url.hostname or "localhost", port=url.port or 1883, identifier=f"{MQTT_CLIENT}-{secrets.token_hex(3)}", will=will) as client:
                    self.mqtt = client
                    log(f"mqtt: connected to {MQTT_SERVER}, publishing {TOPIC}/#")
                    await self.publish("status", "online", retain=True)
                    for device in self.devices.values():
                        if device.available is not None:
                            await self.publish(f"devices/{device.name}", {**device.state(), "ts": now()}, retain=True)
                    await client.subscribe(f"{TOPIC}/request")
                    await client.subscribe(f"{TOPIC}/devices/+")  # (the retained ones: of a device not configured any more, cleared)
                    names = {d.name for d in self.devices.values()}

                    async def sender():
                        while True:
                            subtopic, payload, retain = await self.out.get()
                            await self.publish(subtopic, payload, retain)

                    async def events():
                        while True:
                            await self.publish("events", await self.events.get())

                    async def refresh():  # each device afresh, changed or not, and the status: their beat
                        while True:
                            await asyncio.sleep(REFRESH - time.time() % REFRESH)
                            await self.publish("status", "online", retain=True)
                            for device in self.devices.values():
                                await self.publish(f"devices/{device.name}", {**device.state(), "ts": now()}, retain=True)

                    tasks = [asyncio.create_task(t()) for t in (sender, events, refresh)]
                    try:
                        async for message in client.messages:
                            topic = str(message.topic)
                            if topic == f"{TOPIC}/request":
                                self.request(message.payload.decode(errors="replace"))
                            elif topic.startswith(f"{TOPIC}/devices/") and topic.split("/")[-1] not in names and message.payload:
                                log(f"mqtt: {topic}: not configured any more, cleared")
                                await client.publish(topic, b"", retain=True)
                    finally:
                        for task in tasks:
                            task.cancel()
            except aiomqtt.MqttError as e:
                log(f"mqtt: {e}, reconnecting in 5s")
            self.mqtt = None
            await asyncio.sleep(5)


async def main():
    log(f"tuyatomqtt: {len(NAMES)} devices, to {MQTT_SERVER} {TOPIC}/#, asked every {POLL}s, refreshed every {REFRESH}s")
    loop = asyncio.get_running_loop()
    bridge = Bridge(loop)
    bridge.begin()
    task = asyncio.create_task(bridge.mqtt_forever())
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    log("stopping")
    for device in bridge.devices.values():
        device.stopping = True
    await bridge.publish("status", "offline", retain=True)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


if __name__ == "__main__":
    if config.get("sync") == "true":
        sys.exit(sync())
    asyncio.run(main())
