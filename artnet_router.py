#!/usr/bin/env python3
"""Art-Net router: (source interface, universe) -> (unicast IP, universe), per-route output rate, node discovery, web UI.

Run:   python artnet_router.py      (Python 3.11+ recommended: accurate sleep timer on Windows)
Open:  the address printed in the console (default http://127.0.0.1:8080)
Config: artnet_router.json next to this script (as .exe: %APPDATA%\\ArtNetRouter).
The core needs only the standard library. Optional: `pip install pystray pillow` adds a tray icon
(open UI, start with Windows, quit); build_exe.bat packs everything into ArtNetRouter.exe.
"""
import base64, concurrent.futures, gzip, hmac, json, os, queue, random, re, shutil, socket, struct, subprocess, sys, tempfile, threading, time, webbrowser, zipfile
from urllib.parse import parse_qs, quote, urlparse
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = 6454
FAILOVER_S = 2.0  # default: backup mode takes over when live input was silent this long (config: failover_s)
RX_HIDE_S = 30.0  # incoming universes/senders silent this long disappear from the list
HOLD_S = 3.0      # fixed-rate routes keep repeating the last frame this long after input stops
FROZEN = getattr(sys, "frozen", False)   # True when running as the packed .exe
APP_NAME = "ArtNetRouter"
LOCK_PORT = 47653                        # local port used to allow only one running copy
WEB_PORT = 0


def cfg_dir():
    if not FROZEN:
        return os.path.dirname(os.path.abspath(__file__))
    d = os.path.join(os.environ.get("APPDATA") or os.path.expanduser("~"), APP_NAME)
    os.makedirs(d, exist_ok=True)
    old = os.path.join(os.path.dirname(sys.executable), "artnet_router.json")   # migrate a config kept next to the exe
    new = os.path.join(d, "artnet_router.json")
    if os.path.exists(old) and not os.path.exists(new):
        shutil.copy(old, new)
    return d


CFG_DIR = cfg_dir()
CFG_PATH = os.path.join(CFG_DIR, "artnet_router.json")
PRESET_PATH = os.path.join(CFG_DIR, "artnet_presets.json")
POLL = b"Art-Net\x00\x00\x20\x00\x0e\x02\x00"   # ArtPoll, TalkToMe bit 1: please also announce yourself on changes

lock = threading.Lock()
cfg = {"http_host": "127.0.0.1", "http_port": 8080, "listen": [], "routes": [],
       "scan": True, "scan_ifaces": [], "scan_targets": [], "ignore_ifaces": [],
       "node_timeout_s": 15, "ping_check": True}
table = {}        # (iface, universe) -> [(route_idx, route)]
rx_stats = {}     # (iface, universe) -> Stat
rx_src = {}       # (iface, universe, sender ip) -> Stat   (who sends what)
tx_stats = {}     # route_idx -> Stat
latest = {}       # route_idx -> (frame, timestamp)  for fixed-rate routes
reply_stats = {}  # node ip -> {count, last, gaps}: how often a node really announces itself
ping_seen = {}    # node ip -> time of the last answered ping
devices = {}      # (ip, bind_index, port_idx) -> discovered node port
sender_names = {} # ip -> name from any ArtPollReply (also controllers that have no ports), shown for incoming Art-Net
receivers, pacers = [], []
presets = []       # snapshots: {id, name, created, frames: {universe: base64 DMX data}}
player = {"thread": None, "id": None, "name": "", "fps": 30, "unis": [], "override": True,
          "kind": "", "pos": 0, "dur": 0, "loop": False, "error": ""}
override_unis = set()   # universes whose live input is ignored while a preset plays
caps = {}         # route_idx -> CapState  (routes where out fps is only an upper limit)
tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)


class Stat:
    def __init__(s):
        s.count = 0; s.errors = 0; s.last = 0.0; s.times = deque(); s.src = ""; s.preview = []; s.frame = b""

    def hit(s, now):
        s.count += 1; s.last = now; s.times.append(now)

    def fps(s, now):
        while s.times and now - s.times[0] > 1:
            s.times.popleft()
        return len(s.times)


class CapState:
    def __init__(self, fps):
        self.period = 1.0 / fps
        self.last = -1e9      # perf_counter time of the last frame sent
        self.pending = None   # newest frame waiting for its slot
        self.lock = threading.Lock()


def send_frame(idx, r, frame):
    try:
        tx.sendto(frame, (r["dst_ip"], PORT))
        with lock:
            tx_stats[idx].hit(time.time())
            tx_stats[idx].frame = bytes(frame[18:])
    except OSError:
        with lock:
            tx_stats[idx].errors += 1


def cap_send(idx, r, frame):
    """Limit mode: send at once if the slot is free (output follows input), otherwise keep only the newest frame."""
    st = caps[idx]
    with st.lock:
        t = time.perf_counter()
        if t - st.last >= st.period - 0.0005:
            st.last, st.pending = t, None
            send_frame(idx, r, frame)
        else:
            st.pending = frame


class CapPacer(threading.Thread):
    """Delivers a frame that arrived too early, as soon as its slot opens, so the last frame is never lost."""

    def __init__(self, idx, route):
        super().__init__(daemon=True)
        self.idx, self.r, self.stop = idx, route, False

    def run(self):
        st = caps[self.idx]
        while not self.stop:
            with st.lock:
                t = time.perf_counter()
                if st.pending is not None:
                    d = st.last + st.period - t
                    if d <= 0.0005:
                        st.last, frame, st.pending = t, st.pending, None
                        send_frame(self.idx, self.r, frame)
                        continue
                else:
                    d = 0.002
            if d > 0.0015:
                time.sleep(min(d - 0.001, 0.05))


def playback_routes(uni):
    """Routes that presets and recordings may drive for this universe (routes can opt out)."""
    return [x for (_, u), lst in list(table.items()) if u == uni for x in lst if x[1].get("playback", True)]


def dispatch(routes, data, src, uni):
    """Feed one ArtDmx packet (live or from a preset) into the given routes."""
    now = time.time()
    for idx, r in routes:
        want = r.get("src_device", "")
        if want and src != "preset" and src != want:
            continue    # this route listens to one specific sender only
        if src == r["dst_ip"] and r["dst_universe"] == uni:
            continue  # same host + same universe = would loop back into itself
        out = bytearray(data)
        out[14] = r["dst_universe"] & 0xFF
        out[15] = (r["dst_universe"] >> 8) & 0x7F
        if r["fps"] > 0:
            if r["cap"]:
                cap_send(idx, r, bytes(out))
            else:
                latest[idx] = (bytes(out), now)   # the fixed-rate pacer sends it
            continue
        try:
            tx.sendto(out, (r["dst_ip"], PORT))
            with lock:
                tx_stats[idx].hit(now)
                tx_stats[idx].frame = bytes(out[18:])
        except OSError:
            with lock:
                tx_stats[idx].errors += 1


class Receiver(threading.Thread):
    def __init__(self, iface):
        super().__init__(daemon=True)
        self.iface = iface
        self.stop = threading.Event()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        # Windows: binding to the adapter IP also receives its subnet broadcast.
        # Linux: binding to a unicast IP does NOT get broadcasts, so bind to all.
        self.sock.bind((iface if os.name == "nt" else "0.0.0.0", PORT))
        self.sock.settimeout(0.5)

    def run(self):
        while not self.stop.is_set():
            try:
                data, addr = self.sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                break
            if len(data) < 12 or data[:8] != b"Art-Net\x00":
                continue
            op = data[8] | data[9] << 8
            if op == 0x2100:                       # ArtPollReply -> discovered node
                parse_reply(data, addr[0])
                continue
            if op != 0x5000 or len(data) < 18:
                continue
            uni = data[14] | ((data[15] & 0x7F) << 8)
            now = time.time()
            frame = bytes(data[18:18 + min(512, (data[16] << 8) | data[17])])
            with lock:
                st = rx_stats.setdefault((self.iface, uni), Stat())
                st.hit(now); st.src = addr[0]; st.preview = list(data[18:26])
                st.frame = frame
                ss = rx_src.setdefault((self.iface, uni, addr[0]), Stat())
                ss.hit(now); ss.src = addr[0]; ss.frame = frame; ss.preview = list(data[18:26])
                routes = table.get((self.iface, uni), ())
            if recorder.active:
                recorder.feed(self.iface, uni, frame, addr[0])
            if uni in override_unis:           # a playing preset/recording replaces live input ...
                routes = [x for x in routes if not x[1].get("playback", True)]   # ... except on routes opted out of playback
            if routes:
                dispatch(routes, data, addr[0], uni)

class Pacer(threading.Thread):
    """Sends the newest frame of one route at a fixed rate (repeats it if input is slower, drops extras if faster)."""

    def __init__(self, idx, route):
        super().__init__(daemon=True)
        self.idx, self.r, self.stop = idx, route, False

    def run(self):
        period = 1.0 / self.r["fps"]
        nxt = time.perf_counter()
        while not self.stop:
            nxt += period
            while not self.stop:
                d = nxt - time.perf_counter()
                if d <= 0:
                    break
                if d > 0.0015:
                    time.sleep(min(d - 0.001, 0.05))   # coarse wait, then spin the last ~1 ms
            if time.perf_counter() - nxt > period:
                nxt = time.perf_counter()   # fell behind: resync instead of bursting
            item = latest.get(self.idx)
            now = time.time()
            if item and now - item[1] < HOLD_S:
                try:
                    tx.sendto(item[0], (self.r["dst_ip"], PORT))
                    with lock:
                        tx_stats[self.idx].hit(now)
                        tx_stats[self.idx].frame = bytes(item[0][18:])
                except OSError:
                    with lock:
                        tx_stats[self.idx].errors += 1


follow_wake = threading.Event()   # set by every ArtPollReply: lets follow_loop react at once


def poll_interval():
    """Poll faster while any route follows a device, so a Wi-Fi <-> Ethernet switch is noticed within about a second."""
    return 1.0 if any(r.get("follow") and r.get("follow_key") for r in cfg["routes"]) else 3.0


def parse_reply(d, src):
    if len(d) < 207:
        return
    ip = ".".join(str(b) for b in d[10:14])
    if ip == "0.0.0.0":
        ip = src
    net, sub = d[18] & 0x7F, d[19] & 0x0F
    name = d[26:44].split(b"\0")[0].decode("latin-1")
    long = d[44:108].split(b"\0")[0].decode("latin-1")
    report = d[108:172].split(b"\0")[0].decode("latin-1").strip()           # NodeReport: free text from the maker
    st2 = d[212] if len(d) > 212 else 0                                      # Status2: bit1 DHCP, bit2 DHCP capable
    dhcp = bool(st2 & 0x02) if st2 & 0x04 else None
    mac = ":".join(f"{b:02x}" for b in d[201:207])
    bind = d[211] if len(d) > 211 else 0
    link, rssi, bars = "", None, None                    # link type and Wi-Fi level from the NodeReport text
    m = re.search(r"\b(WiFi|ETH|AP)\b", report)
    if m:
        link = m.group(1)
    elif "no link" in report:
        link = "none"
    m = re.search(r"(-?\d+)\s*dBm", report)
    if m:
        rssi = int(m.group(1))
    m = re.search(r"\b(\d)/4\b", report)
    if m:
        bars = int(m.group(1))
    now = time.time()
    with lock:
        for a in {ip, src}:
            sender_names[a] = name or long
        rs = reply_stats.setdefault(ip, {"count": 0, "last": 0.0, "gaps": deque(maxlen=20)})
        if rs["last"] and now - rs["last"] > 0.3:       # several replies to one poll (one per port) are not a gap
            rs["gaps"].append(now - rs["last"])
        rs["count"] += 1
        rs["last"] = now
        for k in range(min(d[173], 4)):
            pt = d[174 + k]
            if pt & 0x80:
                mode, u = "OUT", d[190 + k] & 0x0F
            elif pt & 0x40:
                mode, u = "IN", d[186 + k] & 0x0F
            else:
                continue
            devices[(ip, bind, k)] = {"ip": ip, "name": name, "bind": bind, "mode": mode, "mac": mac, "long": long, "report": report, "dhcp": dhcp,
                                      "link": link, "rssi": rssi, "bars": bars,
                                      "net": net, "sub": sub, "uni": u, "addr": (net << 8) | (sub << 4) | u,
                                      "last": now}
    follow_wake.set()


def local_ips():
    ips = set()
    try:
        for ai in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ips.add(ai[4][0])
    except OSError:
        pass
    try:
        t = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        t.connect(("8.8.8.8", 80))   # no traffic sent, just picks the default interface
        ips.add(t.getsockname()[0])
        t.close()
    except OSError:
        pass
    return sorted(i for i in ips if not i.startswith("127."))


_lip = [0.0, []]


WEB = {"srv": None}


def save_cfg():
    with open(CFG_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2, ensure_ascii=False)


def open_web_server(host, port):
    """First free port wins (the configured one, then 18080-18099). Returns (server, error)."""
    last = None
    for p in [port] + [x for x in range(18080, 18100) if x != port]:
        try:
            return ThreadingHTTPServer((host, p), Handler), None
        except OSError as e:
            print(f"Port {p} unavailable: {e}")
            last = e
    return None, last


def set_lan_access(on):
    """Switch the web interface between this PC only (127.0.0.1) and the whole network (0.0.0.0). Returns an error text."""
    global WEB_PORT
    host = "0.0.0.0" if on else "127.0.0.1"
    old, old_host = WEB["srv"], cfg.get("http_host", "127.0.0.1")
    if old is not None and old_host == host:
        return ""
    if old is not None:
        old.shutdown()
        old.server_close()
    srv, err = open_web_server(host, WEB_PORT)
    msg = ""
    if srv is None:                                   # could not rebind: bring the previous setting back
        msg = f"could not switch ({err})"
        host = old_host
        srv, err = open_web_server(host, WEB_PORT)
        if srv is None:
            return msg + "; web interface is down"
    WEB["srv"], WEB_PORT = srv, srv.server_address[1]
    cfg["http_host"] = host
    save_cfg()
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return msg


def web_info():
    return {"lan": cfg.get("http_host") == "0.0.0.0", "port": WEB_PORT,
            "urls": [f"http://{ip}:{WEB_PORT}" for ip in cached_local_ips()], "password": bool(cfg.get("web_password"))}


def cached_local_ips():
    if time.time() - _lip[0] > 30:
        _lip[1], _lip[0] = local_ips(), time.time()
    return _lip[1]


def scan_ifaces():
    if not cfg.get("scan", True):
        return []
    ign = set(cfg.get("ignore_ifaces", []))
    return [i for i in (cfg.get("scan_ifaces") or local_ips()) if i not in ign]


poll_socks = {}       # local ip -> socket with a fixed source port
poll_any = None       # unbound socket for unicast polls
poll_lock = threading.Lock()


def _poll_socket(ip=None):
    sk = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sk.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    if ip:
        sk.bind((ip, 0))
    sk.setblocking(False)
    return sk


def poll_reader():
    """Some nodes answer an ArtPoll to the sender's source port instead of 6454: read those replies too."""
    import select
    while True:
        with poll_lock:
            socks = list(poll_socks.values()) + ([poll_any] if poll_any else [])
        if not socks:
            time.sleep(0.5)
            continue
        try:
            ready, _, _ = select.select(socks, [], [], 0.5)
        except (OSError, ValueError):
            time.sleep(0.2)
            continue
        for sk in ready:
            try:
                data, addr = sk.recvfrom(2048)
            except OSError:
                continue
            if len(data) >= 12 and data[:8] == b"Art-Net\x00" and (data[8] | data[9] << 8) == 0x2100:
                parse_reply(data, addr[0])


def poll_loop():
    global poll_any
    threading.Thread(target=poll_reader, daemon=True).start()
    while True:
        if cfg.get("scan", True):
            want = set(scan_ifaces())
            with poll_lock:
                for ip in list(poll_socks):
                    if ip not in want:
                        poll_socks.pop(ip).close()
                for ip in want:
                    if ip not in poll_socks:
                        try:
                            poll_socks[ip] = _poll_socket(ip)
                        except OSError:
                            pass
                if poll_any is None:
                    try:
                        poll_any = _poll_socket()
                    except OSError:
                        pass
                socks, anysock = dict(poll_socks), poll_any
            for sk in socks.values():                       # broadcast poll on every interface
                try:
                    sk.sendto(POLL, ("255.255.255.255", PORT))
                except OSError:
                    pass
            with lock:
                known = {v["ip"] for v in devices.values()}
            for t in set(cfg.get("scan_targets", [])) | known:   # plus a direct poll to every node we already know
                try:
                    (anysock or tx).sendto(POLL, (t, PORT))
                except OSError:
                    pass
        time.sleep(poll_interval())


def ping_ok(ip):
    try:
        cmd = ["ping", "-n", "1", "-w", "900", ip] if os.name == "nt" else ["ping", "-c", "1", "-W", "1", ip]
        r = subprocess.run(cmd, capture_output=True, timeout=4, creationflags=0x08000000 if os.name == "nt" else 0)
        return b"ttl=" in r.stdout.lower()
    except Exception:
        return False


def ping_loop():
    """Nodes that announce themselves only now and then still count as online while they answer a ping."""
    while True:
        time.sleep(4)
        if not cfg.get("ping_check", True):
            continue
        now = time.time()
        with lock:
            newest = {}
            for v in devices.values():
                newest[v["ip"]] = max(newest.get(v["ip"], 0.0), v["last"])
        silent = [ip for ip, t in newest.items() if now - t > 6]
        if silent:
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                for ip, ok in zip(silent, ex.map(ping_ok, silent)):
                    if ok:
                        ping_seen[ip] = time.time()


def follow_once():
    """Routes bound to a device (by name or MAC) move to its new IP when it reappears elsewhere (Wi-Fi <-> Ethernet, DHCP)."""
    now = time.time()
    with lock:
        devs = [dict(v) for v in devices.values()]
    if not devs:
        return
    tmo = num(cfg.get("node_timeout_s", 15), 15, 3, 300)
    newest, by_ip = {}, {}
    for d in devs:
        newest[d["ip"]] = max(newest.get(d["ip"], 0.0), d["last"])
        by_ip.setdefault(d["ip"], []).append(d)
    age = {ip: now - t for ip, t in newest.items()}
    alive = {ip: a < tmo or (cfg.get("ping_check", True) and now - ping_seen.get(ip, 0) < tmo) for ip, a in age.items()}
    changed = False
    pi = poll_interval()
    for r in cfg["routes"]:
        mode, key = r.get("follow", ""), r.get("follow_key", "")
        if not mode or not key:
            continue
        match = (lambda d: d.get("mac") == key) if mode == "mac" else (lambda d: key in (d.get("name"), d.get("long")))
        cur = r["dst_ip"]
        cur_ok = any(match(d) for d in by_ip.get(cur, []))           # is the device still the one at this address?
        cands = sorted((age[ip], ip) for ip in by_ip if ip != cur and alive.get(ip) and any(match(d) for d in by_ip[ip]))
        if not cands:
            continue
        a, ip = cands[0]
        # Both addresses answer the same poll within milliseconds, so a real switch shows as: the old address missed
        # at least one poll while the new one just answered. Wait for that (about one poll interval), no more.
        if cur_ok and age.get(cur, 1e9) < a + pi + 0.8:
            continue
        if now - (r.get("follow_last") or {}).get("t", 0) < (5 if mode == "mac" else 30):   # no ping-pong between two connections
            continue
        r["follow_last"] = {"from": cur, "t": int(now)}
        r["dst_ip"] = ip                                              # the routing table shares this dict: effective at once
        changed = True
        print(f"Route '{r.get('name') or r.get('dst_name') or ''}' follows {key}: {cur} -> {ip}")
    if changed:
        save_cfg()


def follow_loop():
    while True:
        follow_wake.wait(0.5)
        follow_wake.clear()
        time.sleep(0.05)        # let the other ports' replies of the same poll arrive first
        try:
            follow_once()
        except Exception as e:
            print("follow error:", e)


def num(v, default, lo, hi):
    try:
        return max(lo, min(hi, float(v)))
    except (TypeError, ValueError):
        return default


def apply(new):
    global cfg, table
    routes = []
    for r in new.get("routes", cfg["routes"]):
        routes.append({
            "enabled": bool(r.get("enabled", True)),
            "src_ip": str(r["src_ip"]).strip() or "0.0.0.0",
            "src_universe": int(r["src_universe"]),
            "dst_ip": str(r["dst_ip"]).strip(),
            "dst_universe": int(r["dst_universe"]),
            "dst_name": str(r.get("dst_name", ""))[:40],
            "playback": bool(r.get("playback", True)),
            "src_device": str(r.get("src_device", "")).strip()[:45],
            "follow": r.get("follow") if r.get("follow") in ("name", "mac") else "",
            "follow_key": str(r.get("follow_key", ""))[:80],
            "follow_last": r.get("follow_last") if isinstance(r.get("follow_last"), dict) else {},
            "name": str(r.get("name", "")).strip()[:40],
            "cap": bool(r.get("cap", True)),
            "fps": max(0, min(200, int(r.get("fps", 0) or 0))),
        })
    lst = lambda k: [x.strip() for x in new.get(k, cfg.get(k, [])) if x.strip()]
    new_cfg = dict(cfg, routes=routes, listen=lst("listen"), scan=bool(new.get("scan", cfg.get("scan", True))),
                   scan_ifaces=lst("scan_ifaces"), scan_targets=lst("scan_targets"), ignore_ifaces=lst("ignore_ifaces"),
                   node_timeout_s=num(new.get("node_timeout_s", cfg.get("node_timeout_s", 15)), 15, 3, 300),
                   ping_check=bool(new.get("ping_check", cfg.get("ping_check", True))))
    new_table = {}
    for i, r in enumerate(routes):
        if r["enabled"]:
            new_table.setdefault((r["src_ip"], r["src_universe"]), []).append((i, r))
    ifaces = {r["src_ip"] for r in routes if r["enabled"]} | set(new_cfg["listen"])
    if new_cfg["scan"]:   # node replies come back unicast to <our iface IP>:6454
        ifaces |= set(new_cfg["scan_ifaces"] or local_ips()) - set(new_cfg["ignore_ifaces"])
    ifaces = sorted(ifaces)
    for p in pacers:
        p.stop = True
    for rc in receivers:
        rc.stop.set()
    for rc in receivers:
        rc.join(1.5)
        rc.sock.close()
    for p in pacers:
        p.join(1.0)
    receivers.clear(); pacers.clear(); latest.clear(); caps.clear()
    errors = []
    with lock:
        cfg = new_cfg
        table = new_table
        tx_stats.clear(); rx_stats.clear(); rx_src.clear()
        for i in range(len(routes)):
            tx_stats[i] = Stat()
    for i, r in enumerate(routes):
        if r["enabled"] and r["fps"] > 0:
            if r["cap"]:
                caps[i] = CapState(r["fps"])
                p = CapPacer(i, r)
            else:
                p = Pacer(i, r)
            p.start(); pacers.append(p)
    for ip in ifaces:
        try:
            rc = Receiver(ip); rc.start(); receivers.append(rc)
        except OSError as e:
            errors.append(f"{ip}: {e}")
    with open(CFG_PATH, "w", encoding="utf-8") as f:
        json.dump(new_cfg, f, indent=2, ensure_ascii=False)
    return errors


# ---------------------------------------------------------------- presets (snapshots) and playback
def load_presets():
    global presets
    try:
        with open(PRESET_PATH, encoding="utf-8") as f:
            presets = json.load(f)
    except (OSError, ValueError):
        presets = []


def save_presets():
    with open(PRESET_PATH, "w", encoding="utf-8") as f:
        json.dump(presets, f)


def preset_summaries():
    return [{"id": p["id"], "name": p["name"], "created": p.get("created", ""),
             "unis": sorted(int(u) for u in p["frames"])} for p in presets]


def build_artdmx(uni, ch, seq):
    if len(ch) % 2:
        ch += b"\0"
    n = len(ch)
    return (b"Art-Net\x00\x00\x50\x00\x0e" + bytes([seq, 0, uni & 0xFF, (uni >> 8) & 0x7F, n >> 8, n & 0xFF]) + ch)


class PresetPlayer(threading.Thread):
    """Repeats the stored frames at a fixed rate through the normal routes (same universe/IP/fps mapping as live)."""

    def __init__(self, preset, fps, override, blend_from=None, fade_ms=0):
        super().__init__(daemon=True)
        self.blend_from, self.fade_ms = blend_from or {}, fade_ms
        self.frames = {int(u): base64.b64decode(b) for u, b in preset["frames"].items()}
        self.period, self.stop = 1.0 / fps, False
        self.override, self.active = override, set()   # active = universes the preset is outputting right now

    def run(self):
        nxt, seq = time.perf_counter(), 0
        t_begin = nxt
        while not self.stop:
            nxt += self.period
            while not self.stop:
                d = nxt - time.perf_counter()
                if d <= 0:
                    break
                if d > 0.0015:
                    time.sleep(min(d - 0.001, 0.05))
            if time.perf_counter() - nxt > self.period:
                nxt = time.perf_counter()
            seq = seq % 255 + 1
            now = time.time()
            with lock:
                live = {u for (_, u), st in rx_stats.items() if now - st.last < cfg.get("failover_s", FAILOVER_S)}
            for uni, ch in self.frames.items():
                if not self.override and uni in live:      # backup mode: live signal present -> stay silent
                    self.active.discard(uni)
                    continue
                self.active.add(uni)
                el = (time.perf_counter() - t_begin) * 1000
                if uni in self.blend_from and el < self.fade_ms:      # fade in from what was on before
                    ch = lerp_frame(self.blend_from[uni], ch, el / self.fade_ms)
                last_out[uni], last_out_t[uni] = ch, now
                routes = playback_routes(uni)
                if routes:
                    dispatch(routes, build_artdmx(uni, ch, seq), "preset", uni)


def player_stop():
    t = player["thread"]
    if t:
        t.stop = True
        t.join(1.5)
    player.update(thread=None, id=None, name="", unis=[], kind="", pos=0, dur=0, loop=False, error="")
    override_unis.clear()


def player_start(pid, fps, override, fade_s=0):
    pr = next((p for p in presets if p["id"] == pid), None)
    if not pr:
        return "preset not found"
    player_stop()
    fps = max(1, min(60, int(fps)))
    src = fade_sources(sorted(int(u) for u in pr["frames"]), bool(override)) if fade_s > 0 else {}
    t = PresetPlayer(pr, fps, bool(override), src, int(fade_s * 1000))
    t.start()
    player.update(thread=t, id=pid, name=pr["name"], fps=fps, unis=sorted(t.frames), override=bool(override),
                  kind="preset", pos=0, dur=0, loop=False, error="")
    if override:
        override_unis.update(t.frames)
    return ""


def new_id():
    return f"{int(time.time() * 1000)}{random.randrange(100, 999)}"


def clean_preset(o):
    frames = {}
    for k, v in (o.get("frames") or {}).items():
        u, raw = int(k), base64.b64decode(v, validate=True)
        if not 0 <= u <= 32767 or not 2 <= len(raw) <= 512:
            raise ValueError("bad frame")
        frames[str(u)] = base64.b64encode(raw).decode()
    if not frames or len(frames) > 64:
        raise ValueError("preset has no valid universes")
    return {"id": new_id(), "name": str(o.get("name", "Imported")).strip()[:60] or "Imported",
            "created": time.strftime("%Y-%m-%d %H:%M"), "frames": frames}


def preset_action(req):
    act, pid = req.get("action"), req.get("id")
    err = ""
    if act == "create":
        name = str(req.get("name", "")).strip()[:60] or time.strftime("Snapshot %H:%M:%S")
        keys = [(k[0], int(k[1]), (k[2] if len(k) > 2 else "")) for k in req.get("keys", [])]
        now, frames = time.time(), {}
        with lock:
            if keys:
                cand = [((rx_src.get((i, u, w)) if w else rx_stats.get((i, u))), u) for i, u, w in keys]
            else:
                cand = [(st, k[1]) for k, st in sorted(rx_stats.items(), key=lambda kv: kv[1].last)]   # freshest wins
            for st, u in cand:
                if st is None or now - st.last > 3 or not st.frame:
                    continue
                frames[str(u)] = base64.b64encode(st.frame).decode()
        if not frames:
            return {"ok": False, "error": "no Art-Net signal to capture"}
        presets.append({"id": new_id(), "name": name, "created": time.strftime("%Y-%m-%d %H:%M"),
                        "frames": frames})
    elif act == "rename":
        for p in presets:
            if p["id"] == pid:
                p["name"] = str(req.get("name", "")).strip()[:60] or p["name"]
    elif act == "delete":
        if player["id"] == pid:
            player_stop()
        presets[:] = [p for p in presets if p["id"] != pid]
    elif act == "play":
        err = player_start(pid, req.get("fps", 30), req.get("override", True), num(req.get("transition", 0), 0, 0, 30))
    elif act == "stop":
        player_stop()
    elif act == "settings":
        try:
            cfg["failover_s"] = max(0.2, min(30.0, float(req.get("failover_s", 2))))
        except (TypeError, ValueError):
            pass
        with open(CFG_PATH, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2, ensure_ascii=False)
    elif act == "duplicate":
        src = next((p for p in presets if p["id"] == pid), None)
        if src:
            presets.append(dict(src, id=new_id(), name=(src["name"] + " copy")[:60], frames=dict(src["frames"]),
                                created=time.strftime("%Y-%m-%d %H:%M")))
    elif act == "import":
        data = req.get("data")
        items = data.get("presets", [data]) if isinstance(data, dict) else data
        if not isinstance(items, list) or len(presets) + len(items) > 200:
            return {"ok": False, "error": "invalid file or too many presets"}
        try:
            presets.extend(clean_preset(o) for o in items)
        except Exception as e:
            return {"ok": False, "error": f"import failed: {e}"}
    else:
        return {"ok": False, "error": "bad action"}
    save_presets()
    return {"ok": not err, "error": err, "presets": preset_summaries()}


# ---------------------------------------------------------------- recorder and show playback
REC_DIR = os.path.join(CFG_DIR, "recordings")
UPLOAD_DIR = os.path.join(REC_DIR, "music")
REC_INDEX = os.path.join(CFG_DIR, "artnet_recordings.json")
AUDIO_EXT = (".mp3", ".wav", ".wma", ".m4a", ".aac")
EV = struct.Struct("<IHH")          # time ms, universe, data length; followed by the DMX data
recordings = []                     # {id, name, created, duration_ms, unis, events, file, audio, audio_name, delay_ms}


def load_recordings():
    global recordings
    try:
        with open(REC_INDEX, encoding="utf-8") as f:
            recordings = json.load(f)
    except (OSError, ValueError):
        recordings = []
    for r in recordings:
        rec_layers(r)


def save_recordings():
    with open(REC_INDEX, "w", encoding="utf-8") as f:
        json.dump(recordings, f)


def audio_label(fn):
    return fn.split("_", 1)[1] if fn and "_" in fn else fn


def rec_summaries():
    out = []
    for r in recordings:
        size = 0
        for l in rec_layers(r):
            try:
                size += os.path.getsize(os.path.join(REC_DIR, l["file"]))
            except OSError:
                pass
        out.append({"id": r["id"], "name": r["name"], "created": r.get("created", ""), "dur": r["duration_ms"],
                    "unis": r.get("unis", []), "events": r.get("events", 0), "bytes": size,
                    "audio_name": audio_label(r.get("audio", "")), "delay_ms": r.get("delay_ms", 0),
                    "loop": bool(r.get("loop", False)), "fade_s": r.get("fade_s", 1.0),
                    "layers": [{"id": l["id"], "name": l["name"], "lo": l["lo"] + 1, "hi": l["hi"], "unis": l["unis"],
                                "events": l["events"], "enabled": l.get("enabled", True)} for l in rec_layers(r)]})
    return out


class Audio:
    """Plays a music file through the Windows MCI interface (no extra packages; mp3 and wav).

    MCI devices belong to the thread that opened them, so every MCI command runs on one dedicated worker
    thread; other threads (recorder, show player, web requests) just send it requests."""
    ALIAS = "artnetmusic"

    def __init__(self):
        self.q = queue.Queue()
        self.th = None
        self.th_lock = threading.Lock()
        self.is_open = False            # only touched by the worker thread

    def _cmd(self, c):
        import ctypes
        buf = ctypes.create_unicode_buffer(128)
        err = ctypes.windll.winmm.mciSendStringW(c, buf, 127, 0)
        return err, buf.value

    def _loop(self):
        while True:
            fn, args, box, ev = self.q.get()
            try:
                box.append(fn(*args))
            except Exception as e:
                box.append(f"audio error: {e}" if fn == self._do_start else None)
            ev.set()

    def _call(self, fn, *args):
        with self.th_lock:
            if self.th is None:
                self.th = threading.Thread(target=self._loop, daemon=True)
                self.th.start()
        box, ev = [], threading.Event()
        self.q.put((fn, args, box, ev))
        ev.wait(10)
        return box[0] if box else None

    def _do_stop(self):
        if self.is_open:
            self._cmd(f"stop {self.ALIAS}")
            self._cmd(f"close {self.ALIAS}")
            self.is_open = False

    def _do_start(self, path):
        self._do_stop()
        ext = os.path.splitext(path)[1].lower()
        typ = " type mpegvideo" if ext == ".mp3" else " type waveaudio" if ext == ".wav" else ""
        err, _ = self._cmd(f'open "{path}"{typ} alias {self.ALIAS}')
        if err:
            return f"cannot open the music file (MCI error {err})"
        self.is_open = True
        self._cmd(f"set {self.ALIAS} time format milliseconds")
        err, _ = self._cmd(f"play {self.ALIAS}")
        if err:
            self._do_stop()
            return f"cannot play the music file (MCI error {err})"
        return ""

    def _do_position(self):
        if not self.is_open:
            return None
        err, v = self._cmd(f"status {self.ALIAS} position")
        return int(v) if not err and v.strip().isdigit() else None

    def start(self, path):
        if os.name != "nt":
            return "music playback works on Windows only"
        return self._call(self._do_start, path) or ""

    def position(self):
        return self._call(self._do_position) if os.name == "nt" else None

    def stop(self):
        if os.name == "nt":
            self._call(self._do_stop)


audio = Audio()


class Recorder:
    """Writes every change of the selected universes, with its time, into a gzip file.
    Armed mode: waits for the first change (compared with the levels at the moment of arming) and starts there."""

    def __init__(self):
        self.lock = threading.Lock()
        self.active, self.armed = False, False      # active = armed or recording
        self.f, self.keys, self.last, self.base = None, set(), {}, {}
        self.t0, self.events, self.name, self.audio, self.rid = 0.0, 0, "", "", ""
        self.audio_path, self.audio_lat = "", 0
        self.lo, self.hi = 0, 512                   # recorded channels: lo..hi-1 (0-based); the rest of the frame is not kept
        self.ov, self.ov_last = None, 0             # overdub: the recording the new layer is added to
        self.ov_t0, self.ov_fps, self.ov_events = 0.0, 30, None

    def mask(self, fr):
        if self.lo <= 0 and self.hi >= 512:
            return fr
        return bytes(self.lo) + fr[self.lo:self.hi]

    def _ov_ms(self):
        """Position in the show (an overdub is stamped with the playing show's own clock)."""
        if not self.ov or not self.ov_t0:
            return None
        now = time.perf_counter()
        if player["id"] == self.ov["id"]:
            return max(0, int(player["pos"] + (now - player.get("pos_t", now)) * 1000))
        return max(0, int((now - self.ov_t0) * 1000))       # the show is not up yet (or has just ended)

    def ov_launch(self):
        """Start the show the layer is recorded to (at once, or when the first change in the layer's channels arrives)."""
        with self.lock:
            ov, fps, events = self.ov, self.ov_fps, self.ov_events
            if not self.active or not ov:
                return ""
        err = show_start(ov, fps, True, False, 0, 0, events)
        if err:
            print("Overdub:", err)
            self.discard()
            return err
        threading.Thread(target=self._watch, args=(player["thread"], self.rid), daemon=True).start()
        return ""

    def overlay(self, frames):
        """While a layer is recorded, the live device is shown on top of the playing show."""
        now, out = time.time(), dict(frames)
        with lock:
            live = [(k, rx_src.get(k) if k[2] else rx_stats.get((k[0], k[1]))) for k in self.keys]
        for k, st in live:
            if not st or not st.frame or now - st.last > 1.0:
                continue
            b, l = out.get(k[1], b""), st.frame
            n = max(len(b), len(l))
            b, l = b.ljust(n, b"\0"), l.ljust(n, b"\0")
            out[k[1]] = b[:self.lo] + l[self.lo:self.hi] + b[self.hi:]
        return out

    def discard(self):
        with self.lock:
            if not self.active:
                return
            self.active = self.armed = False
            self.ov = None
            self.f.close()
        try:
            os.remove(os.path.join(REC_DIR, f"rec_{self.rid}.gz"))
        except OSError:
            pass

    def _watch(self, thread, rid):
        thread.join()                              # the show reached its end: the layer is finished with it
        time.sleep(0.2)
        if self.active and self.rid == rid and self.ov:
            finish_recording()

    def start(self, name, keys, audio_file, play_audio, wait=False, lo=1, hi=512, overdub=None, fps=30):
        if self.active:
            return "already recording"
        events = None
        if overdub:
            audio_file, play_audio = "", False
            try:
                events = rec_events(overdub)       # read now, so the show starts without a delay
            except Exception as e:
                return f"cannot read the recording: {e}"
        elif player["id"]:
            return "stop the playback first"
        self.lo = max(1, min(512, int(lo))) - 1
        self.hi = max(self.lo + 1, min(512, int(hi)))
        keys = {(k[0], int(k[1]), (k[2] if len(k) > 2 else "")) for k in keys}
        if not keys:
            return "no universes to record"
        apath = os.path.join(UPLOAD_DIR, os.path.basename(audio_file)) if audio_file else ""
        if apath and not os.path.exists(apath):
            return "music file not found"
        os.makedirs(REC_DIR, exist_ok=True)
        rid = new_id()
        fpath = os.path.join(REC_DIR, f"rec_{rid}.gz")
        f = gzip.open(fpath, "wb", compresslevel=3)
        if play_audio and apath and not wait:
            err = audio.start(apath)
            if err:
                f.close()
                os.remove(fpath)
                return err
        base, now = {}, time.time()
        if wait:                                   # levels right now = "nothing has changed yet"
            with lock:
                for k in keys:
                    st = rx_src.get(k) if k[2] else rx_stats.get((k[0], k[1]))
                    if st and st.frame and now - st.last < 3:
                        base[k[1]] = self.mask(st.frame)
        with self.lock:
            self.f, self.keys, self.last, self.events, self.base = f, keys, {}, 0, base
            self.name = name or time.strftime("Show %H:%M")
            self.audio, self.rid = os.path.basename(audio_file) if audio_file else "", rid
            self.audio_path = apath if (wait and play_audio and apath) else ""
            self.audio_lat = 0
            self.ov, self.ov_last, self.ov_events, self.ov_fps = overdub, 0, events, fps
            self.ov_t0 = 0.0 if wait else time.perf_counter()
            self.t0 = time.perf_counter()
            self.armed, self.active = wait, True
        return ""

    def _write(self, t, uni, frame):
        self.last[uni] = frame
        self.f.write(EV.pack(t, uni, len(frame)) + frame)
        self.events += 1

    def _audio_thread(self):
        err = audio.start(self.audio_path)
        self.audio_lat = 0 if err else int((time.perf_counter() - self.t0) * 1000)   # music begins this late

    def feed(self, iface, uni, frame, src=""):
        with self.lock:
            if not self.active or ((iface, uni, "") not in self.keys and (iface, uni, src) not in self.keys):
                return
            frame = self.mask(frame)
            if self.armed:
                if self.base.get(uni) == frame:
                    return                         # same as before arming: not started yet
                self.armed = False                 # first change: the show starts now
                self.t0 = time.perf_counter()
                if self.ov:
                    self.ov_t0 = self.t0
                    threading.Thread(target=self.ov_launch, daemon=True).start()
                for u, fr in self.base.items():    # other universes keep the levels they had
                    if u != uni:
                        self._write(0, u, fr)
                if self.audio_path:
                    threading.Thread(target=self._audio_thread, daemon=True).start()
            elif self.last.get(uni) == frame:
                return
            if self.ov:
                t = self._ov_ms()
                if t is None:
                    return
                t = self.ov_last = max(t, self.ov_last)
            else:
                t = int((time.perf_counter() - self.t0) * 1000)
            if t > 3600 * 1000:        # one hour is plenty
                return
            self._write(t, uni, frame)

    def cancel(self):
        """Disarm without saving anything. Returns False when a recording is already running."""
        with self.lock:
            if not self.active or not self.armed:
                return False
            self.active = self.armed = False
            self.ov = None
            self.f.close()
        try:
            os.remove(os.path.join(REC_DIR, f"rec_{self.rid}.gz"))
        except OSError:
            pass
        return True

    def stop(self):
        if self.cancel():
            return None                            # still waiting for the first change: nothing to save
        with self.lock:
            if not self.active:
                return None
            self.active = False
            dur = max(self.ov_last, self._ov_ms() or 0) if self.ov else int((time.perf_counter() - self.t0) * 1000)
            self.f.close()
            meta = {"id": self.rid, "name": self.name, "created": time.strftime("%Y-%m-%d %H:%M"),
                    "duration_ms": dur, "unis": sorted(self.last), "events": self.events,
                    "file": f"rec_{self.rid}.gz", "audio": self.audio, "delay_ms": self.audio_lat}
            meta.update(lo=self.lo, hi=self.hi)
            if self.ov:
                meta["overdub"] = self.ov["id"]
                self.ov = None
        audio.stop()
        return meta

    def status(self):
        with self.lock:
            run = self.active and not self.armed
            el = (self._ov_ms() or 0) if self.ov else int((time.perf_counter() - self.t0) * 1000)
            return {"active": self.active, "armed": self.armed, "events": self.events, "unis": sorted(self.last),
                    "name": self.name, "elapsed": el if run else 0,
                    "overdub": self.ov["name"] if self.ov else "", "lo": self.lo + 1, "hi": self.hi}


recorder = Recorder()


def write_events(path, ev):
    with gzip.open(path, "wb", compresslevel=3) as f:
        for t, u, fr in ev:
            f.write(EV.pack(t, u, len(fr)) + fr)


def merge_layer(base_ev, lay_ev, lo, hi):
    """Lay a new recording over an existing one: only channels lo..hi-1 come from the layer, the rest stays as it was."""
    out, cb, cl, last = [], {}, {}, {}
    i = j = 0
    while i < len(base_ev) or j < len(lay_ev):
        if j >= len(lay_ev) or (i < len(base_ev) and base_ev[i][0] <= lay_ev[j][0]):
            t, u, fr = base_ev[i]
            i += 1
            cb[u] = fr
        else:
            t, u, fr = lay_ev[j]
            j += 1
            cl[u] = fr
        b, l = cb.get(u, b""), cl.get(u)
        if l is None:
            m = b                                   # the layer has not spoken on this universe yet
        else:
            n = max(len(b), len(l))
            b, l = b.ljust(n, b"\0"), l.ljust(n, b"\0")
            m = b[:lo] + l[lo:hi] + b[hi:]
        if last.get(u) != m:
            last[u] = m
            out.append((t, u, m))
    return out


def rec_layers(r):
    """A recording is a stack of layers; each layer owns a range of channels. Older recordings become one full layer."""
    if not isinstance(r.get("layers"), list):
        r.pop("prev", None)
        r["layers"] = [{"id": r["id"], "name": "Layer 1", "file": r["file"], "lo": 0, "hi": 512, "unis": r.get("unis", []),
                        "events": r.get("events", 0), "duration_ms": r.get("duration_ms", 0), "enabled": True}]
    return r["layers"]


def rec_refresh(r):
    ls = rec_layers(r)
    r["unis"] = sorted({u for l in ls for u in l["unis"]})
    r["events"] = sum(l["events"] for l in ls)
    r["duration_ms"] = max([l["duration_ms"] for l in ls] or [0])
    r["file"] = ls[0]["file"]


def rec_events(r):
    """The events a show plays: every layer that is switched on, laid over the ones before it."""
    merged = []
    for l in rec_layers(r):
        if l.get("enabled", True):
            merged = merge_layer(merged, load_events(os.path.join(REC_DIR, l["file"])), l["lo"], l["hi"])
    return merged


def apply_layer(meta):
    """A finished overdub becomes another layer of its recording."""
    tmp = os.path.join(REC_DIR, meta["file"])
    r = next((x for x in recordings if x["id"] == meta["overdub"]), None)
    if not r or not meta["events"]:
        try:
            os.remove(tmp)
        except OSError:
            pass
        return "the recording was deleted" if not r else "nothing was recorded"
    rec_layers(r).append({"id": meta["id"], "name": meta["name"], "file": meta["file"], "lo": meta["lo"], "hi": meta["hi"],
                          "unis": meta["unis"], "events": meta["events"], "duration_ms": meta["duration_ms"], "enabled": True})
    rec_refresh(r)
    save_recordings()
    return ""


def finish_recording():
    meta = recorder.stop()
    audio.stop()                      # always silence the music, whatever the recorder state was
    if meta and meta.get("overdub"):
        player_stop()
        err = apply_layer(meta)
        if err:
            print("Overdub:", err)
        return None
    if meta:
        meta["layers"] = [{"id": meta["id"], "name": "Layer 1", "file": meta["file"], "lo": meta.pop("lo"), "hi": meta.pop("hi"),
                           "unis": meta["unis"], "events": meta["events"], "duration_ms": meta["duration_ms"], "enabled": True}]
        recordings.append(meta)
        save_recordings()
    return meta


def lerp_frame(a, b, k):
    """Per-channel blend: k=0 gives a, k=1 gives b (channels beyond a's length come from b)."""
    if a == b or k >= 1:
        return b
    out = bytearray(b)
    for i, (x, y) in enumerate(zip(a, b)):
        out[i] = int(x + (y - x) * k + 0.5)
    return bytes(out)


last_out, last_out_t = {}, {}       # universe -> last levels a preset/recording sent (what to fade from when switching)


def fade_sources(unis, override):
    """Levels to fade from: what playback was just sending, otherwise (in replace mode) the live input."""
    now, out = time.time(), {}
    with lock:
        for u in unis:
            if u in last_out and now - last_out_t.get(u, 0) < 3.0:
                out[u] = last_out[u]
            elif override:
                best = None
                for (_, uu), st in rx_stats.items():
                    if uu == u and st.frame and now - st.last < 2.0 and (best is None or st.last > best.last):
                        best = st
                if best:
                    out[u] = best.frame
    return out


def emit(obj, frames, seq):
    """Send the current frame of every universe through the routes (skipped where live input wins in backup mode)."""
    now = time.time()
    with lock:
        live = {u for (_, u), st in rx_stats.items() if now - st.last < cfg.get("failover_s", FAILOVER_S)}
    for uni, ch in frames.items():
        if not obj.override and uni in live:
            obj.active.discard(uni)
            continue
        obj.active.add(uni)
        last_out[uni], last_out_t[uni] = ch, now
        routes = playback_routes(uni)
        if routes:
            dispatch(routes, build_artdmx(uni, ch, seq), "preset", uni)


def load_events(path):
    with gzip.open(path, "rb") as f:
        data = f.read()
    ev, pos = [], 0
    while pos + EV.size <= len(data):
        t, u, n = EV.unpack_from(data, pos)
        pos += EV.size
        ev.append((t, u, data[pos:pos + n]))
        pos += n
    return ev


class ShowPlayer(threading.Thread):
    """Plays a recording in time with its music. With music, the music position is the master clock."""

    def __init__(self, rec, events, fps, override, loop, audio_path, fade_ms=0, start_from=None, start_fade_ms=0):
        super().__init__(daemon=True)
        self.events, self.dur, self.delay = events, rec["duration_ms"], int(rec.get("delay_ms", 0))
        self.period, self.stop, self.override, self.loop = 1.0 / fps, False, override, loop
        self.audio_path, self.active, self.fade_ms = audio_path, set(), fade_ms
        self.start_from, self.start_fade_ms, self.t_begin = start_from or {}, start_fade_ms, 0.0

    def run(self):
        self.t_begin = time.perf_counter()
        try:
            prev = None
            while not self.stop:
                end = self.one_pass(prev)
                if not self.loop:
                    break
                prev = end if self.fade_ms > 0 else None      # loop: blend from the final levels into the next pass
        finally:
            audio.stop()
            if player["thread"] is self:       # finished by itself (not stopped from outside)
                player.update(thread=None, id=None, name="", unis=[], kind="", pos=0, dur=0, loop=False)
                override_unis.clear()

    def one_pass(self, blend_from=None):
        ev, idx, cur, seq = self.events, 0, {}, 0
        t0 = time.perf_counter()
        nxt = t0
        a_start, a_on, a_ok, base, a0, lastpos = max(0, self.delay), False, False, 0.0, 0.0, 0
        while not self.stop:
            nxt += self.period
            while not self.stop:
                d = nxt - time.perf_counter()
                if d <= 0:
                    break
                if d > 0.0015:
                    time.sleep(min(d - 0.001, 0.05))
            if time.perf_counter() - nxt > self.period:
                nxt = time.perf_counter()
            pm = (time.perf_counter() - t0) * 1000
            if self.audio_path and not a_on and pm >= a_start:
                err = audio.start(self.audio_path)
                a_on, a_ok, a0, lastpos = True, not err, time.perf_counter(), 0
                if err:
                    player["error"] = err
            t = pm + base
            if a_on and a_ok:
                pos = audio.position()
                if pos is None:
                    pos = (time.perf_counter() - a0) * 1000
                if pos + 300 < lastpos:        # the track has ended: carry on with the system clock
                    a_ok = False
                else:
                    lastpos = pos
                    t = pos + self.delay
                    base = t - pm
            while idx < len(ev) and ev[idx][0] <= t:
                cur[ev[idx][1]] = ev[idx][2]
                idx += 1
            player["pos"], player["pos_t"] = max(0, int(t)), time.perf_counter()
            seq = seq % 255 + 1
            frames = cur
            if blend_from and t < self.fade_ms:            # smooth restart: fade from the previous pass's end state
                k = max(0.0, t) / self.fade_ms
                frames = {}
                for u in set(cur) | set(blend_from):
                    target = cur.get(u, blend_from.get(u))
                    frames[u] = lerp_frame(blend_from[u], target, k) if u in blend_from else target
            if self.start_from:                              # switching: fade in from what was on before
                el = (time.perf_counter() - self.t_begin) * 1000
                if el < self.start_fade_ms:
                    k = el / self.start_fade_ms
                    frames = {u: lerp_frame(self.start_from[u], frames.get(u, self.start_from[u]), k) if u in self.start_from else frames[u]
                              for u in set(frames) | set(self.start_from)}
                else:
                    self.start_from = {}
            if recorder.ov and recorder.active:
                frames = recorder.overlay(frames)
            emit(self, frames, seq)
            if t >= self.dur and idx >= len(ev) and not self.start_from:    # a short show still finishes its fade-in
                return dict(cur)
        return None


def show_start(rec, fps, override, loop, fade_ms=0, trans_ms=0, events=None):
    try:
        if events is None:
            events = rec_events(rec)
    except Exception as e:
        return f"cannot read the recording: {e}"
    player_stop()
    apath = os.path.join(UPLOAD_DIR, rec["audio"]) if rec.get("audio") else ""
    if apath and not os.path.exists(apath):
        apath = ""
    fps = max(1, min(60, int(fps)))
    unis = sorted({u for _, u, _ in events})
    start_from = fade_sources(unis, bool(override)) if trans_ms > 0 else {}
    t = ShowPlayer(rec, events, fps, bool(override), bool(loop), apath, int(fade_ms), start_from, int(trans_ms))
    player.update(thread=t, id=rec["id"], name=rec["name"], fps=fps, unis=unis, override=bool(override),
                  kind="recording", pos=0, pos_t=time.perf_counter(), dur=rec["duration_ms"], loop=bool(loop), error="")
    if override:
        override_unis.update(unis)
    t.start()
    return ""


def drop_audio(fn):
    if fn and not any(r.get("audio") == fn for r in recordings):
        try:
            os.remove(os.path.join(UPLOAD_DIR, os.path.basename(fn)))
        except OSError:
            pass


def rec_export(rec, with_music):
    """Bundle a recording (and optionally its music) into one zip; returns (file object, size)."""
    apath = os.path.join(UPLOAD_DIR, rec.get("audio", "")) if rec.get("audio") else ""
    has_music = bool(with_music and apath and os.path.exists(apath))
    import io
    layers = rec_layers(rec)
    flat = io.BytesIO()                                   # events.gz = the finished show, for readers that know no layers
    with gzip.GzipFile(fileobj=flat, mode="wb", compresslevel=3) as g:
        for t, u, fr in rec_events(rec):
            g.write(EV.pack(t, u, len(fr)) + fr)
    tmp = tempfile.TemporaryFile()
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_STORED) as z:
        z.writestr("manifest.json", json.dumps({
            "format": "artnet-router-recording", "version": 2, "name": rec["name"], "created": rec.get("created", ""),
            "duration_ms": rec["duration_ms"], "delay_ms": rec.get("delay_ms", 0),
            "loop": bool(rec.get("loop", False)), "fade_s": rec.get("fade_s", 1.0),
            "audio_name": audio_label(rec["audio"]) if has_music else "",
            "layers": [{"name": l["name"], "lo": l["lo"], "hi": l["hi"], "enabled": l.get("enabled", True),
                        "duration_ms": l["duration_ms"], "file": f"layers/{i}.gz"} for i, l in enumerate(layers)]}))
        z.writestr("events.gz", flat.getvalue())
        for i, l in enumerate(layers):
            z.write(os.path.join(REC_DIR, l["file"]), f"layers/{i}.gz")
        if has_music:
            z.write(apath, "music/" + audio_label(rec["audio"]))
    size = tmp.tell()
    tmp.seek(0)
    return tmp, size


def scan_events(path):
    """Check an event stream; returns (universes, number of events, last time). Never trusts the file."""
    unis, events, last_t, total, buf = set(), 0, 0, 0, b""
    with gzip.open(path, "rb") as g:
        while True:
            chunk = g.read(1 << 20)
            if not chunk:
                break
            total += len(chunk)
            if total > 800 * 1024 * 1024:
                raise ValueError("recording too large")
            buf, pos = buf + chunk, 0
            while pos + EV.size <= len(buf):
                t, u, n = EV.unpack_from(buf, pos)
                if n > 512 or u > 32767:
                    raise ValueError("corrupt recording data")
                if pos + EV.size + n > len(buf):
                    break
                unis.add(u)
                events += 1
                last_t = max(last_t, t)
                pos += EV.size + n
            buf = buf[pos:]
    if buf:
        raise ValueError("corrupt recording data (truncated)")
    return unis, events, last_t


def rec_import(zpath):
    """Add a recording from an export zip. Returns (error, meta). Members are never extracted by their own names."""
    if len(recordings) >= 200:
        return "too many recordings", None
    try:
        z = zipfile.ZipFile(zpath)
    except zipfile.BadZipFile:
        return "not a valid export file", None
    rid = new_id()
    fpath = os.path.join(REC_DIR, f"rec_{rid}.gz")
    apath, extra = "", []
    try:
        with z:
            names = set(z.namelist())
            if "manifest.json" not in names or "events.gz" not in names:
                return "not a recording export (manifest or events missing)", None
            if z.getinfo("manifest.json").file_size > (1 << 20) or z.getinfo("events.gz").file_size > 400 * 1024 * 1024:
                return "file too large", None
            man = json.loads(z.read("manifest.json"))
            if not isinstance(man, dict) or man.get("format") != "artnet-router-recording":
                return "not an Art-Net Router recording", None
            os.makedirs(REC_DIR, exist_ok=True)
            with z.open("events.gz") as src, open(fpath, "wb") as dst:
                shutil.copyfileobj(src, dst)
            unis, events, last_t = scan_events(fpath)       # validate the event stream, never trust the file
            layers = []
            for i, lm in enumerate((man.get("layers") or [])[:32]):
                nm = f"layers/{i}.gz"
                if not isinstance(lm, dict) or nm not in names or z.getinfo(nm).file_size > 400 * 1024 * 1024:
                    continue
                lid = new_id()
                lp = os.path.join(REC_DIR, f"rec_{lid}.gz")
                extra.append(lp)
                with z.open(nm) as src, open(lp, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                lu, le, lt = scan_events(lp)
                try:
                    lo = max(0, min(511, int(lm.get("lo", 0))))
                    hi = max(lo + 1, min(512, int(lm.get("hi", 512))))
                    ld = max(lt, int(lm.get("duration_ms", lt)))
                except (TypeError, ValueError):
                    lo, hi, ld = 0, 512, lt
                layers.append({"id": lid, "name": str(lm.get("name", f"Layer {i + 1}")).strip()[:60] or f"Layer {i + 1}",
                               "file": f"rec_{lid}.gz", "lo": lo, "hi": hi, "unis": sorted(lu), "events": le,
                               "duration_ms": ld, "enabled": bool(lm.get("enabled", True))})
            audio_fn = ""
            music = [n for n in names if n.startswith("music/") and not n.endswith("/")]
            if music and os.path.splitext(music[0])[1].lower() in AUDIO_EXT:
                if z.getinfo(music[0]).file_size > 300 * 1024 * 1024:
                    raise ValueError("music file too large")
                safe = re.sub(r"[^\w.\- ]", "_", os.path.basename(music[0]))[:80]
                os.makedirs(UPLOAD_DIR, exist_ok=True)
                audio_fn = f"{new_id()}_{safe}"
                apath = os.path.join(UPLOAD_DIR, audio_fn)
                with z.open(music[0]) as src, open(apath, "wb") as dst:
                    shutil.copyfileobj(src, dst)
        try:
            delay = max(-600000, min(600000, int(man.get("delay_ms", 0))))
            dur = max(int(man.get("duration_ms", 0)), last_t)
        except (TypeError, ValueError):
            delay, dur = 0, last_t
        try:
            fade_s = max(0.0, min(30.0, float(man.get("fade_s", 1.0))))
        except (TypeError, ValueError):
            fade_s = 1.0
        meta = {"id": rid, "name": str(man.get("name", "Imported")).strip()[:60] or "Imported",
                "loop": bool(man.get("loop", False)), "fade_s": fade_s,
                "created": str(man.get("created", ""))[:20] or time.strftime("%Y-%m-%d %H:%M"),
                "duration_ms": dur, "unis": sorted(unis), "events": events, "file": f"rec_{rid}.gz",
                "audio": audio_fn, "delay_ms": delay}
        if layers:                                           # keep the layers; the flattened copy is not needed
            os.remove(fpath)
            if not any(l["enabled"] for l in layers):
                layers[0]["enabled"] = True
            meta["layers"] = layers
        else:
            meta["layers"] = [{"id": rid, "name": "Layer 1", "file": f"rec_{rid}.gz", "lo": 0, "hi": 512, "unis": sorted(unis),
                               "events": events, "duration_ms": dur, "enabled": True}]
        rec_refresh(meta)
        meta["duration_ms"] = max(meta["duration_ms"], dur)
        recordings.append(meta)
        save_recordings()
        return "", meta
    except Exception as e:
        for f in [fpath, apath] + extra:
            if f and os.path.exists(f):
                os.remove(f)
        return f"import failed: {e}", None


def rec_action(req):
    act, rid = req.get("action"), req.get("id")
    r = next((x for x in recordings if x["id"] == rid), None)
    err = ""
    if act == "start":
        keys = req.get("keys") or []
        if not keys:
            now = time.time()
            with lock:
                keys = [[k[0], k[1]] for k, st in rx_stats.items() if now - st.last < 3]
        base = None
        if req.get("overdub"):
            base = next((x for x in recordings if x["id"] == req.get("overdub")), None)
        lo, hi = int(num(req.get("ch_from", 1), 1, 1, 512)), int(num(req.get("ch_to", 512), 512, 1, 512))
        lname = str(req.get("name", "")).strip()[:60]
        if req.get("overdub") and not base:
            err = "recording not found"
        elif hi < lo:
            err = "channel range: the first channel must not be above the last"
        else:
            if base and not recorder.active and player["id"]:
                player_stop()
            err = recorder.start(lname or (f"Layer {len(rec_layers(base)) + 1}" if base else ""), keys,
                                 str(req.get("audio", "")), bool(req.get("play_audio", False)),
                                 bool(req.get("wait", False)), lo, hi, base, int(num(req.get("fps", 30), 30, 1, 60)))
        if base and not err and not recorder.armed:
            err = recorder.ov_launch()
    elif act == "cancel":
        recorder.cancel()
    elif act == "stop":
        finish_recording()
    elif act == "play":
        if recorder.active:
            err = "stop recording first"
        elif not r:
            err = "recording not found"
        else:
            try:
                fade = int(max(0.0, min(30.0, float(r.get("fade_s", 1.0)))) * 1000)
            except (TypeError, ValueError):
                fade = 1000
            err = show_start(r, req.get("fps", 30), req.get("override", True), bool(r.get("loop", False)), fade,
                             int(num(req.get("transition", 0), 0, 0, 30) * 1000))
    elif act == "stop_play":
        player_stop()
    elif r is None:
        err = "recording not found"
    elif act in ("layer_toggle", "layer_delete", "layer_rename"):
        ls = rec_layers(r)
        l = next((x for x in ls if x["id"] == req.get("layer")), None)
        if not l:
            err = "layer not found"
        elif recorder.active and recorder.ov and recorder.ov["id"] == rid:
            err = "stop recording first"
        elif act == "layer_rename":
            l["name"] = str(req.get("name", "")).strip()[:60] or l["name"]
        elif act == "layer_toggle":
            on = bool(req.get("enabled"))
            if not on and sum(1 for x in ls if x.get("enabled", True) and x is not l) == 0:
                err = "at least one layer must stay on"
            else:
                l["enabled"] = on
        elif len(ls) < 2:
            err = "this is the only layer: delete the whole recording instead"
        else:
            ls.remove(l)
            try:
                os.remove(os.path.join(REC_DIR, l["file"]))
            except OSError:
                pass
            if not any(x.get("enabled", True) for x in ls):
                ls[0]["enabled"] = True
        if not err:
            rec_refresh(r)
    elif act == "rename":
        r["name"] = str(req.get("name", "")).strip()[:60] or r["name"]
    elif act == "delete":
        if player["id"] == rid:
            player_stop()
        for fn in [l["file"] for l in rec_layers(r)] + [r["file"]]:
            try:
                os.remove(os.path.join(REC_DIR, fn))
            except OSError:
                pass
        recordings.remove(r)
        drop_audio(r.get("audio", ""))
    elif act == "set_audio":
        fn = os.path.basename(str(req.get("audio", "")))
        if not os.path.exists(os.path.join(UPLOAD_DIR, fn)):
            err = "music file not found"
        else:
            old, r["audio"] = r.get("audio", ""), fn
            drop_audio(old)
    elif act == "remove_audio":
        old, r["audio"] = r.get("audio", ""), ""
        drop_audio(old)
    elif act == "set_loop":
        r["loop"] = bool(req.get("loop"))
        t = player["thread"]
        if t and player["id"] == rid:              # applies immediately to a show that is playing right now
            t.loop = r["loop"]
            player["loop"] = r["loop"]
    elif act == "set_fade":
        try:
            r["fade_s"] = max(0.0, min(30.0, float(req.get("fade_s", 1.0))))
        except (TypeError, ValueError):
            pass
        t = player["thread"]
        if t and player["id"] == rid:
            t.fade_ms = int(r["fade_s"] * 1000)
    elif act == "set_delay":
        try:
            r["delay_ms"] = max(-600000, min(600000, int(req.get("delay_ms", 0))))
        except (TypeError, ValueError):
            pass
    else:
        err = "bad action"
    save_recordings()
    return {"ok": not err, "error": err, "recordings": rec_summaries()}


def state(errors=None):
    now = time.time()
    rs, rsum = recorder.status(), rec_summaries()
    with lock:
        snd = {}
        for (ifc, u, src), ss in rx_src.items():
            if now - ss.last > RX_HIDE_S:
                continue
            snd.setdefault((ifc, u), []).append({"src": src, "name": sender_names.get(src, ""), "fps": ss.fps(now), "count": ss.count,
                                                "ch": ss.preview, "age": round(now - ss.last, 1)})
        rx = [{"iface": k[0], "uni": k[1], "src": s.src, "name": sender_names.get(s.src, ""), "fps": s.fps(now), "count": s.count,
               "age": round(now - s.last, 1), "ch": s.preview,
               "senders": sorted(snd.get(k, []), key=lambda d: d["src"])} for k, s in sorted(rx_stats.items())
              if now - s.last <= RX_HIDE_S]
        txl = []
        for i, r in enumerate(cfg["routes"]):
            s = tx_stats.get(i)
            si = (rx_src.get((r["src_ip"], r["src_universe"], r["src_device"])) if r.get("src_device")
                  else rx_stats.get((r["src_ip"], r["src_universe"])))
            txl.append({"out": s.fps(now) if s else 0, "count": s.count if s else 0,
                        "errors": s.errors if s else 0, "in": si.fps(now) if si else 0})
        tmo = num(cfg.get("node_timeout_s", 15), 15, 3, 300)
        newest = {}
        for v in devices.values():
            newest[v["ip"]] = max(newest.get(v["ip"], 0.0), v["last"])
        devs = []
        for k, v in sorted(devices.items(), key=lambda kv: (tuple(int(x) for x in kv[0][0].split(".")), kv[0][1], kv[0][2])):
            age = now - newest[v["ip"]]                    # a node is as fresh as its freshest port
            via = "poll" if age < tmo else ("ping" if cfg.get("ping_check", True) and now - ping_seen.get(v["ip"], 0) < tmo else "")
            gaps = reply_stats.get(v["ip"], {}).get("gaps") or []
            d = dict(v, age=round(age, 1), online=bool(via), via=via,
                     every=round(sum(gaps) / len(gaps), 1) if gaps else 0)
            d.pop("last")
            d["port"] = k[2]
            devs.append(d)
        groups = {}
        for d in devs:                                   # one node that switched Wi-Fi <-> Ethernet keeps its MAC
            if d.get("mac") and d["mac"] != "00:00:00:00:00:00":
                groups.setdefault((d["mac"], d["bind"], d["port"]), []).append(d)
        rank = {"ETH": 2, "WiFi": 1}
        for g in groups.values():
            if len(g) < 2:
                continue
            best = min(g, key=lambda x: (x["age"] >= 6, -rank.get(x["link"], 0) if x["age"] < 6 else x["age"], x["age"]))
            for x in g:
                x["dup"] = x is not best
        ifs = sorted({"0.0.0.0", "127.0.0.1"} | set(cached_local_ips()) | {rc.iface for rc in receivers}
                     | {r["src_ip"] for r in cfg["routes"]},
                     key=lambda ip: [int(x) if x.isdigit() else 0 for x in ip.split(".")])
        pt = player["thread"]
        active = sorted(list(pt.active)) if pt else []
        pl = ({"id": player["id"], "name": player["name"], "fps": player["fps"], "unis": player["unis"],
               "override": player["override"], "active": active,
               "covers": list(player["unis"]) if player["override"] else active,
               "kind": player["kind"], "pos": player["pos"], "dur": player["dur"], "loop": player["loop"],
               "error": player["error"]} if player["id"] else None)
        return {"cfg": cfg, "rx": rx, "tx": txl, "devices": devs, "ifaces": ifs,
                "player": pl, "presets": preset_summaries(),
                "recorder": rs, "recordings": rsum, "audio_ok": os.name == "nt", "web": web_info(),
                "listening": [rc.iface for rc in receivers], "errors": errors or []}


# ---------------------------------------------------------------- virtual IPs (Windows, PowerShell)
IP_RE = re.compile(r"^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$")


UTF8_PRE = "[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false); $OutputEncoding = [Console]::OutputEncoding; "


def ps(cmd, timeout=30):
    r = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", UTF8_PRE + cmd],
                       capture_output=True, encoding="utf-8", errors="replace", timeout=timeout,
                       creationflags=0x08000000 if os.name == "nt" else 0)   # no console window
    r.stdout = (r.stdout or "").lstrip("\ufeff")
    return r


def list_addrs():
    """-> (list of {alias, ip, prefix}, error text)"""
    if os.name != "nt":
        return [], "Only available on Windows."
    try:
        r = ps("Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.IPAddress -notlike '127.*' } | "
               "Select-Object InterfaceAlias,IPAddress,PrefixLength | ConvertTo-Json -Compress")
        data = json.loads(r.stdout) if r.stdout.strip() else []
        if isinstance(data, dict):
            data = [data]
        return [{"alias": d["InterfaceAlias"], "ip": d["IPAddress"], "prefix": d["PrefixLength"]} for d in data], ""
    except Exception as e:
        return [], f"Could not read adapters: {e}"


ADMIN_LOG = os.path.join(os.environ.get("TEMP") or os.path.expanduser("~"), "artnet_router_admin.log")


def run_admin(inner, timeout=180):
    """Run a PowerShell snippet elevated (Windows shows the UAC prompt). Returns (ok, log text)."""
    try:
        os.remove(ADMIN_LOG)
    except OSError:
        pass
    body = ("$log = Join-Path $env:TEMP 'artnet_router_admin.log'; "
            "try { & { " + inner + " } *>&1 | Out-File -FilePath $log -Encoding utf8 } "
            "catch { $_ | Out-String | Out-File -FilePath $log -Encoding utf8 -Append; exit 1 }")
    enc = base64.b64encode(body.encode("utf-16-le")).decode()
    outer = ("$p = Start-Process powershell -Verb RunAs -Wait -PassThru -WindowStyle Hidden "
             f"-ArgumentList '-NoProfile','-ExecutionPolicy','Bypass','-EncodedCommand','{enc}'; exit $p.ExitCode")
    r = ps(outer, timeout=timeout)
    try:
        with open(ADMIN_LOG, encoding="utf-8-sig", errors="replace") as f:
            text = f.read().strip()
    except OSError:
        text = ""
    return r.returncode == 0, (text or (r.stderr or r.stdout or "").strip())[-1500:]


def net_action(req):
    addrs, err = list_addrs()
    if err:
        return {"ok": False, "error": err}
    act, alias, ip = req.get("action"), req.get("alias"), str(req.get("ip", "")).strip()
    m = IP_RE.match(ip)
    if alias not in {a["alias"] for a in addrs}:
        return {"ok": False, "error": "unknown adapter"}
    if not m or any(int(x) > 255 for x in m.groups()):
        return {"ok": False, "error": "invalid IP address"}
    vips = [v for v in cfg.get("virtual_ips", [])]
    ign = list(cfg.get("ignore_ifaces", []))
    a = alias.replace("'", "''")
    if act == "add":
        prefix = int(req.get("prefix", 8))
        if not 1 <= prefix <= 30:
            return {"ok": False, "error": "prefix must be 1-30"}
        if ip in {x["ip"] for x in addrs}:
            return {"ok": False, "error": "this IP already exists on this PC"}
        ok, msg = run_admin(f"$ErrorActionPreference='Stop'; New-NetIPAddress -InterfaceAlias '{a}' "
                            f"-IPAddress '{ip}' -PrefixLength {prefix} -SkipAsSource $true | Out-Null")
    elif act == "remove":
        if ip not in {v["ip"] for v in vips}:
            return {"ok": False, "error": "only addresses added here can be removed"}
        ok, msg = run_admin(f"$ErrorActionPreference='Stop'; Remove-NetIPAddress -InterfaceAlias '{a}' "
                            f"-IPAddress '{ip}' -Confirm:$false")
    else:
        return {"ok": False, "error": "bad action"}
    now, _ = list_addrs()                      # verify by reading back, more reliable than exit codes
    present = ip in {x["ip"] for x in now}
    if present != (act == "add"):
        return {"ok": False, "error": msg or "cancelled or refused (administrator permission needed)"}
    vips = [v for v in vips if v["ip"] != ip] + ([{"alias": alias, "ip": ip}] if act == "add" else [])
    ign = [x for x in ign if x != ip] + ([ip] if act == "add" else [])
    cfg["virtual_ips"] = vips
    apply(dict(cfg, ignore_ifaces=ign))        # router never listens on added addresses
    return {"ok": True, "cfg": cfg}


NAME_RE = re.compile(r"^\w[\w .\-]{0,29}$")
GALLERY = ("$ErrorActionPreference='Stop'; Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass -Force; [Net.ServicePointManager]::SecurityProtocol=[Net.SecurityProtocolType]::Tls12; "
           "if(-not (Get-Module -ListAvailable -Name LoopbackAdapter)){ "
           "Install-PackageProvider -Name NuGet -MinimumVersion 2.8.5.201 -Force | Out-Null; "
           "Install-Module -Name LoopbackAdapter -Scope AllUsers -Force -Confirm:$false }; "
           "Import-Module LoopbackAdapter; ")


def adapter_names():
    try:
        r = ps("Get-NetAdapter -IncludeHidden | Select-Object -ExpandProperty Name")
        return [x.strip() for x in r.stdout.splitlines() if x.strip()]
    except Exception:
        return []


def unique_name(base, used):
    """'ArtNet-Loop' -> 'ArtNet-Loop 2', 'ArtNet-Loop 3', ... when the name is taken."""
    used = {u.lower() for u in used}
    name, i = base, 2
    while name.lower() in used:
        suffix = f" {i}"
        name, i = base[:30 - len(suffix)] + suffix, i + 1
    return name


def adapter_action(req):
    """Create / remove a Microsoft loopback adapter (uses the PowerShell Gallery module 'LoopbackAdapter')."""
    if os.name != "nt":
        return {"ok": False, "error": "Only available on Windows."}
    act, name = req.get("action"), str(req.get("name", "")).strip()
    if not NAME_RE.match(name):
        return {"ok": False, "error": "name: letters, digits, space, - . _ only (max 30)"}
    addrs, err = list_addrs()
    if err:
        return {"ok": False, "error": err}
    vads, vips = list(cfg.get("virtual_adapters", [])), list(cfg.get("virtual_ips", []))
    ign = list(cfg.get("ignore_ifaces", []))
    if act == "create":
        ip, m = str(req.get("ip", "")).strip(), None
        m = IP_RE.match(ip)
        prefix = int(req.get("prefix", 24))
        if not m or any(int(x) > 255 for x in m.groups()) or not 1 <= prefix <= 30:
            return {"ok": False, "error": "invalid IP or prefix"}
        if ip in {a["ip"] for a in addrs}:
            return {"ok": False, "error": "this IP is already in use"}
        name = unique_name(name, {a["alias"] for a in addrs} | set(adapter_names()))
        ok, msg = run_admin(GALLERY + f"New-LoopbackAdapter -Name '{name}' -Force | Out-Null; "
                            "Start-Sleep -Seconds 3; "
                            f"Set-NetIPInterface -InterfaceAlias '{name}' -Dhcp Disabled; "
                            f"New-NetIPAddress -InterfaceAlias '{name}' -IPAddress '{ip}' -PrefixLength {prefix} | Out-Null",
                            timeout=420)
        now, _ = list_addrs()
        if not any(a["alias"] == name and a["ip"] == ip for a in now):
            return {"ok": False, "error": (msg or "adapter was not created (cancelled, no internet, or no administrator rights)")
                    + "  [log: " + ADMIN_LOG + "]"}
        vads.append({"name": name, "ip": ip}); ign.append(ip)
    elif act == "remove":
        mine = [v for v in vads if v["name"] == name]
        if not mine:
            return {"ok": False, "error": "only adapters created here can be removed"}
        ok, msg = run_admin(GALLERY + f"Remove-LoopbackAdapter -Name '{name}' -Force", timeout=420)
        now, _ = list_addrs()
        if any(a["alias"] == name for a in now):
            return {"ok": False, "error": msg or "adapter was not removed"}
        gone = {v["ip"] for v in mine}
        vads = [v for v in vads if v["name"] != name]
        vips = [v for v in vips if v["alias"] != name]
        ign = [x for x in ign if x not in gone]
    else:
        return {"ok": False, "error": "bad action"}
    cfg["virtual_adapters"], cfg["virtual_ips"] = vads, vips
    apply(dict(cfg, ignore_ifaces=ign))
    return {"ok": True, "cfg": cfg, "name": name}


VIEWER = r"""<!doctype html><html lang=en><head><meta charset=utf-8><link rel=icon href=/favicon.ico type=image/x-icon>
<meta name=viewport content="width=device-width,initial-scale=1"><title>DMX viewer</title>
<style>
:root{--bg:#e9edf1;--fg:#151a20;--panel:#fafbfc;--line:#c3cbd3;--sig:#c98400;--dim:#6b7783;--bad:#c0392b}
@media(prefers-color-scheme:dark){:root{--bg:#14181d;--fg:#e6eaee;--panel:#1c2229;--line:#303a44;--sig:#f0b232;--dim:#8a97a3;--bad:#e5645a}}
*{box-sizing:border-box}
body{font:14px/1.4 system-ui,sans-serif;background:var(--bg);color:var(--fg);margin:0;padding:12px}
header{display:flex;gap:14px;align-items:center;flex-wrap:wrap;margin-bottom:10px}
h1{font-size:16px;margin:0}.u{color:var(--dim);font-size:13px}
.d{display:inline-block;width:10px;height:10px;border-radius:50%;border:2px solid var(--dim);vertical-align:middle}
.d.on{background:var(--sig);border-color:var(--sig)}.d.err{background:var(--bad);border-color:var(--bad)}
label{display:inline-flex;align-items:center;gap:6px;color:var(--dim);font-size:13px}
select,input,button{font:inherit;color:var(--fg);background:var(--panel);border:1px solid var(--line);border-radius:4px;padding:4px 7px}
button{cursor:pointer;font-weight:600}
#grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(var(--cs,52px),1fr));gap:4px}
.c{position:relative;isolation:isolate;aspect-ratio:1;border:1px solid var(--line);border-radius:4px;background:var(--panel);overflow:hidden;cursor:pointer;user-select:none}
.c .f{position:absolute;left:0;right:0;bottom:0;height:0;background:var(--sig);opacity:.55}
.c .n{position:absolute;top:2px;left:3px;font-size:10px;color:var(--dim);z-index:1}
.c .v{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-weight:650;font-size:calc(var(--cs,52px)*.3);font-variant-numeric:tabular-nums}
.c.z .v{color:var(--dim);font-weight:400}.c.sel{outline:2px solid var(--fg);outline-offset:-2px}.c.off{opacity:.25}
#gp{position:sticky;bottom:0;z-index:20;background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:8px 10px;margin-top:10px;display:none}
canvas{width:100%;height:170px;display:block}#lg{font-size:13px;display:flex;gap:16px;flex-wrap:wrap;margin-top:4px}
.chip{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px;vertical-align:middle}
</style></head><body>
<header><h1 id=ttl>DMX</h1><span><i class=d id=dot></i> <span id=st class=u></span></span>
<label>Universe <select id=us></select></label>
<label>Values <select id=fm><option value=dec>0-255<option value=pct>%<option value=hex>hex</select></label>
<label>Size <input id=sz type=range min=30 max=100 value=52></label>
<label id=rtl>Refresh <select id=rt><option value=200>5 Hz<option value=100 selected>10 Hz<option value=50>20 Hz</select></label>
<button id=snb onclick="snap()">Snapshot this universe</button><span id=msg class=u></span></header>
<div id=grid></div>
<div id=gp><div style="display:flex;gap:12px;align-items:center;flex-wrap:wrap">
<b>Graph</b><label>Window <select id=wn><option value=10>10 s<option value=30 selected>30 s<option value=60>60 s<option value=120>120 s</select></label>
<span class=u>click a channel; Ctrl/Shift+click adds more (up to 6)</span>
<button onclick="sel=[];mark();draw()" style="margin-left:auto">Close</button></div>
<canvas id=cv></canvas><div id=lg></div></div>
<script>
const $=id=>document.getElementById(id);
const UF=()=>{try{return localStorage.getItem('artnetUF')||'flat0'}catch(e){return 'flat0'}};
const fmtU=n=>{n=+n;const f=UF();return f=='nsu'?((n>>8)&127)+':'+((n>>4)&15)+':'+(n&15):f=='flat1'?String(n+1):String(n)};
const fmtUs=a=>a.map(fmtU).join(', ');
const parseU=t=>{t=String(t).trim();const m=t.match(/^(\d+)\s*[:.\/-]\s*(\d+)\s*[:.\/-]\s*(\d+)$/);
 if(m){const a=+m[1],b=+m[2],c=+m[3];return(a>127||b>15||c>15)?NaN:(a<<8)|(b<<4)|c}
 if(!/^\d+$/.test(t))return NaN;const v=+t-(UF()=='flat1'?1:0);return(v<0||v>32767)?NaN:v};
const Q=new URLSearchParams(location.search);
let iface=Q.get('iface')||'',uni=+Q.get('uni')||0,SRC=Q.get('src')||'';
const PID=Q.get('preset');let PN='',OUT=Q.get('out'),OL=null;
const COL=['#f0b232','#4aa3ff','#e5645a','#5bd68a','#c77dff','#ffd166'];
let hist=[],sel=[],prev=new Array(512).fill(-1),cur=new Array(512).fill(0),n=512,fmt='dec',win=30,rate=100,usSig='';
const grid=$('grid'),cells=[];
for(let i=0;i<512;i++){const c=document.createElement('div');c.className='c z';c.dataset.i=i;c.innerHTML='<i class=f></i><span class=n>'+(i+1)+'</span><b class=v>0</b>';grid.appendChild(c);cells.push({c,f:c.children[0],v:c.children[2]})}
const fv=v=>fmt=='pct'?Math.round(v/2.55)+'%':fmt=='hex'?v.toString(16).toUpperCase().padStart(2,'0'):v;
grid.onclick=e=>{const c=e.target.closest('.c');if(!c||PID)return;const i=+c.dataset.i;
 if(e.ctrlKey||e.shiftKey||e.metaKey){const k=sel.indexOf(i);if(k>=0)sel.splice(k,1);else if(sel.length<6)sel.push(i)}
 else sel=(sel.length==1&&sel[0]==i)?[]:[i];
 mark();draw()};
function mark(){cells.forEach((x,i)=>x.c.classList.toggle('sel',sel.includes(i)))}
$('fm').onchange=e=>{fmt=e.target.value;prev.fill(-1);paint()};
$('wn').onchange=e=>{win=+e.target.value;draw()};
$('rt').onchange=e=>{rate=+e.target.value};
$('sz').oninput=e=>document.documentElement.style.setProperty('--cs',e.target.value+'px');
function paint(){for(let i=0;i<512;i++){const v=i<n?cur[i]:0;if(v===prev[i])continue;prev[i]=v;const x=cells[i];x.f.style.height=(v/255*100)+'%';x.v.textContent=fv(v);x.c.classList.toggle('z',v==0);x.c.classList.toggle('off',i>=n)}}
function status(ok,t){$('dot').className='d '+(ok?'on':'err');$('st').textContent=t}
function title(){if(OUT!==null){$('ttl').textContent='Output \u2192 '+(OL?OL.label+' \u00b7 '+OL.dst+' \u00b7 universe '+fmtU(OL.uni):'route '+(+OUT+1));document.title='Output '+(OL?OL.label:OUT);return}if(PID){$('ttl').textContent='Preset "'+PN+'" \u00b7 universe '+fmtU(uni);document.title='Preset '+PN+' u'+fmtU(uni);return}$('ttl').textContent='Universe '+fmtU(uni)+' \u00b7 '+iface+(SRC?' \u00b7 from '+SRC:'');document.title='DMX u'+fmtU(uni)+' '+iface}
async function tick(){
 try{const r=await(await fetch((OUT!==null?'/api/dmx?route='+encodeURIComponent(OUT):'/api/dmx?iface='+encodeURIComponent(iface)+'&uni='+uni+(SRC?'&src='+encodeURIComponent(SRC):'')))).json();
  if(OUT!==null&&r.label){OL=r;title()}
  if(r.error){status(false,'no signal')}
  else{n=r.ch.length;cur=r.ch;paint();hist.push({t:performance.now(),v:Uint8Array.from(r.ch.concat(new Array(Math.max(0,512-r.ch.length)).fill(0)))});
   const lim=performance.now()-125000;while(hist.length&&hist[0].t<lim)hist.shift();
   status(r.age<2,(r.age<2?r.fps+' packets/s':'no signal for '+r.age+' s')+(OUT!==null?' \u00b7 to ':' \u00b7 from ')+r.src+' \u00b7 '+n+' channels')}
 }catch(e){status(false,'no connection')}
 draw();setTimeout(tick,rate)}
function draw(){
 const gp=$('gp');if(!sel.length){gp.style.display='none';return}gp.style.display='block';
 const cv=$('cv'),dpr=window.devicePixelRatio||1,W=cv.clientWidth,H=cv.clientHeight;
 if(cv.width!==Math.round(W*dpr)){cv.width=Math.round(W*dpr);cv.height=Math.round(H*dpr)}
 const g=cv.getContext('2d');g.setTransform(dpr,0,0,dpr,0,0);g.clearRect(0,0,W,H);
 const cs=getComputedStyle(document.body),line=cs.getPropertyValue('--line').trim(),dim=cs.getPropertyValue('--dim').trim();
 g.font='11px system-ui';g.lineWidth=1;const L=30,T=6,B=4,ph=H-T-B,Y=v=>T+ph-ph*v/255;
 [0,64,128,192,255].forEach(v=>{g.strokeStyle=line;g.beginPath();g.moveTo(L,Y(v));g.lineTo(W,Y(v));g.stroke();g.fillStyle=dim;g.fillText(v,0,Y(v)+4)});
 const t1=performance.now(),t0=t1-win*1000,pw=W-L;let lg='';
 sel.forEach((ch,k)=>{const col=COL[k%COL.length];g.strokeStyle=col;g.lineWidth=2;g.beginPath();let first=true,mn=255,mx=0,now=0;
  for(const h of hist){if(h.t<t0)continue;const v=h.v[ch],x=L+(h.t-t0)/(t1-t0)*pw;mn=Math.min(mn,v);mx=Math.max(mx,v);now=v;if(first){g.moveTo(x,Y(v));first=false}else g.lineTo(x,Y(v))}
  g.stroke();lg+='<span><i class=chip style="background:'+col+'"></i>Ch '+(ch+1)+': now '+fv(now)+' \u00b7 min '+fv(first?0:mn)+' \u00b7 max '+fv(first?0:mx)+'</span>'});
 $('lg').innerHTML=lg}
async function loadUnis(){
 try{const s=await(await fetch('/api/state')).json();
  if(OUT!==null){const rs=s.cfg.routes,sg=rs.map((r,i)=>(r.name||'')+r.dst_ip+r.dst_universe).join('|')+UF();
   if(sg!==usSig){usSig=sg;$('us').innerHTML=rs.map((r,i)=>'<option value="'+i+'" '+(i==OUT?'selected':'')+'>'+(r.name||'Route '+(i+1))+' \u2192 '+r.dst_ip+' u'+fmtU(r.dst_universe)+'</option>').join('')}
   setTimeout(loadUnis,3000);return}
  const list=s.rx.map(x=>x.iface+'|'+x.uni);const me=iface+'|'+uni;if(!list.includes(me))list.push(me);
  const sig=list.join(',')+UF();if(sig!==usSig){usSig=sig;$('us').innerHTML=list.map(v=>{const[a,b]=v.split('|');return '<option value="'+v+'" '+(v==me?'selected':'')+'>'+a+'  u'+fmtU(+b)+'</option>'}).join('')}}catch(e){}
 setTimeout(loadUnis,3000)}
$('us').onchange=e=>{if(OUT!==null){OUT=e.target.value;hist=[];prev.fill(-1);history.replaceState(null,'','?out='+OUT);OL=null;title();return}if(PID){uni=+e.target.value;prev.fill(-1);history.replaceState(null,'','?preset='+encodeURIComponent(PID)+'&uni='+uni);loadPreset();return}const[a,b]=e.target.value.split('|');iface=a;uni=+b;SRC='';hist=[];prev.fill(-1);history.replaceState(null,'','?iface='+encodeURIComponent(a)+'&uni='+b);title()};
async function snap(){const nm=prompt('Preset name','Snapshot u'+uni+' '+new Date().toLocaleTimeString());if(nm===null)return;
 const r=await(await fetch('/api/preset',{method:'POST',body:JSON.stringify({action:'create',name:nm,keys:[[iface,uni]]})})).json();
 $('msg').textContent=r.ok?'Saved as preset.':'Failed: '+(r.error||'');setTimeout(()=>$('msg').textContent='',4000)}
async function loadPreset(){
 try{const r=await(await fetch('/api/presetframe?id='+encodeURIComponent(PID)+'&uni='+uni)).json();
  if(r.error){status(false,r.error);return}
  PN=r.name;uni=r.uni;n=r.ch.length;cur=r.ch;paint();
  $('us').innerHTML=r.unis.map(u=>'<option value="'+u+'" '+(u==uni?'selected':'')+'>u'+fmtU(u)+'</option>').join('');
  status(true,'stored snapshot \u00b7 '+n+' channels'+(r.created?' \u00b7 saved '+r.created:''));title()
 }catch(e){status(false,'no connection')}}
if(OUT!==null)$('snb').style.display='none';
if(PID){$('rtl').style.display='none';$('snb').style.display='none';title();loadPreset()}else{title();tick();loadUnis()}
</script></body></html>"""

RECORDER_PAGE = r"""<!doctype html><html lang=en><head><meta charset=utf-8><link rel=icon href=/favicon.ico type=image/x-icon>
<meta name=viewport content="width=device-width,initial-scale=1"><title>Art-Net recorder</title>
<style>
:root{--bg:#e9edf1;--fg:#151a20;--panel:#fafbfc;--line:#c3cbd3;--sig:#c98400;--dim:#6b7783;--bad:#c0392b}
@media(prefers-color-scheme:dark){:root{--bg:#14181d;--fg:#e6eaee;--panel:#1c2229;--line:#303a44;--sig:#f0b232;--dim:#8a97a3;--bad:#e5645a}}
*{box-sizing:border-box}
body{font:15px/1.4 system-ui,sans-serif;background:var(--bg);color:var(--fg);margin:0;padding:14px;max-width:780px;margin-inline:auto}
h1{font-size:18px;margin:4px 0 8px}a{color:var(--fg)}
.p{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:12px 14px;margin:10px 0}
.p h2{font-size:15px;margin:0 0 6px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.u{color:var(--dim);font-size:13px}.bad{color:var(--bad)}
.d{display:inline-block;width:10px;height:10px;border-radius:50%;border:2px solid var(--dim);flex:none}
.d.on{background:var(--sig);border-color:var(--sig)}.d.err{background:var(--bad);border-color:var(--bad)}
label{display:inline-flex;flex-direction:column;margin:8px 12px 0 0;font-size:13px;color:var(--dim)}
label.ck{flex-direction:row;align-items:center;gap:6px}
input,select{font:inherit;color:var(--fg);background:var(--bg);border:1px solid var(--line);border-radius:4px;padding:5px 7px}
input[type=number]{width:84px}input[type=checkbox]{width:auto}
button,a.s{font:inherit;font-size:13px;font-weight:600;padding:3px 10px;border:1px solid var(--line);border-radius:5px;background:transparent;color:var(--fg);cursor:pointer;text-decoration:none}
button.pri{background:var(--sig);color:#14181d;border:0;padding:8px 18px;font-size:15px}
button.rec{background:var(--bad);color:#fff;border:0;padding:8px 18px;font-size:15px}
.bs{margin-left:auto;display:flex;gap:6px;flex-wrap:wrap}
.pr{padding:10px 0;border-top:1px solid var(--line)}.pr:first-of-type{border-top:0}
.pr .t{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.pr .t b{font-size:15px}
.pr .m{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-top:6px;font-size:13px}
.ly{display:flex;align-items:center;gap:10px;flex-wrap:wrap;font-size:13px;padding:3px 0 3px 12px;border-left:2px solid var(--line);margin-top:4px}.ly b{font-weight:600}
.row{display:flex;align-items:center;gap:10px;padding:4px 0;font-size:13px}
.bar{height:6px;background:var(--line);border-radius:3px;margin-top:6px;overflow:hidden}.bar i{display:block;height:100%;width:0;background:var(--sig)}
</style></head><body>
<h1>Recorder</h1><div class=u><a href="/">&larr; Back to router</a> &middot; <a href="/play">Play</a> &middot; <a href="/presets">Presets</a></div>
<div id=ban class=p style="display:none;border-color:var(--sig)"><h2><i class="d on"></i><span id=banH>Recording playing: </span><span id=banN></span>
<span class=bs><button onclick="plStop()">&#9632; Stop</button></span></h2><div class=u id=banU></div><div class=bar><i id=barf></i></div></div>

<div class=p><h2>Record a show</h2>
<div class=u>Records the incoming Art-Net (only changes, compressed) from the moment you press Record until you press Stop.</div>
<div id=live style="margin:6px 0"></div>
<div style="margin:6px 0"><span class=u>Music (optional): </span><b id=mn>none</b>
<input type=file id=mf accept=".mp3,.wav,.wma,.m4a,.aac" style="display:none" onchange="pickMusic(this)"> <button onclick="$('mf').click()">Choose file…</button></div>
<label class=ck><input type=checkbox id=wt checked> Wait for the first change, then start (use this when another program starts the show)</label><br>
<label class=ck><input type=checkbox id=pa checked> Play the music from here while recording (Windows)</label>
<div class=u>If the music is played by another program instead, untick this: the file is then only attached for playback, and you can fix the timing with “Music delay”.</div>
<label>Name<input id=nm style="width:260px" placeholder="Show"></label><br>
<label>Channels <input id=chlo type=number min=1 max=512 value=1 style="width:70px"> to <input id=chhi type=number min=1 max=512 value=512 style="width:70px"></label>
<div class=u>Only these channels are recorded, in every ticked universe (1 to 512 = the whole universe). With &ldquo;Add layer&rdquo; on a recording below, the show plays with its music while you record another device on other channels; each layer is kept separately, so it can be switched off or deleted later. With &ldquo;Wait for the first change&rdquo; ticked, the show and the layer start together when a channel in the range first changes. Name = the name of the layer.</div>
<div id=recui style="margin-top:10px"><button class=rec onclick="startRec()">&#9679; Record</button></div></div>

<div class=p><h2>Playback settings</h2>
<label>Mode<select id=pm onchange="saveS()"><option value=1>Recording replaces live input</option><option value=0>Live input first, recording only as backup</option></select></label>
<label>Refresh fps<input id=pf type=number min=1 max=60 value=30 onchange="saveS()"></label>
<label>Backup delay, s<input id=fo type=number min=0.2 max=30 step=0.5 value=2 onchange="pcall({action:'settings',failover_s:+this.value})"></label>
<div class=u style="margin-top:8px">Loop and crossfade are set separately for each recording, in the list below.</div></div>

<div class=p><h2>Recordings<span class=bs><span class=u id=impm></span><input type=file id=imp accept=".zip" style="display:none" onchange="impRec(this)"><button onclick="$('imp').click()">Import file</button></span></h2><div id=pl></div>
<input type=file id=af accept=".mp3,.wav,.wma,.m4a,.aac" style="display:none" onchange="attachF(this)"></div>
<script>
const $=id=>document.getElementById(id);
const UF=()=>{try{return localStorage.getItem('artnetUF')||'flat0'}catch(e){return 'flat0'}};
const fmtU=n=>{n=+n;const f=UF();return f=='nsu'?((n>>8)&127)+':'+((n>>4)&15)+':'+(n&15):f=='flat1'?String(n+1):String(n)};
const fmtUs=a=>a.map(fmtU).join(', ');
const parseU=t=>{t=String(t).trim();const m=t.match(/^(\d+)\s*[:.\/-]\s*(\d+)\s*[:.\/-]\s*(\d+)$/);
 if(m){const a=+m[1],b=+m[2],c=+m[3];return(a>127||b>15||c>15)?NaN:(a<<8)|(b<<4)|c}
 if(!/^\d+$/.test(t))return NaN;const v=+t-(UF()=='flat1'?1:0);return(v<0||v>32767)?NaN:v};
const esc=t=>String(t).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const mmss=ms=>{ms=Math.max(0,Math.round(ms/1000));return Math.floor(ms/60)+':'+String(ms%60).padStart(2,'0')};
let recs=[],player=null,rec=null,liveSig='',rSig='',chk={},music=null,audioOk=true,recUi='idle';
const SK='artnetPlay';
let chkS={};
const TR=()=>{try{const v=JSON.parse(localStorage.getItem('artnetPlay')||'{}');return 'trans' in v?Math.max(0,+v.trans||0):2}catch(e){return 2}};
try{const sv=JSON.parse(localStorage.getItem(SK)||'{}');if(sv.fps)$('pf').value=sv.fps;if('override' in sv)$('pm').value=sv.override?'1':'0'}catch(e){}
function saveS(){try{let v={};try{v=JSON.parse(localStorage.getItem(SK)||'{}')}catch(e){}v.fps=+$('pf').value||30;v.override=$('pm').value=='1';localStorage.setItem(SK,JSON.stringify(v))}catch(e){}}
async function post(u,b){const r=await(await fetch(u,{method:'POST',body:JSON.stringify(b)})).json();if(!r.ok)alert(r.error);return r}
const rcall=b=>post('/api/rec',b),pcall=b=>post('/api/preset',b);
async function upload(file){const r=await(await fetch('/api/upload?name='+encodeURIComponent(file.name),{method:'POST',body:file})).json();if(!r.ok)alert(r.error);return r}
const bt=p=>p.override?'replacing live input on universes '+fmtUs(p.unis):(p.covers.length?'live input missing \u2192 playing universes '+fmtUs(p.covers):'standby: live input present, recording takes over if it disappears');
function updBan(p){const b=$('ban');b.style.display=p?'':'none';if(!p)return;
 $('banH').textContent=p.kind=='recording'?'Recording playing: ':'Preset playing: ';$('banN').textContent=p.name;
 $('banU').textContent=bt(p)+' \u00b7 '+p.fps+' fps'+(p.kind=='recording'?' \u00b7 '+mmss(p.pos)+' / '+mmss(p.dur)+(p.loop?' \u00b7 loop':''):'')+(p.error?' \u00b7 '+p.error:'');
 $('barf').style.width=(p.kind=='recording'&&p.dur?Math.min(100,p.pos/p.dur*100):0)+'%'}
const plStop=()=>rcall({action:'stop_play'});
const find=id=>recs.find(x=>x.id==id);
async function pickMusic(inp){const f=inp.files[0];if(!f)return;$('mn').textContent='uploading\u2026';const r=await upload(f);inp.value='';music=r.ok?r:null;$('mn').textContent=r.ok?r.name:'none'}
function startRec(ov){
 const lo=+$('chlo').value||1,hi=+$('chhi').value||512;if(lo<1||hi>512||lo>hi){alert('Channels: from 1 to 512, the first not above the last');return}
 const keys=[...document.querySelectorAll('#live input:checked')].map(c=>{const a=c.dataset.k.split('|'),sel=document.querySelector('#live select[data-s="'+c.dataset.k+'"]');return[a[0],+a[1],sel?sel.value:'']});
 if(!keys.length){alert('Tick at least one universe with live signal');return}
 rcall({action:'start',name:$('nm').value.trim(),keys,audio:music?music.file:'',play_audio:$('pa').checked&&!!music,wait:$('wt').checked,ch_from:lo,ch_to:hi,overdub:ov||'',fps:+$('pf').value||30})}
const stopRec=()=>rcall({action:'stop'});
const play=id=>rcall({action:'play',id,fps:+$('pf').value||30,override:$('pm').value=='1',transition:TR()});
const ren=id=>{const n=prompt('Rename recording',find(id).name);if(n!==null&&n.trim())rcall({action:'rename',id,name:n})};
const renL=(id,l)=>{const x=find(id).layers.find(y=>y.id==l),n=prompt('Rename layer',x.name);if(n!==null&&n.trim())rcall({action:'layer_rename',id,layer:l,name:n})};
const delL=(id,l)=>{const x=find(id).layers.find(y=>y.id==l);if(confirm('Delete the layer "'+x.name+'" (channels '+x.lo+'\u2013'+x.hi+') from this recording?'))rcall({action:'layer_delete',id,layer:l})};
const del=id=>confirm('Delete "'+find(id).name+'" and its music?')&&rcall({action:'delete',id});
function expRec(id){const r=find(id);let m=0;if(r.audio_name)m=confirm('Include the music file ('+r.audio_name+') in the export?')?1:0;location.href='/api/recexport?id='+encodeURIComponent(id)+'&music='+m}
async function impRec(inp){const f=inp.files[0];if(!f)return;$('impm').textContent='importing\u2026';
 try{const r=await(await fetch('/api/recimport',{method:'POST',body:f})).json();$('impm').textContent=r.ok?'Imported "'+r.name+'"':'Failed: '+r.error}catch(e){$('impm').textContent='Failed: upload error'}
 inp.value='';setTimeout(()=>$('impm').textContent='',7000)}
function attach(id){$('af').dataset.rid=id;$('af').click()}
async function attachF(inp){const f=inp.files[0],id=inp.dataset.rid;if(!f)return;const r=await upload(f);inp.value='';if(r.ok)rcall({action:'set_audio',id,audio:r.file})}
async function poll(){try{
 const s=await(await fetch('/api/state')).json();recs=s.recordings;player=s.player;rec=s.recorder;audioOk=s.audio_ok;updBan(s.player);
 if(document.activeElement!==$('fo'))$('fo').value=s.cfg.failover_s||2;
 const ls=s.rx.map(x=>x.iface+'/'+x.uni+'/'+x.senders.map(z=>z.src+z.name).join(',')+x.name).join('|')+UF();
 if(ls!==liveSig){liveSig=ls;$('live').innerHTML=s.rx.map((x,i)=>`<div class=row><label class=ck style="margin:0"><input type=checkbox data-k="${x.iface}|${x.uni}" ${chk[x.iface+'|'+x.uni]===false?'':'checked'} onchange="chk[this.dataset.k]=this.checked"> <b>${x.iface} u${fmtU(x.uni)}</b></label>${x.senders.length>1?`<select data-s="${x.iface}|${x.uni}" title="Several devices send to this universe: pick one" onchange="chkS[this.dataset.s]=this.value">${x.senders.map(z=>`<option ${(chkS[x.iface+'|'+x.uni]||x.senders[0].src)==z.src?'selected':''}>${z.src}</option>`).join('')}</select>`:''}<i class=d id=ld${i}></i><span class=u id=lt${i}></span></div>`).join('')||'<span class=u>no incoming Art-Net right now</span>'}
 s.rx.forEach((x,i)=>{const d=$('ld'+i);if(!d)return;d.className='d '+(x.age<2?'on':'err');$('lt'+i).textContent=x.src+' \u00b7 '+x.fps+'/s'+(x.age>=2?' \u00b7 no signal':'')});
 if(rec.active&&rec.armed){if(recUi!=='armed'){recUi='armed';$('recui').innerHTML='<i class="d on"></i> <b>Armed</b> <span class=u>\u00b7 waiting for the first change in the selected channels\u2026 (the show starts with it)</span> <button class=pri style="margin-left:12px" onclick="rcall({action:\'cancel\'})">Cancel</button>'}}
 else if(rec.active){if(recUi!=='rec'){recUi='rec';$('recui').innerHTML='<i class="d err"></i> <b id=rt></b> <span class=u id=ri></span> <button class=pri style="margin-left:12px" onclick="stopRec()">&#9632; Stop &amp; save</button>'}
  $('rt').textContent='REC '+mmss(rec.elapsed);$('ri').textContent='\u00b7 '+(rec.overdub?'layer on \u201c'+rec.overdub+'\u201d \u00b7 ':'')+'ch '+rec.lo+'\u2013'+rec.hi+' \u00b7 '+rec.events+' changes \u00b7 universes '+(fmtUs(rec.unis)||'\u2026')}
 else if(recUi!=='idle'){recUi='idle';$('recui').innerHTML='<button class=rec onclick="startRec()">&#9679; Record</button>'}
 if(!audioOk)$('pa').parentElement.title='Music playback from here works on Windows only';
 const sig=JSON.stringify(s.recordings)+'|'+JSON.stringify(s.player?[s.player.id,s.player.covers,s.player.override]:0)+UF();
 if(sig!==rSig){rSig=sig;
  $('pl').innerHTML=s.recordings.map(r=>{const on=s.player&&s.player.id==r.id;return `<div class=pr><div class=t><i class="d ${on?'on':''}"></i><b>${esc(r.name)}</b><span class=u>${r.created} \u00b7 ${mmss(r.dur)} \u00b7 universes ${fmtUs(r.unis)||'\u2014'} \u00b7 ${r.events} changes \u00b7 ${(r.bytes/1024).toFixed(0)} KB</span>
  <div class=lys style="flex-basis:100%">${r.layers.map(l=>`<div class=ly><label class=ck style="margin:0" title="Switch this layer on or off"><input type=checkbox ${l.enabled?'checked':''} onchange="rcall({action:'layer_toggle',id:'${r.id}',layer:'${l.id}',enabled:this.checked})"> <b>${esc(l.name)}</b></label><span class=u>channels ${l.lo}\u2013${l.hi} \u00b7 universes ${fmtUs(l.unis)||'\u2014'} \u00b7 ${l.events} changes</span><span class=bs><button onclick="renL('${r.id}','${l.id}')">Rename</button>${r.layers.length>1?`<button onclick="delL('${r.id}','${l.id}')">Delete</button>`:''}</span></div>`).join('')}</div><span class=bs>${on?`<button onclick="plStop()">&#9632; Stop</button>`:`<button onclick="play('${r.id}')">&#9654; Play</button>`}</span></div>
  <div class=m><span class=u>Music:</span><b>${r.audio_name?esc(r.audio_name):'none'}</b><button onclick="attach('${r.id}')">${r.audio_name?'Replace':'Attach'}</button>${r.audio_name?`<button onclick="rcall({action:'remove_audio',id:'${r.id}'})">Remove</button>`:''}
  <label class=ck style="margin:0">Music delay <input type=number step=50 value=${r.delay_ms} onchange="rcall({action:'set_delay',id:'${r.id}',delay_ms:+this.value})"> ms</label><span class=u>(+ = music starts later than the show)</span>
  <span style="flex-basis:100%;height:0"></span>
  <label class=ck style="margin:0"><input type=checkbox ${r.loop?'checked':''} onchange="rcall({action:'set_loop',id:'${r.id}',loop:this.checked})"> Loop</label>
  <label class=ck style="margin:0">Crossfade <input type=number min=0 max=30 step=0.5 value=${r.fade_s} onchange="rcall({action:'set_fade',id:'${r.id}',fade_s:+this.value})"> s</label>
  <span class=bs><button onclick="startRec('${r.id}')" title="Play this show with its music and record the ticked universes and channels on top">Add layer</button><button onclick="ren('${r.id}')">Rename</button><button onclick="expRec('${r.id}')">Export</button><button onclick="del('${r.id}')">Delete</button></span></div></div>`}).join('')||'<span class=u>no recordings yet</span>'}
}catch(e){}setTimeout(poll,500)}
poll();
</script></body></html>
"""

PRESETS_PAGE = r"""<!doctype html><html lang=en><head><meta charset=utf-8><link rel=icon href=/favicon.ico type=image/x-icon>
<meta name=viewport content="width=device-width,initial-scale=1"><title>Art-Net presets</title>
<style>
:root{--bg:#e9edf1;--fg:#151a20;--panel:#fafbfc;--line:#c3cbd3;--sig:#c98400;--dim:#6b7783;--bad:#c0392b}
@media(prefers-color-scheme:dark){:root{--bg:#14181d;--fg:#e6eaee;--panel:#1c2229;--line:#303a44;--sig:#f0b232;--dim:#8a97a3;--bad:#e5645a}}
*{box-sizing:border-box}
body{font:15px/1.4 system-ui,sans-serif;background:var(--bg);color:var(--fg);margin:0;padding:14px;max-width:760px;margin-inline:auto}
h1{font-size:18px;margin:4px 0 8px}a{color:var(--fg)}
.p{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:12px 14px;margin:10px 0}
.p h2{font-size:15px;margin:0 0 6px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.u{color:var(--dim);font-size:13px}.bad{color:var(--bad)}
.d{display:inline-block;width:10px;height:10px;border-radius:50%;border:2px solid var(--dim);flex:none}
.d.on{background:var(--sig);border-color:var(--sig)}.d.err{background:var(--bad);border-color:var(--bad)}
label{display:inline-flex;flex-direction:column;margin:8px 12px 0 0;font-size:13px;color:var(--dim)}
label.ck{flex-direction:row;align-items:center;gap:6px}
input,select{font:inherit;color:var(--fg);background:var(--bg);border:1px solid var(--line);border-radius:4px;padding:5px 7px}
input[type=number]{width:76px}input[type=checkbox]{width:auto}
button,a.s{font:inherit;font-size:13px;font-weight:600;padding:3px 10px;border:1px solid var(--line);border-radius:5px;background:transparent;color:var(--fg);cursor:pointer;text-decoration:none}
button.pri{background:var(--sig);color:#14181d;border:0;padding:8px 18px;font-size:15px}
.bs{margin-left:auto;display:flex;gap:6px;flex-wrap:wrap}
.pr{padding:10px 0;border-top:1px solid var(--line)}.pr:first-of-type{border-top:0}
.pr .t{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.pr .t b{font-size:15px}
.pr .m{display:flex;gap:6px;flex-wrap:wrap;align-items:center;margin-top:6px}
.row{display:flex;align-items:center;gap:10px;padding:4px 0;font-size:13px}
</style></head><body>
<h1>Presets</h1><div class=u><a href="/">&larr; Back to router</a> &middot; <a href="/play">Play</a> &middot; <a href="/recorder">Recorder</a></div>
<div id=ban class=p style="display:none;border-color:var(--sig)"><h2><i class="d on"></i><span id=banH>Preset playing: </span><span id=banN></span>
<span class=bs><button onclick="plStop()">&#9632; Stop</button></span></h2><div class=u id=banU></div></div>

<div class=p><h2>New snapshot</h2>
<div class=u>Tick the incoming universes to store (levels at this moment).</div>
<div id=live style="margin:6px 0"></div>
<label>Name<input id=nm style="width:260px" placeholder="Snapshot"></label><br>
<button class=pri style="margin-top:10px" onclick="take()">Take snapshot</button></div>

<div class=p><h2>Playback settings</h2>
<label>Mode<select id=pm onchange="saveS()"><option value=1>Preset replaces live input</option><option value=0>Live input first, preset only as backup</option></select></label>
<label>Refresh fps<input id=pf type=number min=1 max=60 value=30 onchange="saveS()"></label>
<label>Backup delay, s<input id=fo type=number min=0.2 max=30 step=0.5 value=2 onchange="pcall({action:'settings',failover_s:+this.value})"></label>
<div class=u style="margin-top:6px">Backup mode: while Art-Net is arriving it passes through untouched; if a universe goes silent for about a second, the preset takes over, and live input returns the moment it comes back.</div></div>

<div class=p><h2>Saved presets<span class=bs><input type=file id=imp accept=".json" style="display:none" onchange="impF(this)"><button onclick="$('imp').click()">Import file</button></span></h2>
<div id=pl></div></div>
<script>
const $=id=>document.getElementById(id);
const UF=()=>{try{return localStorage.getItem('artnetUF')||'flat0'}catch(e){return 'flat0'}};
const fmtU=n=>{n=+n;const f=UF();return f=='nsu'?((n>>8)&127)+':'+((n>>4)&15)+':'+(n&15):f=='flat1'?String(n+1):String(n)};
const fmtUs=a=>a.map(fmtU).join(', ');
const parseU=t=>{t=String(t).trim();const m=t.match(/^(\d+)\s*[:.\/-]\s*(\d+)\s*[:.\/-]\s*(\d+)$/);
 if(m){const a=+m[1],b=+m[2],c=+m[3];return(a>127||b>15||c>15)?NaN:(a<<8)|(b<<4)|c}
 if(!/^\d+$/.test(t))return NaN;const v=+t-(UF()=='flat1'?1:0);return(v<0||v>32767)?NaN:v};
const esc=t=>String(t).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
let presets=[],player=null,liveSig='',plSig='',chk={};
const SK='artnetPlay';
let chkS={};
const TR=()=>{try{const v=JSON.parse(localStorage.getItem('artnetPlay')||'{}');return 'trans' in v?Math.max(0,+v.trans||0):2}catch(e){return 2}};
try{const sv=JSON.parse(localStorage.getItem(SK)||'{}');if(sv.fps)$('pf').value=sv.fps;if('override' in sv)$('pm').value=sv.override?'1':'0'}catch(e){}
function saveS(){try{let v={};try{v=JSON.parse(localStorage.getItem(SK)||'{}')}catch(e){}v.fps=+$('pf').value||30;v.override=$('pm').value=='1';localStorage.setItem(SK,JSON.stringify(v))}catch(e){}}
async function pcall(b){const r=await(await fetch('/api/preset',{method:'POST',body:JSON.stringify(b)})).json();if(!r.ok)alert(r.error);return r}
const mmss=ms=>{ms=Math.max(0,Math.round(ms/1000));return Math.floor(ms/60)+':'+String(ms%60).padStart(2,'0')};
function updBan(p){const b=$('ban');b.style.display=p?'':'none';if(!p)return;
 $('banH').textContent=p.kind=='recording'?'Recording playing: ':'Preset playing: ';$('banN').textContent=p.name;
 $('banU').textContent=bt(p)+' \u00b7 '+p.fps+' fps'+(p.kind=='recording'?' \u00b7 '+mmss(p.pos)+' / '+mmss(p.dur)+(p.loop?' \u00b7 loop':''):'')+(p.error?' \u00b7 '+p.error:'')}
const bt=p=>p.override?'replacing live input on universes '+fmtUs(p.unis):(p.covers.length?'live input missing \u2192 playing universes '+fmtUs(p.covers):'standby: live input present, preset takes over if it disappears');
const plPlay=id=>pcall({action:'play',id,fps:+$('pf').value||30,override:$('pm').value=='1',transition:TR()});
const plStop=()=>pcall({action:'stop'});
const find=id=>presets.find(x=>x.id==id);
const ren=id=>{const n=prompt('Rename preset',find(id).name);if(n!==null&&n.trim())pcall({action:'rename',id,name:n})};
const dup=id=>pcall({action:'duplicate',id});
const del=id=>confirm('Delete "'+find(id).name+'"?')&&pcall({action:'delete',id});
async function exp(id){const r=await(await fetch('/api/presetdata?id='+id)).json();const b=new Blob([JSON.stringify(r)],{type:'application/json'});const a=document.createElement('a');a.href=URL.createObjectURL(b);a.download=(r.name||'preset').replace(/[^\w\-]+/g,'_')+'.json';a.click()}
function impF(inp){const f=inp.files[0];if(!f)return;const rd=new FileReader();rd.onload=()=>{try{pcall({action:'import',data:JSON.parse(rd.result)})}catch(e){alert('Not a valid preset file')}};rd.readAsText(f);inp.value=''}
async function take(){
 const keys=[...document.querySelectorAll('#live input:checked')].map(c=>{const a=c.dataset.k.split('|'),sel=document.querySelector('#live select[data-s="'+c.dataset.k+'"]');return[a[0],+a[1],sel?sel.value:'']});
 if(!keys.length){alert('Tick at least one universe with live signal');return}
 const r=await pcall({action:'create',name:$('nm').value.trim(),keys});if(r.ok)$('nm').value=''}
async function poll(){try{
 const s=await(await fetch('/api/state')).json();presets=s.presets;player=s.player;updBan(s.player);if(document.activeElement!==$('fo'))$('fo').value=s.cfg.failover_s||2;
 const ls=s.rx.map(x=>x.iface+'/'+x.uni+'/'+x.senders.map(z=>z.src+z.name).join(',')+x.name).join('|')+UF();
 if(ls!==liveSig){liveSig=ls;$('live').innerHTML=s.rx.map((x,i)=>`<div class=row><label class=ck style="margin:0"><input type=checkbox data-k="${x.iface}|${x.uni}" ${chk[x.iface+'|'+x.uni]===false?'':'checked'} onchange="chk[this.dataset.k]=this.checked"> <b>${x.iface} u${fmtU(x.uni)}</b></label>${x.senders.length>1?`<select data-s="${x.iface}|${x.uni}" title="Several devices send to this universe: pick one" onchange="chkS[this.dataset.s]=this.value">${x.senders.map(z=>`<option ${(chkS[x.iface+'|'+x.uni]||x.senders[0].src)==z.src?'selected':''}>${z.src}</option>`).join('')}</select>`:''}<i class=d id=ld${i}></i><span class=u id=lt${i}></span></div>`).join('')||'<span class=u>no incoming Art-Net right now</span>'}
 s.rx.forEach((x,i)=>{const d=$('ld'+i);if(!d)return;d.className='d '+(x.age<2?'on':'err');$('lt'+i).textContent=x.src+' \u00b7 '+x.fps+'/s'+(x.age>=2?' \u00b7 no signal':'')});
 const ps=JSON.stringify(s.presets)+'|'+JSON.stringify(s.player?[s.player.id,s.player.covers,s.player.override]:0)+UF();
 if(ps!==plSig){plSig=ps;
  $('pl').innerHTML=s.presets.map(p=>{const on=s.player&&s.player.id==p.id;return `<div class=pr><div class=t><i class="d ${on?'on':''}"></i><b>${esc(p.name)}</b><span class=u>${p.created} \u00b7 universes ${fmtUs(p.unis)}</span><span class=bs>${on?`<button onclick="plStop()">&#9632; Stop</button>`:`<button onclick="plPlay('${p.id}')">&#9654; Play</button>`}</span></div>
  <div class=m><span class=u>View:</span>${p.unis.map(u=>`<a class=s href="/viewer?preset=${p.id}&uni=${u}" target=_blank rel=noopener>u${fmtU(u)}</a>`).join('')}
  <span class=bs><button onclick="ren('${p.id}')">Rename</button><button onclick="dup('${p.id}')">Duplicate</button><button onclick="exp('${p.id}')">Export</button><button onclick="del('${p.id}')">Delete</button></span></div></div>`}).join('')||'<span class=u>no presets yet</span>';
  }
}catch(e){}setTimeout(poll,500)}
poll();
</script></body></html>
"""

SETTINGS_PAGE = r"""<!doctype html><html lang=en><head><meta charset=utf-8><link rel=icon href=/favicon.ico type=image/x-icon>
<meta name=viewport content="width=device-width,initial-scale=1"><title>Art-Net Router settings</title>
<style>
:root{--bg:#e9edf1;--fg:#151a20;--panel:#fafbfc;--line:#c3cbd3;--sig:#c98400;--dim:#6b7783;--bad:#c0392b}
@media(prefers-color-scheme:dark){:root{--bg:#14181d;--fg:#e6eaee;--panel:#1c2229;--line:#303a44;--sig:#f0b232;--dim:#8a97a3;--bad:#e5645a}}
*{box-sizing:border-box}
body{font:15px/1.4 system-ui,sans-serif;background:var(--bg);color:var(--fg);margin:0;padding:14px;max-width:680px;margin-inline:auto}
h1{font-size:18px;margin:4px 0 2px}#hdr{color:var(--dim);margin-bottom:12px;font-size:13px}
.p{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:12px 14px;margin:10px 0}
.p h2{font-size:15px;margin:0 0 6px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.d{width:10px;height:10px;border-radius:50%;border:2px solid var(--dim);flex:none}.d.on{background:var(--sig);border-color:var(--sig)}.d.err{background:var(--bad);border-color:var(--bad)}
i.d{display:inline-block;vertical-align:middle}.st{display:inline-flex;align-items:center;gap:6px}
.r{display:flex;gap:28px;flex-wrap:wrap}.r div{display:flex;flex-direction:column}
.n{font-size:34px;font-weight:650;font-variant-numeric:tabular-nums;line-height:1.05}
.u{color:var(--dim);font-size:13px}.bad{color:var(--bad)}.dim{color:var(--dim)}
label{display:inline-flex;flex-direction:column;margin:8px 12px 0 0;font-size:13px;color:var(--dim)}
input,select{font:inherit;color:var(--fg);background:var(--bg);border:1px solid var(--line);border-radius:4px;padding:5px 7px;width:76px}
input.w{width:140px}select.w{width:180px}.sp{display:inline-flex;align-items:stretch}.sp input.un{width:62px;padding:5px 4px;border-top-right-radius:0;border-bottom-right-radius:0;border-right:0}
.ar{display:flex;flex-direction:column;border:1px solid var(--line);border-radius:0 4px 4px 0;overflow:hidden}
.ar button{flex:1;padding:0 5px;font-size:8px;line-height:1;border:0;border-radius:0;background:var(--bg);color:var(--fg);cursor:pointer;font-weight:400}
.ar button+button{border-top:1px solid var(--line)}.ar button:hover{background:var(--line)}
input.t{width:auto;font-weight:650;font-size:15px;background:transparent;border-color:transparent}input.t:hover,input.t:focus{border-color:var(--line)}input[type=checkbox]{width:auto}label.ck{flex-direction:row;align-items:center;gap:6px}
button{font:inherit;font-weight:600;padding:9px 20px;border:0;border-radius:5px;background:var(--sig);color:#14181d;cursor:pointer}
button.sec{background:transparent;color:var(--fg);border:1px solid var(--line)}
button.s,a.s{padding:3px 10px;font-size:13px;font:inherit;font-size:13px;font-weight:600;border-radius:5px;border:1px solid var(--line);background:transparent;color:var(--fg);text-decoration:none;cursor:pointer}
.bs{margin-left:auto;display:flex;gap:6px}.w2{color:var(--sig)}
button:focus-visible,input:focus-visible,select:focus-visible{outline:2px solid var(--sig);outline-offset:2px}
fieldset{border:1px solid var(--line);border-radius:6px;margin:10px 0;padding:8px 12px 12px;background:var(--panel)}
legend{padding:0 6px;color:var(--dim)}
.row{display:flex;align-items:center;gap:10px;padding:5px 0;border-top:1px solid var(--line);font-size:13px;flex-wrap:wrap}
.row:first-of-type{border-top:0}.row b{font-weight:600;min-width:120px}.row .g{flex:1;color:var(--dim);font-variant-numeric:tabular-nums}
.top{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.top h1{margin:4px 0 2px}
.nav{margin-left:auto;display:flex;gap:6px;flex-wrap:wrap}
a.nb{font-weight:600;font-size:13px;padding:6px 12px;border:1px solid var(--line);border-radius:5px;color:var(--fg);text-decoration:none;background:var(--panel)}
a.nb.go{background:var(--sig);color:#14181d;border-color:var(--sig)}
details.fold>summary,details.rs>summary{cursor:pointer;list-style:none;user-select:none}
details.fold>summary{font-size:15px;font-weight:650;margin-bottom:6px}
details.rs>summary{color:var(--dim);font-size:13px;margin-top:8px}
details>summary::-webkit-details-marker{display:none}
details>summary::before{content:'\25B8';display:inline-block;width:1.1em;color:var(--dim)}
details[open]>summary::before{content:'\25BE'}
</style></head><body>
<div class=top><h1>Settings</h1><span class=nav><a class=nb href="/">&larr; Router</a><a class="nb go" href="/play">&#9654; Play</a></span></div>
<div class=p><h2>Display</h2><label>Universe notation<select id=uf class=w onchange="setUF(this.value)"><option value=flat0>number (from 0)<option value=flat1>number (from 1)<option value=nsu>Net:Sub:Uni</select></label>
<div class=u style="margin-top:4px">How universes are shown and typed on every page (stored in this browser).</div></div>
<fieldset><legend>Discovery and monitoring</legend>
<label class=ck><input type=checkbox id=scan> Auto-discover nodes (ArtPoll every 3 s, plus a direct poll to every known node)</label><br>
<label>Node counts as offline after, s<input id=nto type=number min=3 max=300 value=15></label>
<label class=ck><input type=checkbox id=png checked> Nodes that answer a ping stay online</label><br>
<label>Scan interfaces (empty = auto)<input class=w id=sif></label>
<label>Extra poll IPs<input class=w id=stg></label>
<label>Also listen on (monitor)<input class=w id=listen></label>
<label>Never touch these interface IPs (kept free for other programs)<input class=w id=ign style="width:300px"></label></fieldset>
<div><button onclick="saveSettings()">Apply &amp; save</button> <span id=ok class=u></span></div>
<div class=p><h2>Virtual IPs for this PC</h2>
<div class=u>Extra addresses on an existing adapter (Windows). The router never listens on the ones added here, so other programs can use them. Adding asks for administrator permission.</div>
<div id=na class=u style="margin:8px 0">loading&hellip;</div>
<label>Adapter<select id=naA class=w onchange="$('naI').dataset.t='';naSuggest()"></select></label>
<label>New IP<input id=naI class=w oninput="this.dataset.t=1"></label>
<label>Prefix<input id=naP type=number min=1 max=30 value=8></label><br>
<button onclick="naAdd()" style="margin-top:10px">Add IP</button> <span id=naM class=u></span>
<h2 style="margin-top:18px">Create virtual adapter</h2>
<div class=u>Makes a new Microsoft loopback adapter (traffic stays inside this PC). The first time it installs the PowerShell module "LoopbackAdapter" from the PowerShell Gallery, which needs internet and can take a minute.</div>
<label>Name<input id=ncN class=w value="ArtNet-Loop" oninput="this.dataset.t=1"></label>
<label>IP<input id=ncI class=w oninput="this.dataset.t=1"></label>
<label>Prefix<input id=ncP type=number min=1 max=30 value=24></label><br>
<button onclick="ncCreate()" style="margin-top:10px">Create adapter</button> <span id=ncM class=u></span></div>
<fieldset><legend>Web interface access</legend>
<label class=ck><input type=checkbox id=lan onchange="webSet(true)"> Allow access from other devices on the network (also in the tray menu)</label>
<div id=lanurls class=u style="margin:4px 0"></div>
<label>Password for other devices (optional)<input id=wpw type=password class=w style="width:240px" oninput="this.dataset.t=1" placeholder="no password"></label>
<button onclick="webSet(false)" style="margin-top:8px">Save password</button> <button class=sec onclick="$('wpw').value='';$('wpw').dataset.t=1;webSet(false)" style="margin-top:8px">Remove password</button>
<div class=u style="margin-top:6px" id=wnote>Other devices can control everything the router does. Use a password if the network is shared. This PC never needs the password. Windows may ask to allow the program through the firewall the first time.</div></fieldset>
<script>
const $=i=>document.getElementById(i);
const UF=()=>{try{return localStorage.getItem('artnetUF')||'flat0'}catch(e){return 'flat0'}};
const sp=id=>$(id).value.split(',');
function setUF(v){try{localStorage.setItem('artnetUF',v)}catch(e){}}
let naList=[];
async function naLoad(){
 const r=await(await fetch('/api/netaddrs')).json();naList=r.addrs||[];
 if(r.error){$('na').textContent=r.error;return}
 const mine=(r.vips||[]).map(x=>x.ip),vad=(r.vads||[]).map(x=>x.name);
 $('na').innerHTML=naList.map((a,i)=>`<div class=row><b>${a.alias}</b><span>${a.ip}/${a.prefix}</span><span class=g>${mine.includes(a.ip)?'added here \u00b7 reserved':vad.includes(a.alias)?'adapter created here \u00b7 reserved':''}</span>${mine.includes(a.ip)?`<button class="sec s" onclick="naDel(${i})">Remove</button>`:vad.includes(a.alias)?`<button class="sec s" onclick="adDel(${i})">Remove adapter</button>`:''}</div>`).join('')||'no adapters found';
 const cur=$('naA').value,al=[...new Set(naList.map(a=>a.alias))];
 $('naA').innerHTML=al.map(a=>`<option ${a==cur?'selected':''}>${a}</option>`).join('');naSuggest();ncSuggest()}
function naSuggest(){
 const a=naList.find(x=>x.alias==$('naA').value);if(!a)return;
 if(!$('naI').dataset.t){const p=a.ip.split('.'),used=naList.map(x=>x.ip);let n=+p[3]+1;while(used.includes(p.slice(0,3).join('.')+'.'+n))n++;$('naI').value=p.slice(0,3).join('.')+'.'+n}
 $('naP').value=a.prefix}
async function naCall(body,msg){
 $('naM').textContent=msg;
 const r=await(await fetch('/api/netaddr',{method:'POST',body:JSON.stringify(body)})).json();
 $('naM').textContent=r.ok?'Done.':'Failed: '+(r.error||'');
 if(r.cfg)$('ign').value=(r.cfg.ignore_ifaces||[]).join(',');
 naLoad()}
function ncSuggest(){
 if(!$('ncN').dataset.t){let n='ArtNet-Loop',k=2;const u=naList.map(x=>x.alias.toLowerCase());while(u.includes(n.toLowerCase()))n='ArtNet-Loop '+k++;$('ncN').value=n}
 if($('ncI').dataset.t)return;const used=naList.map(x=>x.ip);
 if(!used.some(x=>x.startsWith('10.'))){$('ncI').value='10.0.0.1';$('ncP').value=8;return}
 let k=50;while(used.some(x=>x.startsWith('192.168.'+k+'.')))k++;$('ncI').value='192.168.'+k+'.1';$('ncP').value=24}
async function adCall(body,msg){
 $('ncM').textContent=msg;
 const r=await(await fetch('/api/netadapter',{method:'POST',body:JSON.stringify(body)})).json();
 $('ncM').textContent=r.ok?(r.name?'Created "'+r.name+'".':'Done.'):'Failed: '+(r.error||'');
 if(r.cfg)$('ign').value=(r.cfg.ignore_ifaces||[]).join(',');
 naLoad()}
const ncCreate=()=>confirm('Create a virtual adapter?\nThe first time this installs the PowerShell module "LoopbackAdapter" (internet needed) and asks for administrator permission.')&&adCall({action:'create',name:$('ncN').value.trim(),ip:$('ncI').value.trim(),prefix:+$('ncP').value},'Working (administrator confirmation, first run can take a minute)\u2026');
const adDel=i=>confirm('Remove adapter "'+naList[i].alias+'"?')&&adCall({action:'remove',name:naList[i].alias},'Removing\u2026');
const naAdd=()=>naCall({action:'add',alias:$('naA').value,ip:$('naI').value.trim(),prefix:+$('naP').value},'Waiting for administrator confirmation\u2026');
const naDel=i=>naCall({action:'remove',alias:naList[i].alias,ip:naList[i].ip},'Waiting for administrator confirmation\u2026');
let webLocal=true;
async function webSet(fromBox){
 const body={};
 if(fromBox){const on=$('lan').checked;if(on&&!confirm('Allow every device on your network to open and control this router?'+($('wpw').dataset.t||document.body.dataset.pw?'':'\n\nNo password is set.'))){$('lan').checked=false;return}body.lan=on}
 else if($('wpw').dataset.t){body.password=$('wpw').value}
 const r=await(await fetch('/api/web',{method:'POST',body:JSON.stringify(body)})).json();
 if(!r.ok){alert(r.error);return}
 $('wpw').dataset.t='';$('wpw').value='';
 setTimeout(()=>{$('lan').dataset.t=''},1500)}
function webShow(w){
 webLocal=w.local!==false;document.body.dataset.pw=w.password?'1':'';
 if(document.activeElement!==$('lan')&&!$('lan').dataset.t)$('lan').checked=w.lan;
 $('lan').disabled=!webLocal;$('wpw').disabled=!webLocal;
 $('lanurls').innerHTML=w.lan?'Open on other devices: '+w.urls.map(u=>'<b>'+u+'</b>').join(' &middot; ')+(w.password?' &middot; password protected':' &middot; <span class=bad>no password</span>'):'Available on this PC only.';
 $('wpw').placeholder=w.password?'password is set (type to change)':'no password';
 $('wnote').style.display=webLocal?'':'none'}

async function saveSettings(){
 const body={listen:sp('listen'),scan:$('scan').checked,scan_ifaces:sp('sif'),scan_targets:sp('stg'),ignore_ifaces:sp('ign'),node_timeout_s:+$('nto').value||15,ping_check:$('png').checked};
 const r=await(await fetch('/api/config',{method:'POST',body:JSON.stringify(body)})).json();
 $('ok').textContent=r.errors.length?'Errors: '+r.errors.join('; '):'Saved';setTimeout(()=>$('ok').textContent='',4000)}
(async()=>{
 const s=await(await fetch('/api/state')).json();
 $('uf').value=UF();$('listen').value=(s.cfg.listen||[]).join(',');$('scan').checked=s.cfg.scan!==false;
 $('nto').value=s.cfg.node_timeout_s||15;$('png').checked=s.cfg.ping_check!==false;
 $('sif').value=(s.cfg.scan_ifaces||[]).join(',');$('stg').value=(s.cfg.scan_targets||[]).join(',');$('ign').value=(s.cfg.ignore_ifaces||[]).join(',');
 if(s.web)webShow(s.web);naLoad();
 setInterval(async()=>{try{const t=await(await fetch('/api/state')).json();if(t.web)webShow(t.web)}catch(e){}},2000)})();
</script></body></html>"""

PLAY_PAGE = r"""<!doctype html><html lang=en><head><meta charset=utf-8><link rel=icon href=/favicon.ico type=image/x-icon>
<meta name=viewport content="width=device-width,initial-scale=1"><title>Art-Net Router play</title>
<style>
:root{--bg:#e9edf1;--fg:#151a20;--panel:#fafbfc;--line:#c3cbd3;--sig:#c98400;--dim:#6b7783;--bad:#c0392b}
@media(prefers-color-scheme:dark){:root{--bg:#14181d;--fg:#e6eaee;--panel:#1c2229;--line:#303a44;--sig:#f0b232;--dim:#8a97a3;--bad:#e5645a}}
*{box-sizing:border-box}
body{font:15px/1.4 system-ui,sans-serif;background:var(--bg);color:var(--fg);margin:0;padding:14px;max-width:680px;margin-inline:auto}
h1{font-size:18px;margin:4px 0 2px}#hdr{color:var(--dim);margin-bottom:12px;font-size:13px}
.p{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:12px 14px;margin:10px 0}
.p h2{font-size:15px;margin:0 0 6px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.d{width:10px;height:10px;border-radius:50%;border:2px solid var(--dim);flex:none}.d.on{background:var(--sig);border-color:var(--sig)}.d.err{background:var(--bad);border-color:var(--bad)}
i.d{display:inline-block;vertical-align:middle}.st{display:inline-flex;align-items:center;gap:6px}
.r{display:flex;gap:28px;flex-wrap:wrap}.r div{display:flex;flex-direction:column}
.n{font-size:34px;font-weight:650;font-variant-numeric:tabular-nums;line-height:1.05}
.u{color:var(--dim);font-size:13px}.bad{color:var(--bad)}.dim{color:var(--dim)}
label{display:inline-flex;flex-direction:column;margin:8px 12px 0 0;font-size:13px;color:var(--dim)}
input,select{font:inherit;color:var(--fg);background:var(--bg);border:1px solid var(--line);border-radius:4px;padding:5px 7px;width:76px}
input.w{width:140px}select.w{width:180px}.sp{display:inline-flex;align-items:stretch}.sp input.un{width:62px;padding:5px 4px;border-top-right-radius:0;border-bottom-right-radius:0;border-right:0}
.ar{display:flex;flex-direction:column;border:1px solid var(--line);border-radius:0 4px 4px 0;overflow:hidden}
.ar button{flex:1;padding:0 5px;font-size:8px;line-height:1;border:0;border-radius:0;background:var(--bg);color:var(--fg);cursor:pointer;font-weight:400}
.ar button+button{border-top:1px solid var(--line)}.ar button:hover{background:var(--line)}
input.t{width:auto;font-weight:650;font-size:15px;background:transparent;border-color:transparent}input.t:hover,input.t:focus{border-color:var(--line)}input[type=checkbox]{width:auto}label.ck{flex-direction:row;align-items:center;gap:6px}
button{font:inherit;font-weight:600;padding:9px 20px;border:0;border-radius:5px;background:var(--sig);color:#14181d;cursor:pointer}
button.sec{background:transparent;color:var(--fg);border:1px solid var(--line)}
button.s,a.s{padding:3px 10px;font-size:13px;font:inherit;font-size:13px;font-weight:600;border-radius:5px;border:1px solid var(--line);background:transparent;color:var(--fg);text-decoration:none;cursor:pointer}
.bs{margin-left:auto;display:flex;gap:6px}.w2{color:var(--sig)}
button:focus-visible,input:focus-visible,select:focus-visible{outline:2px solid var(--sig);outline-offset:2px}
fieldset{border:1px solid var(--line);border-radius:6px;margin:10px 0;padding:8px 12px 12px;background:var(--panel)}
legend{padding:0 6px;color:var(--dim)}
.row{display:flex;align-items:center;gap:10px;padding:5px 0;border-top:1px solid var(--line);font-size:13px;flex-wrap:wrap}
.row:first-of-type{border-top:0}.row b{font-weight:600;min-width:120px}.row .g{flex:1;color:var(--dim);font-variant-numeric:tabular-nums}
.top{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.top h1{margin:4px 0 2px}
.nav{margin-left:auto;display:flex;gap:6px;flex-wrap:wrap}
a.nb{font-weight:600;font-size:13px;padding:6px 12px;border:1px solid var(--line);border-radius:5px;color:var(--fg);text-decoration:none;background:var(--panel)}
a.nb.go{background:var(--sig);color:#14181d;border-color:var(--sig)}
details.fold>summary,details.rs>summary{cursor:pointer;list-style:none;user-select:none}
details.fold>summary{font-size:15px;font-weight:650;margin-bottom:6px}
details.rs>summary{color:var(--dim);font-size:13px;margin-top:8px}
details>summary::-webkit-details-marker{display:none}
details>summary::before{content:'\25B8';display:inline-block;width:1.1em;color:var(--dim)}
details[open]>summary::before{content:'\25BE'}
</style></head><body>
<style>
.big{display:flex;align-items:center;gap:12px;width:100%;text-align:left;padding:16px 18px;font-size:17px;margin:6px 0;border:1px solid var(--line);border-radius:8px;background:var(--panel);color:var(--fg);font-weight:600}
.big .ic{font-size:20px;width:26px;text-align:center}.big .nm{flex:1}.big .inf{font-size:13px;font-weight:400;color:var(--dim)}
.big.on{border-color:var(--sig);background:var(--sig);color:#14181d}.big.on .inf{color:#14181d}
.bar{height:6px;background:var(--line);border-radius:3px;margin-top:8px;overflow:hidden}.bar i{display:block;height:100%;width:0;background:var(--sig)}
button.stop{width:100%;padding:16px;font-size:18px;margin-top:10px;background:var(--bad);color:#fff}
</style>
<div class=top><h1>Play</h1><span class=nav><a class=nb href="/">&larr; Router</a><a class=nb href="/presets">Presets</a><a class=nb href="/recorder">Recorder</a></span></div>
<div class=u id=cfg style="margin-bottom:4px"></div>
<label class=ck style="margin:0 0 8px">Fade when switching, s <input id=tr type=number min=0 max=30 step=0.5 style="width:72px" onchange="saveT()"></label>
<div id=now class=p style="display:none;border-color:var(--sig)"><div id=nowT style="font-size:18px;font-weight:650"></div><div class=u id=nowU></div><div class=bar><i id=barf></i></div>
<button class=stop onclick="stopAll()">&#9632; Stop</button></div>
<div class=p><h2>Presets</h2><div id=pl></div></div>
<div class=p><h2>Recordings</h2><div id=rl></div></div>
<script>
const $=i=>document.getElementById(i);
const esc=t=>String(t).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const UF=()=>{try{return localStorage.getItem('artnetUF')||'flat0'}catch(e){return 'flat0'}};
const fmtU=n=>{n=+n;const f=UF();return f=='nsu'?((n>>8)&127)+':'+((n>>4)&15)+':'+(n&15):f=='flat1'?String(n+1):String(n)};
const fmtUs=a=>a.map(fmtU).join(', ');
const mmss=ms=>{ms=Math.max(0,Math.round(ms/1000));return Math.floor(ms/60)+':'+String(ms%60).padStart(2,'0')};
function S(){let v={};try{v=JSON.parse(localStorage.getItem('artnetPlay')||'{}')}catch(e){}return{fps:+v.fps||30,override:'override' in v?!!v.override:true,trans:'trans' in v?Math.max(0,+v.trans||0):2}}
async function post(u,b){const r=await(await fetch(u,{method:'POST',body:JSON.stringify(b)})).json();if(!r.ok)alert(r.error);return r}
const playP=id=>{const c=S();post('/api/preset',{action:'play',id,fps:c.fps,override:c.override,transition:c.trans})};
const playR=id=>{const c=S();post('/api/rec',{action:'play',id,fps:c.fps,override:c.override,transition:c.trans})};
const stopAll=()=>post('/api/rec',{action:'stop_play'});
function saveT(){let v={};try{v=JSON.parse(localStorage.getItem('artnetPlay')||'{}')}catch(e){}v.trans=Math.max(0,+$('tr').value||0);try{localStorage.setItem('artnetPlay',JSON.stringify(v))}catch(e){}}
$('tr').value=S().trans;
let sig='';
async function poll(){try{
 const s=await(await fetch('/api/state')).json(),p=s.player,c=S();
 $('cfg').textContent='Mode: '+(c.override?'replaces live input':'live input first, backup only')+' \u00b7 '+c.fps+' fps \u00b7 backup delay '+(s.cfg.failover_s||2)+' s (change it on the Presets or Recorder page)';
 const now=$('now');now.style.display=p?'':'none';
 if(p){$('nowT').textContent=(p.kind=='recording'?'Recording: ':'Preset: ')+p.name;
  $('nowU').textContent=(p.override?'replacing live input on universes '+fmtUs(p.unis):(p.covers.length?'live input missing \u2192 playing universes '+fmtUs(p.covers):'standby: live input present'))+(p.kind=='recording'?' \u00b7 '+mmss(p.pos)+' / '+mmss(p.dur)+(p.loop?' \u00b7 loop':''):'')+(p.error?' \u00b7 '+p.error:'');
  $('barf').style.width=(p.kind=='recording'&&p.dur?Math.min(100,p.pos/p.dur*100):0)+'%'}
 const g=JSON.stringify([s.presets,s.recordings.map(r=>[r.id,r.name,r.dur,r.loop,r.unis]),p?p.id:0,UF()]);
 if(g!==sig){sig=g;
  $('pl').innerHTML=s.presets.map(x=>{const on=p&&p.id==x.id;return `<button class="big ${on?'on':''}" onclick="${on?'stopAll()':`playP('${x.id}')`}"><span class=ic>${on?'&#9632;':'&#9654;'}</span><span class=nm>${esc(x.name)}</span><span class=inf>universes ${fmtUs(x.unis)}</span></button>`}).join('')||'<span class=u>no presets yet</span>';
  $('rl').innerHTML=s.recordings.map(x=>{const on=p&&p.id==x.id;return `<button class="big ${on?'on':''}" onclick="${on?'stopAll()':`playR('${x.id}')`}"><span class=ic>${on?'&#9632;':'&#9654;'}</span><span class=nm>${esc(x.name)}</span><span class=inf>${mmss(x.dur)}${x.loop?' \u00b7 loop':''}</span></button>`}).join('')||'<span class=u>no recordings yet</span>'}
}catch(e){}setTimeout(poll,500)}
poll();
</script></body></html>"""

PAGE = r"""<!doctype html><html lang=en><head><meta charset=utf-8><link rel=icon href=/favicon.ico type=image/x-icon>
<meta name=viewport content="width=device-width,initial-scale=1"><title>Art-Net Router</title>
<style>
:root{--bg:#e9edf1;--fg:#151a20;--panel:#fafbfc;--line:#c3cbd3;--sig:#c98400;--dim:#6b7783;--bad:#c0392b}
@media(prefers-color-scheme:dark){:root{--bg:#14181d;--fg:#e6eaee;--panel:#1c2229;--line:#303a44;--sig:#f0b232;--dim:#8a97a3;--bad:#e5645a}}
*{box-sizing:border-box}
body{font:15px/1.4 system-ui,sans-serif;background:var(--bg);color:var(--fg);margin:0;padding:14px;max-width:680px;margin-inline:auto}
h1{font-size:18px;margin:4px 0 2px}#hdr{color:var(--dim);margin-bottom:12px;font-size:13px}
.p{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:12px 14px;margin:10px 0}
.p h2{font-size:15px;margin:0 0 6px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.d{width:10px;height:10px;border-radius:50%;border:2px solid var(--dim);flex:none}.d.on{background:var(--sig);border-color:var(--sig)}.d.err{background:var(--bad);border-color:var(--bad)}
i.d{display:inline-block;vertical-align:middle}.st{display:inline-flex;align-items:center;gap:6px}
.r{display:flex;gap:28px;flex-wrap:wrap}.r div{display:flex;flex-direction:column}
.n{font-size:34px;font-weight:650;font-variant-numeric:tabular-nums;line-height:1.05}
.u{color:var(--dim);font-size:13px}.bad{color:var(--bad)}.dim{color:var(--dim)}
:root{--ok:#1f8f4e}@media(prefers-color-scheme:dark){:root{--ok:#4cd07d}}.gr{color:var(--ok)}
label{display:inline-flex;flex-direction:column;margin:8px 12px 0 0;font-size:13px;color:var(--dim)}
input,select{font:inherit;color:var(--fg);background:var(--bg);border:1px solid var(--line);border-radius:4px;padding:5px 7px;width:76px}
input.w{width:140px}select.w{width:180px}.sp{display:inline-flex;align-items:stretch}.sp input.un{width:62px;padding:5px 4px;border-top-right-radius:0;border-bottom-right-radius:0;border-right:0}
.ar{display:flex;flex-direction:column;border:1px solid var(--line);border-radius:0 4px 4px 0;overflow:hidden}
.ar button{flex:1;padding:0 5px;font-size:8px;line-height:1;border:0;border-radius:0;background:var(--bg);color:var(--fg);cursor:pointer;font-weight:400}
.ar button+button{border-top:1px solid var(--line)}.ar button:hover{background:var(--line)}
input.t{width:auto;font-weight:650;font-size:15px;background:transparent;border-color:transparent}input.t:hover,input.t:focus{border-color:var(--line)}input[type=checkbox]{width:auto}label.ck{flex-direction:row;align-items:center;gap:6px}
button{font:inherit;font-weight:600;padding:9px 20px;border:0;border-radius:5px;background:var(--sig);color:#14181d;cursor:pointer}
button.sec{background:transparent;color:var(--fg);border:1px solid var(--line)}
button.s,a.s{padding:3px 10px;font-size:13px;font:inherit;font-size:13px;font-weight:600;border-radius:5px;border:1px solid var(--line);background:transparent;color:var(--fg);text-decoration:none;cursor:pointer}
.bs{margin-left:auto;display:flex;gap:6px}.w2{color:var(--sig)}
button:focus-visible,input:focus-visible,select:focus-visible{outline:2px solid var(--sig);outline-offset:2px}
fieldset{border:1px solid var(--line);border-radius:6px;margin:10px 0;padding:8px 12px 12px;background:var(--panel)}
legend{padding:0 6px;color:var(--dim)}
.row{display:flex;align-items:center;gap:10px;padding:5px 0;border-top:1px solid var(--line);font-size:13px;flex-wrap:wrap}
.row:first-of-type{border-top:0}.row b{font-weight:600;min-width:120px}.row .g{flex:1;color:var(--dim);font-variant-numeric:tabular-nums}
#rx .row .mid{flex:1;min-width:0}#rx .row .mid .g{display:inline-block;margin-left:10px;overflow-wrap:anywhere}
.top{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.top h1{margin:4px 0 2px}
.nav{margin-left:auto;display:flex;gap:6px;flex-wrap:wrap}
a.nb{font-weight:600;font-size:13px;padding:6px 12px;border:1px solid var(--line);border-radius:5px;color:var(--fg);text-decoration:none;background:var(--panel)}
a.nb.go{background:var(--sig);color:#14181d;border-color:var(--sig)}
details.fold>summary,details.rs>summary{cursor:pointer;list-style:none;user-select:none}
details.fold>summary{font-size:15px;font-weight:650;margin-bottom:6px}
details.rs>summary{color:var(--dim);font-size:13px;margin-top:8px}
details>summary::-webkit-details-marker{display:none}
details>summary::before{content:'\25B8';display:inline-block;width:1.1em;color:var(--dim)}
details[open]>summary::before{content:'\25BE'}
</style></head><body>
<div class=top><h1>Art-Net Router</h1><span class=nav><a class="nb go" href="/play">&#9654; Play</a><a class=nb href="/presets">Presets</a><a class=nb href="/recorder">Recorder</a><a class=nb href="/settings">Settings</a></span></div><div id=hdr>connecting&hellip;</div>
<div class=u style="margin:-6px 0 10px"><i class="d on"></i> OK &nbsp; <i class="d err"></i> problem / no signal &nbsp; <i class=d></i> disabled</div>
<div id=ban class=p style="display:none;border-color:var(--sig)"><h2><i class="d on"></i><span id=banH>Preset playing: </span><span id=banN></span>
<span class=bs><button class="sec s" onclick="plStop()">&#9632; Stop</button></span></h2><div class=u id=banU></div></div>
<div id=routes></div>
<div><button onclick="add()">+ Route</button> <button onclick="save()">Apply &amp; save</button> <span id=ok class=u></span></div>

<details class="p fold" open><summary>Discovered nodes</summary><label class=ck style="margin:0 0 6px"><input type=checkbox id=nd onchange="setND(this.checked)"> Show node details (long name, node report, DHCP)</label><div id=dv></div></details>
<details class="p fold" open><summary>Incoming Art-Net</summary><div style="text-align:right"><button class="sec s" onclick="snapAll()">Snapshot all</button></div><div id=rx></div></details>
<datalist id=fpl><option value=0><option value=10><option value=20><option value=25><option value=30><option value=40><option value=44></datalist>
<datalist id=dvl></datalist><datalist id=ifl></datalist>
<script>
const $=i=>document.getElementById(i);
const UF=()=>{try{return localStorage.getItem('artnetUF')||'flat0'}catch(e){return 'flat0'}};
const fmtU=n=>{n=+n;const f=UF();return f=='nsu'?((n>>8)&127)+':'+((n>>4)&15)+':'+(n&15):f=='flat1'?String(n+1):String(n)};
const fmtUs=a=>a.map(fmtU).join(', ');
const parseU=t=>{t=String(t).trim();const m=t.match(/^(\d+)\s*[:.\/-]\s*(\d+)\s*[:.\/-]\s*(\d+)$/);
 if(m){const a=+m[1],b=+m[2],c=+m[3];return(a>127||b>15||c>15)?NaN:(a<<8)|(b<<4)|c}
 if(!/^\d+$/.test(t))return NaN;const v=+t-(UF()=='flat1'?1:0);return(v<0||v>32767)?NaN:v};
const who=(ip,n)=>n?n+' ('+ip+')':ip;
let routeOpen=[],routes=[],devs=[],ifaces=['0.0.0.0','127.0.0.1'],devSig='',rxSig='',presetSig='',presets=[],player=null;
const esc=t=>String(t).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const setH=(id,h)=>{const e=$(id);if(e.dataset.h!==h){e.dataset.h=h;e.innerHTML=h}};
const linkBadge=d=>{
 if(!d.link||!d.online)return '';
 if(d.link=='WiFi'){
  const b=d.bars==null?0:d.bars,cls=(b<=1||(d.rssi!=null&&d.rssi<-80))?'bad':b==2?'w2':'gr';
  return '<span class="'+cls+'" title="Wi-Fi signal">\u21c5 WiFi '+(d.rssi!=null?d.rssi+' dBm ':'')+'\u25CF'.repeat(b)+'\u25CB'.repeat(Math.max(0,4-b))+'</span>'}
 if(d.link=='ETH')return '<span class=gr>\u2194 Ethernet</span>';
 if(d.link=='AP')return '<span class=w2>AP (own network)</span>';
 return '<span class=bad>no link</span>'};
const ifOpts=cur=>(ifaces.includes(cur)?ifaces:[...ifaces,cur]).map(v=>`<option value="${v}" ${v==cur?'selected':''}>${v=='0.0.0.0'?'0.0.0.0 (any interface)':v}</option>`).join('')+'<option value="__custom">Other IP\u2026</option>';
function setIf(i,el){let v=el.value;if(v=='__custom'){v=(prompt('Source interface IP (e.g. 2.0.0.1)',routes[i].src_ip)||'').trim();if(!v){el.innerHTML=ifOpts(routes[i].src_ip);return}}routes[i].src_ip=v;el.innerHTML=ifOpts(v)}
const card=(r,i)=>`<div class=p><h2><span class=d id=d${i}></span><input class=t size="${Math.max(6,(r.name||'Route '+(i+1)).length)}" oninput="this.size=Math.max(6,this.value.length||this.placeholder.length)" placeholder="Route ${i+1}" title="Rename route" value="${(r.name||'').replace(/"/g,'&quot;')}" onchange="routes[${i}].name=this.value.trim()"> <span class=u id=m${i}></span>
</h2>
<div class=u id=nm${i} style="margin-bottom:4px"></div>
<div class=u id=st${i} style="margin-bottom:6px;display:flex;gap:16px;flex-wrap:wrap"></div>
<div class=r><div><span class=n id=i${i}>0</span><span class=u>in packets/s</span></div>
<div><span class=n id=o${i}>0</span><span class=u>out packets/s</span></div>
<div><span class=n id=c${i} style="font-size:20px;margin-top:14px">0</span><span class=u>sent total</span></div>
<span class=bs style="align-self:center"><label class=ck style="margin:0"><input type=checkbox ${r.enabled?'checked':''} onchange="routes[${i}].enabled=this.checked"> On</label><a class=s href="/viewer?out=${i}" target=_blank rel=noopener title="See what is really sent to the device">View output</a><a class=s id=w${i} target=_blank rel=noopener style="display:none">Web UI \u2197</a><button class="sec s" onclick="routes.splice(${i},1);routeOpen.splice(${i},1);render()">Remove</button></span></div>
<details class=rs ${routeOpen[i]?'open':''} ontoggle="routeOpen[${i}]=this.open"><summary>Route settings</summary>
<label>Source interface<select class=w id=si${i} onchange="setIf(${i},this)">${ifOpts(r.src_ip)}</select></label>
<label>In universe<span class=sp><input class=un value="${fmtU(r.src_universe)}" onchange="setU(${i},'src_universe',this)" onkeydown="keyU(event,${i},'src_universe',this)"><span class=ar><button type=button tabindex=-1 onclick="stepU(${i},'src_universe',1,this)">&#9650;</button><button type=button tabindex=-1 onclick="stepU(${i},'src_universe',-1,this)">&#9660;</button></span></span></label>
<label>Destination IP<input class=w id=di${i} list=dvl value="${r.dst_ip}" onchange="routes[${i}].dst_ip=this.value.trim()"></label>
<label>Out universe<span class=sp><input class=un value="${fmtU(r.dst_universe)}" onchange="setU(${i},'dst_universe',this)" onkeydown="keyU(event,${i},'dst_universe',this)"><span class=ar><button type=button tabindex=-1 onclick="stepU(${i},'dst_universe',1,this)">&#9650;</button><button type=button tabindex=-1 onclick="stepU(${i},'dst_universe',-1,this)">&#9660;</button></span></span></label>
<label>Follow device<select class=w id=fw${i} style="width:130px" title="Keep this route on the device even if its IP changes (Wi-Fi / Ethernet / DHCP)" onchange="setFollow(${i},this.value)"><option value="">off (fixed IP)</option><option value="name" ${r.follow=='name'?'selected':''}>by name</option><option value="mac" ${r.follow=='mac'?'selected':''}>by MAC</option></select></label>
<label>Source device<select class=w id=sd${i} style="width:150px" title="Take this route's input from one sender only" onchange="routes[${i}].src_device=this.value">${devOpts(r)}</select></label>
<label>Output fps (0 = as received)<input type=number min=0 max=200 list=fpl value="${r.fps||0}" onchange="routes[${i}].fps=Math.max(0,+this.value||0)"></label><br>
<label class=ck><input type=checkbox ${r.cap!==false?'checked':''} onchange="routes[${i}].cap=this.checked"> Limit only: follow the input rate if it is lower (fps = maximum)</label><br>
<label class=ck><input type=checkbox ${r.playback!==false?'checked':''} onchange="routes[${i}].playback=this.checked"> Let presets and recordings drive this route</label></details></div>`;
function render(){$('routes').innerHTML=routes.map(card).join('')||'<div class="p dim">No routes yet. Add one, or use "+ route" on a discovered node.</div>'}
function add(){routes.push({name:'',enabled:true,src_ip:routes.length?routes[routes.length-1].src_ip:'0.0.0.0',src_universe:0,dst_ip:'192.168.1.200',dst_universe:0,cap:true,playback:true,fps:0});routeOpen[routes.length-1]=true;render()}
function addFrom(i){const d=devs[i];routes.push({name:d.name,enabled:true,src_ip:routes.length?routes[routes.length-1].src_ip:'0.0.0.0',src_universe:0,dst_ip:d.ip,dst_name:d.name,dst_universe:d.addr,cap:true,playback:true,fps:0});routeOpen[routes.length-1]=true;render();window.scrollTo(0,document.body.scrollHeight*0)}
const sp=id=>$(id).value.split(',');
let lastUF=UF(),rxAll=[];
const devOpts=r=>{const nm={};rxAll.forEach(x=>x.senders.forEach(z=>{if(z.name)nm[z.src]=z.name}));const seen=[...new Set(rxAll.filter(x=>x.iface==r.src_ip&&x.uni==r.src_universe).flatMap(x=>x.senders.map(z=>z.src)))].sort();
 const cur=r.src_device||'',list=cur&&!seen.includes(cur)?[...seen,cur]:seen;
 return '<option value="">any device</option>'+list.map(v=>'<option value="'+v+'" '+(v==cur?'selected':'')+'>'+esc(who(v,nm[v]))+(seen.includes(v)?'':' (not seen)')+'</option>').join('')};
function setU(i,k,el){const v=parseU(el.value);if(isNaN(v)){alert('Invalid universe. Use '+(UF()=='nsu'?'Net:Sub:Uni, e.g. 0:0:1':'a number')+' (Net:Sub:Uni is accepted too).');el.value=fmtU(routes[i][k]);return}routes[i][k]=v;el.value=fmtU(v)}
function setFollow(i,mode){
 const r=routes[i];if(!mode){r.follow='';r.follow_key='';return}
 const d=devs.find(x=>x.ip==r.dst_ip);
 if(!d){alert('This IP is not a discovered node yet. Wait until the device appears in "Discovered nodes" (or add the route with "+ route" there).');$('fw'+i).value=r.follow||'';return}
 if(mode=='mac'&&(!d.mac||d.mac=='00:00:00:00:00:00')){alert('This node reports no MAC address: use "by name".');$('fw'+i).value=r.follow||'';return}
 const same=devs.filter(x=>x.ip!=r.dst_ip&&x.name==d.name);
 if(mode=='name'&&same.length&&!confirm('Another node is called "'+d.name+'" too ('+[...new Set(same.map(x=>x.ip))].join(', ')+').\nOK = it is the same device on another connection. Cancel = they are different boards (then use "by MAC").')){$('fw'+i).value=r.follow||'';return}
 r.follow=mode;r.follow_key=mode=='mac'?d.mac:d.name}
const ND=()=>{try{return localStorage.getItem('artnetND')!=='0'}catch(e){return true}};
function setND(v){try{localStorage.setItem('artnetND',v?'1':'0')}catch(e){}}
function stepU(i,k,d,btn){const el=btn.closest('.sp').querySelector('input'),p=parseU(el.value),b=isNaN(p)?routes[i][k]:p,v=Math.min(32767,Math.max(0,b+d));routes[i][k]=v;el.value=fmtU(v)}
function keyU(e,i,k,el){if(e.key!=='ArrowUp'&&e.key!=='ArrowDown')return;e.preventDefault();const p=parseU(el.value),b=isNaN(p)?routes[i][k]:p,d=(e.key=='ArrowUp'?1:-1)*(e.shiftKey?16:1),v=Math.min(32767,Math.max(0,b+d));routes[i][k]=v;el.value=fmtU(v)}
async function pcall(body){const r=await(await fetch('/api/preset',{method:'POST',body:JSON.stringify(body)})).json();if(!r.ok)alert(r.error);return r}
function snapAll(){const n=prompt('Preset name','Snapshot '+new Date().toLocaleTimeString());if(n!==null)pcall({action:'create',name:n})}
const mmss=ms=>{ms=Math.max(0,Math.round(ms/1000));return Math.floor(ms/60)+':'+String(ms%60).padStart(2,'0')};
function updBan(p){const b=$('ban');b.style.display=p?'':'none';if(!p)return;
 $('banH').textContent=p.kind=='recording'?'Recording playing: ':'Preset playing: ';$('banN').textContent=p.name;
 $('banU').textContent=bt(p)+' \u00b7 '+p.fps+' fps'+(p.kind=='recording'?' \u00b7 '+mmss(p.pos)+' / '+mmss(p.dur)+(p.loop?' \u00b7 loop':''):'')+(p.error?' \u00b7 '+p.error:'')}
const bt=p=>p.override?'replacing live input on universes '+fmtUs(p.unis):(p.covers.length?'live input missing \u2192 playing universes '+fmtUs(p.covers):'standby: live input present, preset takes over if it disappears');
const plStop=()=>pcall({action:'stop'});
async function save(){
 const body={routes};
 const r=await(await fetch('/api/config',{method:'POST',body:JSON.stringify(body)})).json();
 routes=r.cfg.routes;render();
 $('ok').textContent=r.errors.length?'Errors: '+r.errors.join('; '):'Saved';setTimeout(()=>$('ok').textContent='',4000)}
async function poll(){try{
 const s=await(await fetch('/api/state')).json();
 rxAll=s.rx;s.cfg.routes.forEach((cr,i)=>{const lr=routes[i];if(!lr||!cr.follow)return;lr.follow_last=cr.follow_last;if(lr.dst_ip!==cr.dst_ip){lr.dst_ip=cr.dst_ip;const el=$('di'+i);if(el&&document.activeElement!==el)el.value=cr.dst_ip}});
 routes.forEach((r,i)=>{const el=$('sd'+i);if(!el||document.activeElement===el)return;const h=devOpts(r);if(el.dataset.h!==h){el.dataset.h=h;el.innerHTML=h}});
 if(UF()!==lastUF){lastUF=UF();rxSig=presetSig=devSig='';render()}
 $('hdr').textContent='listening on '+(s.listening.join(', ')||'nothing');
 s.tx.forEach((t,i)=>{const r=routes[i];if(!r||!$('i'+i))return;
  $('i'+i).textContent=t.in;$('o'+i).textContent=t.out;
  $('c'+i).innerHTML=t.count+(t.errors?' <span class=bad>(errors '+t.errors+')</span>':'');
  const scanOn=s.cfg.scan!==false;
  const k=devs.filter(d=>d.ip==r.dst_ip),m=scanOn?k.filter(d=>d.online):k;   // m = nodes currently online
  const ex=m.find(d=>d.addr==r.dst_universe),nm=$('nm'+i),w=$('w'+i);
  if(k.length)r.dst_name=k[0].name;
  if(ex)nm.innerHTML='<b>'+ex.name+'</b> \u00b7 port #'+ex.bind+' '+ex.mode+' '+fmtU(ex.addr);
  else if(m.length)nm.innerHTML='<b>'+m[0].name+'</b> <span class=w2>\u2014 no port with universe '+fmtU(r.dst_universe)+' on this node (has: '+fmtUs(m.map(d=>d.addr))+')</span>';
  else if(k.length)nm.innerHTML='<b>'+k[0].name+'</b> <span class=bad>offline, last seen '+Math.round(Math.min(...k.map(d=>d.age)))+' s ago</span>';
  else nm.innerHTML=r.dst_name?'<b>'+r.dst_name+'</b> <span class=u>(offline / not discovered)</span>':'<span class=u>not discovered</span>';
  if(m.length){const lb=linkBadge(m[0]);if(lb)nm.innerHTML+=' &middot; '+lb}
  if(r.follow&&r.follow_key){const fl=r.follow_last||{},mins=fl.t?Math.round((Date.now()/1000-fl.t)/60):null;
   nm.innerHTML+=' <span class=u>\u21bb follows '+esc(r.follow_key)+(fl.from&&mins!==null&&mins<1440?' \u00b7 moved from '+fl.from+' '+(mins<1?'just now':mins+' min ago'):'')+'</span>'}
  if(/^\d+\.\d+\.\d+\.\d+$/.test(r.dst_ip)){w.href='http://'+r.dst_ip+'/';w.style.display=''}else w.style.display='none';
  const en=r.enabled;
  const pl=s.player&&r.playback!==false&&s.player.covers.includes(r.src_universe);
  const inSt=!en?'':(t.in>0||pl)?'on':'err',inTx=!en?'disabled':pl?'preset: '+esc(s.player.name)+(t.in>0&&!s.player.override?' + live '+t.in+'/s':''):t.in>0?t.in+'/s':'no Art-Net on '+r.src_ip+' u'+fmtU(r.src_universe);
  let outSt='',outTx;
  if(!en)outTx='disabled';
  else if(t.errors&&t.out==0){outSt='err';outTx='send errors'}
  else if(ex){outSt=t.out>0?'on':'';outTx=t.out>0?'node online':'node online, no data'}
  else if(m.length){outSt='err';outTx='universe '+fmtU(r.dst_universe)+' not on node'}
  else if(k.length){outSt='err';outTx='node offline'}
  else if(scanOn){outSt='err';outTx='node not found'}
  else{outSt=t.out>0?'on':'';outTx=t.out>0?'sending (node check off)':'node check off'}
  $('st'+i).innerHTML=`<span class=st><i class="d ${inSt}"></i>IN: ${inTx}</span><span class=st><i class="d ${outSt}"></i>OUT: ${outTx}</span>`;
  $('d'+i).className='d'+(!en?'':(inSt=='err'||outSt=='err')?' err':t.out>0?' on':'');
  $('m'+i).textContent=r.src_ip+' u'+fmtU(r.src_universe)+' \u2192 '+r.dst_ip+' u'+fmtU(r.dst_universe)+' \u00b7 '+(r.fps?(r.cap!==false?'max ':'')+r.fps+' fps':'as received')});
 devs=s.devices;
const sig=devs.map(d=>d.ip+'/'+d.bind+'/'+d.name+'/'+d.mode+'/'+d.addr+(d.dup?'/dup':'')).join('|')+UF();
 if(sig!==devSig){devSig=sig;$('dv').innerHTML=devs.map((d,i)=>d.dup?'':`<div class=row id=dr${i}><i class=d id=dd${i}></i><b>${d.name}</b><span>${d.ip}</span><span class=g>#${d.bind} ${d.mode} ${fmtU(d.addr)} \u00b7 <span id=da${i}></span></span><span id=dl${i} class=u></span><span class=bs><a class=s href="http://${d.ip}/" target=_blank rel=noopener>Web UI \u2197</a>${d.mode=='OUT'?`<button class="sec s" onclick="addFrom(${i})">+ route</button>`:''}</span><span class=u id=dn${i} style="flex-basis:100%;display:none"></span></div>`).join('')||'<span class=u>no nodes found yet</span>'}
 devs.forEach((d,i)=>{const e=$('dd'+i);if(!e)return;const dl=$('dl'+i);if(dl)dl.innerHTML=linkBadge(d);e.className='d '+(d.online?'on':'err');$('dr'+i).style.opacity=d.online?'':'.5';const da=$('da'+i);da.textContent=Math.round(d.age)+'s'+(d.via=='ping'?' \u00b7 ping':'')+(d.every?' \u00b7 every '+Math.max(1,Math.round(d.every))+'s':'');da.title='Last seen '+Math.round(d.age)+' s ago'+(d.via=='ping'?'; answers ping but not ArtPoll':'')+(d.every?'; announces itself about every '+d.every+' s':'');
  const dn=$('dn'+i);if(dn){const pp=[];if(ND()){if(d.long&&d.long!==d.name)pp.push(d.long);if(d.report)pp.push(d.report);if(d.dhcp!==null&&d.dhcp!==undefined)pp.push(d.dhcp?'DHCP':'static IP')}dn.textContent=pp.join(' \u00b7 ');dn.style.display=pp.length?'':'none'}});
 setH('dvl',[...new Map(devs.map(d=>[d.ip,d.name])).entries()].map(([ip,n])=>`<option value="${ip}" label="${n}">`).join(''));
 if(JSON.stringify(s.ifaces)!==JSON.stringify(ifaces)&&!(document.activeElement&&document.activeElement.tagName=='SELECT')){ifaces=s.ifaces;routes.forEach((r,i)=>{const el=$('si'+i);if(el)el.innerHTML=ifOpts(r.src_ip)})}
 const rows=[];s.rx.forEach(x=>{if(x.senders.length>1){rows.push({hdr:1,iface:x.iface,uni:x.uni,n:x.senders.length,age:x.age});
  x.senders.forEach(z=>rows.push({sub:1,iface:x.iface,uni:x.uni,src:z.src,name:z.name,ch:z.ch,fps:z.fps,count:z.count,age:z.age,view:z.src}))}
  else rows.push(Object.assign({view:''},x))});
 const rsig=rows.map(x=>(x.hdr?'H':'')+x.iface+'/'+x.uni+'/'+(x.src||'')+(x.name||'')+'/'+(x.n||x.view)).join('|')+UF();
 if(rsig!==rxSig){rxSig=rsig;$('rx').innerHTML=rows.map((x,i)=>x.hdr?`<div class=row><i class=d id=rd${i}></i><b>${x.iface} u${fmtU(x.uni)}</b><span class=w2 id=rs${i}></span></div>`
  :`<div class=row${x.sub?' style="border-top:0"':''}><i class=d id=rd${i}></i><b${x.sub?' style="visibility:hidden"':''}>${x.iface} u${fmtU(x.uni)}</b><span class=mid><span id=rs${i}></span><span class=g id=rc${i}></span></span><span id=rt${i}></span><span class=bs><a class=s href="/viewer?iface=${encodeURIComponent(x.iface)}&uni=${x.uni}${x.view?'&src='+encodeURIComponent(x.view):''}" target=_blank rel=noopener>View channels</a></span></div>`).join('')||'<span class=u>no data</span>'}
 rows.forEach((x,i)=>{const d=$('rd'+i);if(d)d.className='d '+(x.age<2?'on':'err');
  if(x.hdr){const h=$('rs'+i);h.textContent='⚠ '+x.n+' sources on one universe';return}
  $('rs'+i).textContent=who(x.src,x.name);$('rc'+i).textContent=x.ch.join(' ');const t=$('rt'+i);t.className=x.age<2?'':'bad';t.textContent=x.fps+'/s · '+x.count+' · '+x.age+'s'});
 presets=s.presets;player=s.player;updBan(s.player);
}catch(e){$('hdr').textContent='no connection'}setTimeout(poll,500)}
(async()=>{const s=await(await fetch('/api/state')).json();$('nd').checked=ND();ifaces=s.ifaces;routes=s.cfg.routes;
 render();poll()})();
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, body, ctype="application/json"):
        b = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(200)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(b)

    def _send_file(self, f, size, ctype, filename):
        ascii_name = re.sub(r"[^A-Za-z0-9._-]+", "_", filename) or "recording.zip"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(size))
        self.send_header("Content-Disposition", f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{quote(filename)}")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            self.wfile.write(chunk)
        f.close()

    def _is_local(self):
        return self.client_address[0] in ("127.0.0.1", "::1")

    def _auth_ok(self):
        """Other devices need the password (HTTP Basic, any user name) if one is set; this PC never does."""
        pw = cfg.get("web_password", "")
        if not pw or self._is_local():
            return True
        h = self.headers.get("Authorization", "")
        if h.startswith("Basic "):
            try:
                given = base64.b64decode(h[6:]).decode("utf-8").partition(":")[2]
            except Exception:
                given = ""
            return hmac.compare_digest(given.encode(), pw.encode())
        return False

    def _deny(self):
        self.send_response(401)
        self.send_header("WWW-Authenticate", 'Basic realm="Art-Net Router"')
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        if not self._auth_ok():
            return self._deny()
        u = urlparse(self.path)
        if u.path == "/favicon.ico":
            try:
                with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "artnet_router.ico"), "rb") as icon:
                    self._send(icon.read(), "image/x-icon")
            except OSError:
                self.send_error(404)
        elif u.path == "/api/state":
            st = state()
            st["web"]["local"] = self._is_local()
            self._send(json.dumps(st))
        elif u.path == "/api/dmx" and "route" in parse_qs(u.query):      # what is really being sent on a route
            try:
                idx = int(parse_qs(u.query)["route"][0])
            except ValueError:
                idx = -1
            now = time.time()
            with lock:
                routes_now = cfg["routes"]
                st = tx_stats.get(idx)
                if not 0 <= idx < len(routes_now):
                    res = {"error": "no such route"}
                else:
                    r = routes_now[idx]
                    res = {"label": r.get("name") or f"Route {idx + 1}", "dst": r["dst_ip"], "uni": r["dst_universe"]}
                    if st and st.frame:
                        res.update(ch=list(st.frame), fps=st.fps(now), age=round(now - st.last, 1), src=r["dst_ip"])
                    else:
                        res["error"] = "no data"
            self._send(json.dumps(res))
        elif u.path == "/api/dmx":
            q = parse_qs(u.query)
            try:
                key = (q.get("iface", [""])[0], int(q.get("uni", ["0"])[0]))
            except ValueError:
                key = ("", -1)
            now = time.time()
            who = q.get("src", [""])[0]
            with lock:
                st = rx_src.get((key[0], key[1], who)) if who else rx_stats.get(key)
                res = ({"ch": list(st.frame), "fps": st.fps(now), "age": round(now - st.last, 1), "src": st.src}
                       if st else {"error": "no data"})
            self._send(json.dumps(res))
        elif u.path == "/viewer":
            self._send(VIEWER, "text/html")
        elif u.path == "/presets":
            self._send(PRESETS_PAGE, "text/html")
        elif u.path == "/recorder":
            self._send(RECORDER_PAGE, "text/html")
        elif u.path == "/settings":
            self._send(SETTINGS_PAGE, "text/html")
        elif u.path == "/play":
            self._send(PLAY_PAGE, "text/html")
        elif u.path == "/api/recexport":
            q = parse_qs(u.query)
            rec = next((x for x in recordings if x["id"] == q.get("id", [""])[0]), None)
            if not rec or not os.path.exists(os.path.join(REC_DIR, rec_layers(rec)[0]["file"])):
                self._send(json.dumps({"error": "recording not found"}))
            else:
                f, size = rec_export(rec, q.get("music", ["0"])[0] == "1")
                self._send_file(f, size, "application/zip", re.sub(r"[^\w\- ]+", "_", rec["name"]).strip() + ".artnet-show.zip")
        elif u.path in ("/api/presetframe", "/api/presetdata"):
            q = parse_qs(u.query)
            pr = next((p for p in presets if p["id"] == q.get("id", [""])[0]), None)
            if not pr:
                self._send(json.dumps({"error": "preset not found"}))
            elif u.path == "/api/presetdata":
                self._send(json.dumps(pr))
            else:
                unis = sorted(int(k) for k in pr["frames"])
                try:
                    want = int(q.get("uni", ["0"])[0])
                except ValueError:
                    want = unis[0]
                if want not in unis:
                    want = unis[0]
                self._send(json.dumps({"ch": list(base64.b64decode(pr["frames"][str(want)])), "name": pr["name"],
                                       "unis": unis, "uni": want, "created": pr.get("created", "")}))
        elif u.path == "/api/netaddrs":
            addrs, err = list_addrs()
            self._send(json.dumps({"addrs": addrs, "error": err, "vips": cfg.get("virtual_ips", []),
                                   "vads": cfg.get("virtual_adapters", [])}))
        else:
            self._send(PAGE, "text/html")

    def do_POST(self):
        if not self._auth_ok():
            return self._deny()
        up = urlparse(self.path)
        if up.path == "/api/recimport":    # export zip, raw body
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                return self._send(json.dumps({"ok": False, "error": "only from this PC"}))
            n = int(self.headers.get("Content-Length", 0))
            if n > 700 * 1024 * 1024:
                return self._send(json.dumps({"ok": False, "error": "file too large"}))
            os.makedirs(REC_DIR, exist_ok=True)
            tmp = os.path.join(REC_DIR, f"import_{new_id()}.tmp")
            with open(tmp, "wb") as f:
                left = n
                while left > 0:
                    chunk = self.rfile.read(min(1 << 20, left))
                    if not chunk:
                        break
                    f.write(chunk)
                    left -= len(chunk)
            try:
                err, meta = rec_import(tmp)
            finally:
                os.remove(tmp)
            return self._send(json.dumps({"ok": not err, "error": err, "name": meta["name"] if meta else "",
                                          "recordings": rec_summaries()}))
        if up.path == "/api/upload":       # music file, raw body
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                return self._send(json.dumps({"ok": False, "error": "only from this PC"}))
            name = os.path.basename(parse_qs(up.query).get("name", ["music"])[0])
            n = int(self.headers.get("Content-Length", 0))
            if os.path.splitext(name)[1].lower() not in AUDIO_EXT:
                return self._send(json.dumps({"ok": False, "error": "unsupported file type (use mp3 or wav)"}))
            if n > 300 * 1024 * 1024:
                return self._send(json.dumps({"ok": False, "error": "file too large (limit 300 MB)"}))
            safe = re.sub(r"[^\w.\- ]", "_", name)[:80]
            os.makedirs(UPLOAD_DIR, exist_ok=True)
            fn = f"{new_id()}_{safe}"
            with open(os.path.join(UPLOAD_DIR, fn), "wb") as f:
                left = n
                while left > 0:
                    chunk = self.rfile.read(min(1 << 20, left))
                    if not chunk:
                        break
                    f.write(chunk)
                    left -= len(chunk)
            return self._send(json.dumps({"ok": True, "file": fn, "name": safe}))
        n = int(self.headers.get("Content-Length", 0))
        if self.path in ("/api/netaddr", "/api/netadapter"):
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                return self._send(json.dumps({"ok": False, "error": "only from this PC"}))
            try:
                fn = net_action if self.path == "/api/netaddr" else adapter_action
                res = fn(json.loads(self.rfile.read(n)))
            except Exception as e:
                res = {"ok": False, "error": str(e)}
            return self._send(json.dumps(res))
        if self.path == "/api/web":                  # access settings: only from this PC
            if not self._is_local():
                return self._send(json.dumps({"ok": False, "error": "only from this PC"}))
            try:
                req = json.loads(self.rfile.read(n))
                if "password" in req:
                    cfg["web_password"] = str(req["password"])[:100]
                    save_cfg()
                if req.get("lan") is not None and bool(req["lan"]) != (cfg.get("http_host") == "0.0.0.0"):
                    threading.Timer(0.4, set_lan_access, (bool(req["lan"]),)).start()   # after this reply has been sent
                res = {"ok": True, "web": dict(web_info(), lan=bool(req.get("lan", cfg.get("http_host") == "0.0.0.0")))}
            except Exception as e:
                res = {"ok": False, "error": str(e)}
            return self._send(json.dumps(res))
        if self.path == "/api/rec":
            try:
                res = rec_action(json.loads(self.rfile.read(n)))
            except Exception as e:
                res = {"ok": False, "error": str(e)}
            return self._send(json.dumps(res))
        if self.path == "/api/preset":
            try:
                res = preset_action(json.loads(self.rfile.read(n)))
            except Exception as e:
                res = {"ok": False, "error": str(e)}
            return self._send(json.dumps(res))
        if self.path != "/api/config":
            return self._send("{}")
        try:
            errs = apply(json.loads(self.rfile.read(n)))
        except Exception as e:
            errs = [f"bad config: {e}"]
        self._send(json.dumps(state(errs)))


# ---------------------------------------------------------------- autostart (Windows registry)
RUN_KEY = r"Software\Microsoft\Windows\CurrentVersion\Run"


def autostart_cmd():
    if FROZEN:
        return f'"{sys.executable}"'
    exe = sys.executable
    if exe.lower().endswith("python.exe"):
        exe = exe[:-10] + "pythonw.exe"       # no console window
    return f'"{exe}" "{os.path.abspath(__file__)}"'


def autostart_get():
    if os.name != "nt":
        return False
    import winreg
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, RUN_KEY) as k:
            winreg.QueryValueEx(k, APP_NAME)
            return True
    except OSError:
        return False


def autostart_set(on):
    if os.name != "nt":
        return
    import winreg
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, RUN_KEY, 0, winreg.KEY_SET_VALUE) as k:
        if on:
            winreg.SetValueEx(k, APP_NAME, 0, winreg.REG_SZ, autostart_cmd())
        else:
            try:
                winreg.DeleteValue(k, APP_NAME)
            except OSError:
                pass


def autostart_refresh():
    """If autostart is on but the exe/script was moved, point the entry at the current location."""
    if os.name == "nt" and autostart_get():
        autostart_set(True)


# ---------------------------------------------------------------- single instance
def single_instance():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", LOCK_PORT))
        s.listen(2)
    except OSError:
        try:   # another copy is running: just open its web UI
            c = socket.create_connection(("127.0.0.1", LOCK_PORT), 2)
            port = c.recv(16).decode().strip()
            c.close()
            if port.isdigit():
                webbrowser.open(f"http://127.0.0.1:{port}")
        except OSError:
            pass
        return None

    def serve():
        while True:
            try:
                c, _ = s.accept()
                c.sendall(str(WEB_PORT).encode())
                c.close()
            except OSError:
                break
    threading.Thread(target=serve, daemon=True).start()
    return s


# ---------------------------------------------------------------- tray icon
COLORS = {"ok": (240, 178, 50), "bad": (229, 100, 90), "off": (138, 151, 163)}


def make_icon(kind):
    from PIL import Image, ImageDraw
    img = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    d.ellipse((4, 4, 60, 60), fill=COLORS[kind] + (255,), outline=(20, 24, 29, 255), width=3)
    d.line([(18, 46), (32, 16), (46, 46)], fill=(20, 24, 29, 255), width=6, joint="curve")   # "A"
    d.line([(24, 36), (40, 36)], fill=(20, 24, 29, 255), width=5)
    return img


def run_tray(srv):
    import pystray

    def open_ui(icon=None, item=None):
        host = "127.0.0.1" if cfg.get("http_host") in ("0.0.0.0", "") else cfg["http_host"]
        webbrowser.open(f"http://{host}:{WEB_PORT}")

    def toggle_lan(icon, item):
        on = cfg.get("http_host") != "0.0.0.0"
        err = set_lan_access(on)
        try:
            if err:
                icon.notify(err, "Art-Net Router")
            elif on:
                urls = ", ".join(web_info()["urls"]) or f"port {WEB_PORT}"
                icon.notify(f"Other devices can open: {urls}", "Art-Net Router")
            else:
                icon.notify("Web interface is available on this PC only", "Art-Net Router")
        except Exception:
            pass

    def toggle_autostart(icon, item):
        autostart_set(not autostart_get())

    def open_folder(icon, item):
        if os.name == "nt":
            os.startfile(CFG_DIR)

    def quit_app(icon, item):
        icon.stop()

    menu = pystray.Menu(
        pystray.MenuItem("Open web UI", open_ui, default=True),
        pystray.MenuItem("Start with Windows", toggle_autostart, checked=lambda item: autostart_get(),
                         visible=os.name == "nt"),
        pystray.MenuItem("Allow access from other devices", toggle_lan, checked=lambda item: cfg.get("http_host") == "0.0.0.0"),
        pystray.MenuItem("Open config folder", open_folder, visible=os.name == "nt"),
        pystray.Menu.SEPARATOR,
        pystray.MenuItem("Quit", quit_app))
    icon = pystray.Icon(APP_NAME, make_icon("off"), "Art-Net Router", menu)

    def status_loop():
        last = None
        while True:
            time.sleep(1)
            try:
                st = state()
                pl = set(st["player"]["covers"]) if st.get("player") else set()
                act = [(t, r["src_universe"] in pl and r.get("playback", True)) for r, t in zip(st["cfg"]["routes"], st["tx"]) if r["enabled"]]
                if not act:
                    key, tip = "off", "Art-Net Router: no active routes"
                elif any(t["in"] == 0 and not p for t, p in act):
                    key, tip = "bad", f"Art-Net Router: no Art-Net on {sum(t['in'] == 0 and not p for t, p in act)} of {len(act)} routes"
                else:
                    key, tip = "ok", f"Art-Net Router: {len(act)} routes receiving"
                if (key, tip) != last:
                    last = (key, tip)
                    icon.icon, icon.title = make_icon(key), tip
            except Exception:
                pass
    threading.Thread(target=status_loop, daemon=True).start()
    icon.run()   # blocks until Quit


def main():
    global WEB_PORT
    if FROZEN or sys.stdout is None:   # windowed exe has no console: log to a file instead
        sys.stdout = sys.stderr = open(os.path.join(CFG_DIR, "artnet_router.log"), "w", buffering=1, encoding="utf-8")
    if single_instance() is None:
        return
    autostart_refresh()
    load_presets()
    load_recordings()
    if os.path.exists(CFG_PATH):
        with open(CFG_PATH, encoding="utf-8") as f:
            cfg.update(json.load(f))
    for r in cfg["routes"]:
        r.setdefault("fps", 0)
    for e in apply(cfg):
        print("Listen error:", e)
    threading.Thread(target=poll_loop, daemon=True).start()
    threading.Thread(target=ping_loop, daemon=True).start()
    threading.Thread(target=follow_loop, daemon=True).start()
    host, port = cfg["http_host"], cfg["http_port"]
    srv, err = open_web_server(host, port)
    if srv is None:
        raise SystemExit(f"Could not open any web port ({err}). Check antivirus/firewall.")
    WEB["srv"], WEB_PORT = srv, srv.server_address[1]
    print(f"Web UI: http://{host}:{WEB_PORT}")
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    tray = "--no-tray" not in sys.argv
    if tray:
        try:
            import pystray, PIL   # noqa: F401
        except ImportError:
            tray = False
    if not tray:
        try:
            threading.Event().wait()                 # the servers run in threads
        except KeyboardInterrupt:
            pass
        finish_recording()
        audio.stop()
        return
    run_tray(srv)
    finish_recording()
    audio.stop()
    os._exit(0)   # Quit from the tray: stop everything


if __name__ == "__main__":
    main()
