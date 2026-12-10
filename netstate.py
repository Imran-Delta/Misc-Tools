#!/usr/bin/env python3
"""
netstate.py — network transport detection. No files, no daemon.

Public API:
    get_netstate()  -> dict   {"transport", "iface", "local_ipv4", "updated_at"}
    get_transport() -> str    "wifi" | "cell" | "ethernet" | "unknown" | "error"
    get_ip()        -> str | None
    get_iface()     -> str | None

CLI:
    python netstate.py                  # full JSON
    python netstate.py --state          # just transport
    python netstate.py --ip             # just local IPv4
    python netstate.py --iface          # just interface name
"""

import argparse
import json
import platform
import subprocess
import time


CMD_TIMEOUT = 3.0
PS_TIMEOUT = 10.0                    # PowerShell starts slowly (Get-NetAdapter more so); 3 s misses on a busy PC and reads as "unknown"


# ─── shell helpers ─────────────────────────────────────────────────────
def _run(cmd, timeout=CMD_TIMEOUT):
    # Not subprocess.run: on Windows, after a timeout it waits for the pipes to close with no limit, and a child of the child
    # (PowerShell) can hold them open for good. Here the wait after the kill is bounded and the pipes are simply abandoned.
    try:
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
    except (FileNotFoundError, OSError):
        return None
    try:
        out, _ = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        try: p.kill()
        except OSError: pass
        try: p.communicate(timeout=2.0)
        except Exception: pass
        return None
    except OSError:
        return None
    if p.returncode != 0:
        return None
    return out.strip()


def _run_json(cmd, timeout=CMD_TIMEOUT):
    out = _run(cmd, timeout)
    if not out:
        return None
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return None


def _platform():
    s = platform.system()
    if s == "Windows": return "windows"
    if s == "Android": return "android"
    return "linux"


# ─── shared classification ─────────────────────────────────────────────
WIFI_PREFIXES  = ("wlan", "wlp", "wifi")
CELL_PREFIXES  = ("rmnet", "r_rmnet", "wwan", "ccmni")
ETH_PREFIXES   = ("eth", "enp", "eno", "enx", "usb")
VPN_PREFIXES   = ("tun", "tap", "wg")


def _classify_iface(name):
    n = name.lower()
    if n.startswith(WIFI_PREFIXES):  return "wifi"
    if n.startswith(CELL_PREFIXES):  return "cell"
    if n.startswith(ETH_PREFIXES):   return "ethernet"
    if n.startswith(VPN_PREFIXES):   return "vpn"
    return "unknown"


def _is_local_ip(ip):
    """Reject loopback and link-local. 100.64.0.0/10 is NOT rejected: carriers hand it to the cell link (CGNAT). Tailscale needs no rule here, its
    interface (tun*, tailscale*) is never classified as wifi, cell or ethernet, so it cannot be picked."""
    return not (ip.startswith("127.") or ip.startswith("169.254."))


# ─── android / linux ───────────────────────────────────────────────────
def _parse_ip_addr():
    """
    Parse `ip -o -4 addr show`.
    Return (wifi_iface, wifi_ip, cell_iface, cell_ip, all_ifaces).
    """
    out = _run(["ip", "-o", "-4", "addr", "show"])
    if not out:
        return None

    wifi_iface = wifi_ip = None
    cell_iface = cell_ip = None
    all_ifaces = {}

    for line in out.splitlines():
        parts = line.split()
        if len(parts) < 4:
            continue
        iface = parts[1]
        ip_cidr = parts[3]
        ip = ip_cidr.split("/")[0]

        if not _is_local_ip(ip):
            continue

        all_ifaces[iface] = ip

        cls = _classify_iface(iface)
        if cls == "wifi" and wifi_iface is None:
            wifi_iface, wifi_ip = iface, ip
        elif cls == "cell" and cell_iface is None:
            cell_iface, cell_ip = iface, ip

    return wifi_iface, wifi_ip, cell_iface, cell_ip, all_ifaces


def _android_linux():
    now = int(time.time())
    parsed = _parse_ip_addr()

    if parsed is None:
        return {"transport": "unknown", "iface": None,
                "local_ipv4": None, "updated_at": now}

    wifi_iface, wifi_ip, cell_iface, cell_ip, all_ifaces = parsed

    if wifi_iface and cell_iface:
        return {"transport": "error", "iface": None,
                "local_ipv4": None, "updated_at": now}

    if wifi_iface:
        return {"transport": "wifi", "iface": wifi_iface,
                "local_ipv4": wifi_ip, "updated_at": now}

    if cell_iface:
        return {"transport": "cell", "iface": cell_iface,
                "local_ipv4": cell_ip, "updated_at": now}

    # No wifi, no cell — check for ethernet
    for iface, ip in all_ifaces.items():
        if _classify_iface(iface) == "ethernet":
            return {"transport": "ethernet", "iface": iface,
                    "local_ipv4": ip, "updated_at": now}

    return {"transport": "unknown", "iface": None,
            "local_ipv4": None, "updated_at": now}


# ─── android fallback (termux) ─────────────────────────────────────────
def _termux_fallback():
    now = int(time.time())

    wifi = _run_json(["termux-wifi-connectioninfo"])
    if (wifi and wifi.get("bssid")
            and wifi.get("supplicant_state") == "COMPLETED"):
        return {"transport": "wifi", "iface": None,
                "local_ipv4": wifi.get("ip"), "updated_at": now}

    cell = _run_json(["termux-telephony-deviceinfo"])
    if cell and cell.get("data_state") == "connected":
        return {"transport": "cell", "iface": None,
                "local_ipv4": None, "updated_at": now}

    return None


# ─── windows ───────────────────────────────────────────────────────────
WIN_CLASSIFIERS = [
    (("remote ndis", "rndis", "ndis"),                    "cell"),
    (("wwan", "mobile broadband", "mobile"),              "cell"),
    (("tailscale", "wireguard", "openvpn", "tap-windows"),"vpn"),
    (("wireless", "wi-fi", "wifi", "802.11"),             "wifi"),
    (("bluetooth",),                                       "bluetooth"),
    (("hyper-v", "vmware", "virtualbox"),                  "virtual"),
    (("ethernet", "realtek pcie", "intel(r) ethernet",
      "broadcom netxtreme"),                               "ethernet"),
]


def _classify_windows_desc(desc):
    d = (desc or "").lower()
    for patterns, cls in WIN_CLASSIFIERS:
        for p in patterns:
            if p in d:
                return cls
    return "unknown"


def _windows():
    now = int(time.time())

    # The adapter Windows really sends default traffic through: lowest RouteMetric + InterfaceMetric (the route metric alone ties between
    # Wi-Fi and Ethernet), among adapters that are Up.
    ps = (
        "[Console]::OutputEncoding=[Text.Encoding]::UTF8; "
        "$up = Get-NetAdapter | Where-Object { $_.Status -eq 'Up' } | "
        "      Select-Object -ExpandProperty ifIndex; "
        "$r = Get-NetRoute -DestinationPrefix '0.0.0.0/0' -ErrorAction SilentlyContinue | "
        "     Where-Object { $_.ifIndex -in $up } | "
        "     ForEach-Object { "
        "       $im = (Get-NetIPInterface -InterfaceIndex $_.ifIndex -AddressFamily IPv4 "
        "              -ErrorAction SilentlyContinue).InterfaceMetric; "
        "       [pscustomobject]@{ ifIndex = $_.ifIndex; metric = $_.RouteMetric + $im } } | "
        "     Sort-Object metric | Select-Object -First 1; "
        "if ($r) { "
        "  $a = Get-NetAdapter -InterfaceIndex $r.ifIndex; "
        "  @{ name = $a.Name; desc = $a.InterfaceDescription; "
        "     ip = (Get-NetIPAddress -InterfaceIndex $r.ifIndex "
        "           -AddressFamily IPv4 -ErrorAction SilentlyContinue "
        "           | Select-Object -First 1 -ExpandProperty IPAddress) "
        "   } | ConvertTo-Json -Compress "
        "}"
    )
    data = _run_json(["powershell", "-NoProfile", "-Command", ps], PS_TIMEOUT)
    if not data:
        return {"transport": "unknown", "iface": None,
                "local_ipv4": None, "updated_at": now}

    desc  = data.get("desc", "")
    name  = data.get("name")
    ip    = data.get("ip")

    cls = _classify_windows_desc(desc)

    # A VPN carries the default route and hides the physical link: unknown (which is not treated as metered)
    if cls == "vpn":
        cls = "unknown"

    return {"transport": cls, "iface": name,
            "local_ipv4": ip, "updated_at": now}


# ─── public API ────────────────────────────────────────────────────────
def get_netstate():
    p = _platform()
    if p == "windows": return _windows()

    # android or linux
    state = _android_linux()
    if state["transport"] == "unknown" and p == "android":
        fallback = _termux_fallback()
        if fallback is not None:
            return fallback
    return state


def get_transport():
    return get_netstate().get("transport", "unknown")


def get_ip():
    return get_netstate().get("local_ipv4")


def get_iface():
    return get_netstate().get("iface")


# ─── CLI ───────────────────────────────────────────────────────────────
def _main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--state", action="store_true",
                   help="print only the transport string")
    g.add_argument("--ip", action="store_true",
                   help="print only the local IPv4")
    g.add_argument("--iface", action="store_true",
                   help="print only the interface name")
    args = ap.parse_args()

    state = get_netstate()

    if args.state:
        print(state.get("transport", "unknown"))
    elif args.ip:
        ip = state.get("local_ipv4")
        print(ip if ip else "")
    elif args.iface:
        iface = state.get("iface")
        print(iface if iface else "")
    else:
        print(json.dumps(state, separators=(",", ":")))


if __name__ == "__main__":
    _main()