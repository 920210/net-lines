#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
URnetwork 干净线路 自动采集脚本（无界面 / 纯标准库 / Windows + Linux 通用）

流程：
  1. 读取 accounts.seed.json 里的账号（api_key 或 seedphrase）
  2. 按 config.json 的 regions 分配账号（轮询或 account_regions 指定）
  3. 每个账号：登录 -> 检查现有 client -> 采样 my-ip-info + ip-api 判定
       CLEAN 且国家匹配 -> 保留
       否则 -> 删旧 client -> auth-client 指定 location_id 重抽 -> 再验证（最多 attempts 次）
  4. 并发执行（workers，默认 4）
  5. 每轮输出 Clash/mihomo 配置 yaml + 纯文本列表到 feed/
  6. 循环运行，间隔 interval_minutes（或 --once 只跑一轮）

用法：
  python ur_auto_collect.py --once
  python ur_auto_collect.py               # 按 config 循环
  python ur_auto_collect.py --recheck     # 强制复检现有线路，不通过就重抽
"""
import argparse
import concurrent.futures
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

API = "https://api.bringyour.com"
LOCK = threading.Lock()
STOP = threading.Event()


def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def utc_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# 日志
# ---------------------------------------------------------------------------
class Logger:
    def __init__(self, path):
        self.path = path
        if path:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.lock = threading.Lock()

    def __call__(self, msg):
        line = f"[{now_str()}] {msg}"
        with self.lock:
            print(line, flush=True)
            if self.path:
                try:
                    with open(self.path, "a", encoding="utf-8") as f:
                        f.write(line + "\n")
                except OSError:
                    pass


# ---------------------------------------------------------------------------
# HTTP（直连，不走系统代理）
# ---------------------------------------------------------------------------
DIRECT = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http_json(method, path, token=None, body=None, timeout=30, retries=3):
    url = path if path.startswith("http") else API + path
    headers = {"Accept": "application/json", "User-Agent": "ur-auto-collect/1.0"}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = "Bearer " + token

    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            with DIRECT.open(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", "ignore")
                try:
                    return resp.status, json.loads(raw) if raw else {}
                except json.JSONDecodeError:
                    return resp.status, raw
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "ignore")
            if e.code == 429:
                ra = e.headers.get("Retry-After")
                try:
                    wait = int(ra) if ra else 30
                except ValueError:
                    wait = 30
                if wait <= 180 and attempt < retries - 1:
                    time.sleep(wait)
                    last_err = f"HTTP 429 retry-after={wait}"
                    continue
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                parsed = raw
            return e.code, parsed
        except Exception as e:  # noqa: BLE001
            last_err = str(e)
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"request failed {method} {url}: {last_err}")


# ---------------------------------------------------------------------------
# URnetwork API
# ---------------------------------------------------------------------------
def auth_token(acc):
    """api_key 账号直接用 key 作为 Bearer；老式 seedphrase 账号走 /auth/login。"""
    key = (acc.get("api_key") or "").strip()
    if key:
        return key, acc.get("network_name", "")
    jwt, net_name = login(acc["seedphrase"])
    return jwt, net_name


def login(seedphrase):
    code, r = http_json("POST", "/auth/login", body={"seedphrase": seedphrase, "result_errors": True})
    if code < 200 or code >= 300 or not isinstance(r, dict):
        raise RuntimeError(f"login http {code}: {str(r)[:200]}")
    jwt = ((r.get("network") or {}).get("by_jwt") or "").strip()
    if not jwt:
        raise RuntimeError(f"login: no by_jwt: {str(r)[:200]}")
    return jwt, (r.get("network") or {}).get("network_name", "")


def fetch_locations():
    code, r = http_json("GET", "/network/provider-locations", timeout=30)
    if code < 200 or code >= 300:
        raise RuntimeError(f"provider-locations http {code}: {str(r)[:200]}")
    locs = r.get("locations", []) if isinstance(r, dict) else []
    out = {}
    for l in locs:
        cc = str(l.get("country_code", "")).strip().lower()
        if cc:
            out[cc] = {
                "location_id": l.get("location_id", ""),
                "name": l.get("name", ""),
                "provider_count": l.get("provider_count", 0),
                "stable": l.get("stable", False),
            }
    return out


def get_clients(jwt):
    code, r = http_json("GET", "/network/proxies", token=jwt)
    if code < 200 or code >= 300:
        raise RuntimeError(f"proxies http {code}: {str(r)[:200]}")
    if isinstance(r, dict):
        return r.get("clients") or []
    return []


def remove_client(jwt, client_id):
    code, r = http_json("POST", "/network/remove-client", token=jwt, body={"client_id": client_id})
    if code < 200 or code >= 300:
        raise RuntimeError(f"remove-client http {code}: {str(r)[:200]}")


class ClientLimitError(RuntimeError):
    pass


def create_client(jwt, location_id, desc, provider_id=None):
    loc = {"location_id": location_id}
    if provider_id:
        loc = {"client_id": provider_id, "location_id": location_id, "best_available": False}
    body = {
        "device_spec": "linux",
        "description": desc,
        "proxy_config": {
            "initial_device_state": {
                "location": {
                    "connect_location_id": loc,
                }
            }
        },
    }
    code, r = http_json("POST", "/network/auth-client", token=jwt, body=body, timeout=45)
    if code < 200 or code >= 300:
        msg = str(r)[:200]
        if "client_limit_exceeded" in msg:
            raise ClientLimitError(msg)
        raise RuntimeError(f"auth-client http {code}: {msg}")
    if not isinstance(r, dict):
        raise RuntimeError(f"auth-client unexpected response: {str(r)[:200]}")
    if isinstance(r.get("error"), dict) and r["error"].get("client_limit_exceeded"):
        raise ClientLimitError(str(r["error"])[:200])
    pc = r.get("proxy_config_result") or {}
    url = pc.get("https_proxy_url") or ""
    cid = r.get("client_id") or pc.get("client_id") or ""
    if not url or not cid:
        raise RuntimeError(f"auth-client missing fields: {str(r)[:250]}")
    return cid, url


def wait_clients_gone(jwt, timeout=45):
    """删完 client 后，UR 服务端释放名额有延迟；必须等列表清空再创建下一个。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if not get_clients(jwt):
                return True
        except Exception:
            pass
        time.sleep(2)
    try:
        return not get_clients(jwt)
    except Exception:
        return False


def remove_all_clients(jwt, timeout=45):
    for _ in range(3):
        try:
            clients = get_clients(jwt)
        except Exception:
            time.sleep(2)
            continue
        if not clients:
            return True
        for c in clients:
            cid = c.get("client_id")
            if cid:
                try:
                    remove_client(jwt, cid)
                except Exception:
                    pass
        if wait_clients_gone(jwt, timeout):
            return True
        time.sleep(2)
    return not get_clients(jwt)


HUB_CITY_KEYWORDS = [
    "fremont", "ashburn", "san jose", "seattle", "new york", "newark", "jersey city",
    "secaucus", "weehawken", "santa clara", "sunnyvale", "mountain view", "palo alto",
    "redwood city", "menlo park", "san francisco", "sterling", "reston", "herndon",
    "manassas", "chantilly", "fairfax", "culpeper", "leesburg", "tysons", "vienna",
    "boardman", "prineville", "the dalles", "washington", "frankfurt", "amsterdam",
    "london", "singapore", "tokyo", "hong kong", "lisbon", "paris",
]


def find_providers(jwt, location_id, count=30, exclude=None):
    body = {
        "specs": [{"location_id": location_id, "best_available": True}],
        "count": count,
        "force_count": False,
        "exclude_client_ids": exclude or [],
        "rank_mode": "quality",
        "force_minimum": False,
    }
    code, r = http_json("POST", "/network/find-providers2", token=jwt, body=body, timeout=45)
    if code < 200 or code >= 300 or not isinstance(r, dict):
        return []
    return r.get("providers") or []


def rank_providers(providers):
    def key(p):
        city = str((p.get("location") or {}).get("city", "")).lower()
        is_hub = any(k in city for k in HUB_CITY_KEYWORDS)
        tier = int(p.get("tier") or 0)
        return (1 if is_hub else 0, -tier, city)
    return sorted(providers, key=key)


def wait_proxy_ready(proxy_url, timeout=25):
    """新建代理后等待边缘就绪：能成功通过代理拿到 my-ip-info。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if sample_via_proxy(proxy_url):
            return True
        time.sleep(3)
    return False


# ---------------------------------------------------------------------------
# 采样与验证
# ---------------------------------------------------------------------------
CURL = shutil.which("curl") or ("curl.exe" if os.name == "nt" else "curl")


def sample_via_proxy(proxy_url, timeout=25):
    """通过 UR https 代理请求 my-ip-info，返回 (ip, city, country_code, asn_org)。"""
    cmd = [
        CURL, "-sS", "--max-time", str(timeout),
        "-x", proxy_url,
        "-H", "Accept: application/json",
        API + "/my-ip-info",
    ]
    kwargs = {"capture_output": True, "timeout": timeout + 10}
    if os.name == "nt":
        kwargs["creationflags"] = 0x08000000  # CREATE_NO_WINDOW
    try:
        p = subprocess.run(cmd, **kwargs)
    except Exception:
        return None
    if p.returncode != 0:
        return None
    try:
        data = json.loads(p.stdout.decode("utf-8", "ignore"))
    except json.JSONDecodeError:
        return None
    info = data.get("info") or data
    ip = info.get("ip") or ""
    if not ip:
        return None
    loc = info.get("location") or {}
    country = loc.get("country") or {}
    cc = country.get("code") or loc.get("country_code") or ""
    city = loc.get("city") or ""
    org = ((info.get("asn") or {}).get("organization")) or ""
    return {"ip": ip, "city": city, "country_code": str(cc).lower(), "org": org}


def ip_api_lookup(ip):
    url = "http://ip-api.com/json/" + urllib.parse.quote(ip) + \
          "?fields=status,message,country,countryCode,regionName,city,isp,org,as,proxy,hosting,mobile"
    try:
        code, r = http_json("GET", url, timeout=15, retries=2)
    except Exception:
        return None
    if code != 200 or not isinstance(r, dict) or r.get("status") != "success":
        return None
    return {
        "country_code": str(r.get("countryCode") or "").lower(),
        "city": r.get("city") or "",
        "isp": r.get("isp") or "",
        "proxy": bool(r.get("proxy")),
        "hosting": bool(r.get("hosting")),
        "mobile": bool(r.get("mobile")),
    }


def norm_cc(cc):
    cc = (cc or "").strip().lower()
    return {"uk": "gb"}.get(cc, cc)


def verify_proxy(proxy_url, target_cc, samples=3):
    """多次采样验证：非代理、非机房、非机房、国家匹配、IP 稳定 => CLEAN。"""
    results = []
    for i in range(max(1, samples)):
        s = sample_via_proxy(proxy_url)
        if not s:
            results.append({"ok": False, "reason": "sample_failed"})
            continue
        fl = ip_api_lookup(s["ip"])
        if not fl:
            results.append({"ok": False, "ip": s["ip"], "reason": "ip_api_failed"})
            continue
        cc = norm_cc(fl["country_code"] or s["country_code"])
        matched = cc == norm_cc(target_cc)
        clean = (not fl["proxy"]) and (not fl["hosting"])
        results.append({
            "ok": bool(clean and matched),
            "ip": s["ip"],
            "city": fl["city"] or s["city"],
            "country_code": cc,
            "isp": fl["isp"] or s["org"],
            "proxy": fl["proxy"],
            "hosting": fl["hosting"],
            "mobile": fl["mobile"],
            "matched": matched,
            "clean": clean,
            "reason": "" if (clean and matched) else ("wrong_region" if not matched else ("hosting" if fl["hosting"] else "proxy_flag")),
        })
        if i < samples - 1:
            time.sleep(1.0)

    good = [r for r in results if r.get("ok")]
    ips = [r.get("ip") for r in results if r.get("ip")]
    ip_stable = len(set(ips)) <= 1 if len(ips) > 1 else True
    first = next((r for r in results if r.get("ip")), {})

    if len(good) == len(results) and len(good) > 0:
        if ip_stable:
            verdict = "CLEAN"
        else:
            verdict = "MIXED"  # 出口 IP 不稳定
            first = dict(first, reason="ip_unstable")
    elif len(good) > 0:
        verdict = "MIXED"
    elif any(r.get("hosting") for r in results):
        verdict = "HOST"
    elif any(r.get("proxy") for r in results):
        verdict = "PROXY"
    elif all(r.get("reason") == "wrong_region" for r in results if r.get("reason")):
        verdict = "WRONG_REGION"
    else:
        verdict = "ERROR"

    return {
        "verdict": verdict,
        "exit_ip": first.get("ip", ""),
        "city": first.get("city", ""),
        "country_code": first.get("country_code", ""),
        "isp": first.get("isp", ""),
        "proxy_flag": first.get("proxy", False),
        "hosting_flag": first.get("hosting", False),
        "mobile_flag": first.get("mobile", False),
        "clean_count": len(good),
        "total_count": len(results),
        "ip_stable": ip_stable,
        "reason": first.get("reason", ""),
    }


# ---------------------------------------------------------------------------
# 单账号处理
# ---------------------------------------------------------------------------
def pick_client(clients):
    for c in clients:
        pc = c.get("proxy_client") or {}
        if pc.get("https_proxy_url"):
            return c, pc
    return None, None


def process_account(acc, target_cc, loc, cfg, state_entry, log, recheck=False):
    label = acc.get("label") or acc.get("network_name") or "UR"
    cc = target_cc.lower()
    t0 = time.time()
    entry = dict(state_entry or {})
    entry.update({"label": label, "network_name": acc.get("network_name", ""), "target_region": cc.upper()})

    try:
        if not loc or not loc.get("location_id"):
            raise RuntimeError(f"地区 {cc} 不在当前 provider-locations 中")
        jwt, net_name = auth_token(acc)
        if net_name:
            entry["network_name"] = net_name

        clients = get_clients(jwt)
        existing, pc = pick_client(clients)
        proxy_url = (pc or {}).get("https_proxy_url", "") if pc else ""

        if existing and proxy_url and not recheck:
            v = verify_proxy(proxy_url, cc, cfg["samples"])
            if v["verdict"] == "CLEAN":
                entry.update(v)
                entry.update({
                    "client_id": existing.get("client_id", ""),
                    "proxy_url": proxy_url,
                    "updated_at": utc_iso(),
                    "error": "",
                })
                log(f"{label} 保留现有线路 [{cc.upper()}] {v['exit_ip']} {v['city']} {v['isp']} CLEAN {v['clean_count']}/{v['total_count']}")
                return label, entry

        # 需要重抽：先删掉现有 client，并等服务端释放「1 个代理」名额
        if clients:
            ok = remove_all_clients(jwt)
            if not ok:
                log(f"{label} 删除旧 client 后名额未释放，再等 5 秒")
                time.sleep(5)

        # 取该地区提供商列表，优先非机房枢纽城市 / tier 高的，逐个钉住尝试
        provs = []
        try:
            raw_provs = find_providers(jwt, loc["location_id"], 30)
            # find-providers2 只对部分国家返回匹配的提供商（如 US）；
            # 返回的国家与目标不一致时不能钉住，否则会跑到别的国家。
            raw_provs = [
                p for p in raw_provs
                if str(((p.get("location") or {}).get("country_code") or "")).lower() == cc
            ]
            provs = rank_providers(raw_provs)
            if provs:
                log(f"{label} [{cc.upper()}] 候选提供商 {len(provs)} 个")
        except Exception as e:  # noqa: BLE001
            log(f"{label} find-providers2 失败，改用默认分配: {e}")
        if not provs:
            provs = [None] * max(1, cfg["attempts"])

        last_v = None
        attempts = max(1, cfg["attempts"])
        for attempt in range(1, attempts + 1):
            prov = provs[(attempt - 1) % len(provs)]
            prov_id = (prov or {}).get("client_id") or ""
            prov_loc = (prov or {}).get("location") or {}
            prov_city = prov_loc.get("city") or ""
            desc = f"auto-{cc}-{prov_city or 'best'}-{int(time.time())}-{attempt}"

            cid = proxy_url = ""
            for ctry in range(3):
                try:
                    cid, proxy_url = create_client(jwt, loc["location_id"], desc, provider_id=prov_id or None)
                    break
                except ClientLimitError:
                    log(f"{label} 代理名额未释放，清理后重试 ({ctry+1}/3)")
                    remove_all_clients(jwt)
                    time.sleep(5)
                except Exception as e:  # noqa: BLE001
                    if ctry == 2:
                        log(f"{label} 第{attempt}次创建代理失败: {e}")
                    time.sleep(2)
            if not cid:
                continue

            ready = wait_proxy_ready(proxy_url, 25)
            if ready:
                v = verify_proxy(proxy_url, cc, cfg["samples"])
            else:
                v = {"verdict": "ERROR", "exit_ip": "", "city": "", "country_code": "", "isp": "",
                     "clean_count": 0, "total_count": cfg["samples"], "reason": "proxy_not_ready"}
            last_v = v
            if v["verdict"] == "CLEAN":
                entry.update(v)
                entry.update({
                    "client_id": cid,
                    "proxy_url": proxy_url,
                    "provider_id": prov_id,
                    "provider_city": prov_city,
                    "updated_at": utc_iso(),
                    "error": "",
                })
                log(f"{label} 抽到干净线路 [{cc.upper()}] {v['exit_ip']} {v['city']} {v['isp']} CLEAN {v['clean_count']}/{v['total_count']} (第{attempt}次, {prov_city or 'best'}, {time.time()-t0:.0f}s)")
                return label, entry
            log(f"{label} 第{attempt}/{attempts}次未通过 [{cc.upper()}] {v['verdict']} {v.get('exit_ip','')} {v.get('reason','')} ({prov_city or 'best'})")
            try:
                remove_client(jwt, cid)
                wait_clients_gone(jwt, 30)
            except Exception as e:  # noqa: BLE001
                log(f"{label} 清理临时 client 失败: {e}")
                time.sleep(3)

        entry.update(last_v or {"verdict": "ERROR"})
        entry.update({
            "client_id": "",
            "proxy_url": "",
            "updated_at": utc_iso(),
            "error": f"重抽 {attempts} 次均未得到 {cc.upper()} CLEAN",
        })
        log(f"{label} 失败：重抽 {attempts} 次未得到 {cc.upper()} CLEAN")
        return label, entry

    except Exception as e:  # noqa: BLE001
        entry.update({
            "verdict": "ERROR",
            "updated_at": utc_iso(),
            "error": str(e)[:300],
        })
        log(f"{label} 出错: {e}")
        return label, entry


# ---------------------------------------------------------------------------
# 配置输出
# ---------------------------------------------------------------------------
def q(s):
    return json.dumps(s, ensure_ascii=False)


def build_clash(state, cfg):
    entries = []
    for label, a in state.get("accounts", {}).items():
        if a.get("verdict") == "CLEAN" and a.get("proxy_url"):
            entries.append(a)

    entries.sort(key=lambda a: (a.get("target_region", ""), a.get("label", "")))

    lines = []
    lines.append(f"# URnetwork CLEAN | 更新时间: {now_str()}")
    lines.append(f"# regions: {cfg['regions']} | included: {len(entries)}")
    lines.append("mixed-port: 7890")
    lines.append("allow-lan: false")
    lines.append("mode: rule")
    lines.append("log-level: warning")
    lines.append("ipv6: false")
    lines.append("")
    lines.append("proxies:")
    names = []
    region_names = {}
    used = set()
    for a in entries:
        u = urllib.parse.urlparse(a["proxy_url"])
        if not u.hostname:
            continue
        region = (a.get("target_region") or "GLOBAL").upper()
        label = str(a.get("label", ""))
        prefix = label if label.upper().startswith("UR-") else f"UR-{label}"
        base = f"{prefix} {region} {a.get('exit_ip','')}".strip()
        name = base
        n = 2
        while name in used:
            name = f"{base}-{n}"
            n += 1
        used.add(name)
        names.append(name)
        region_names.setdefault(region, []).append(name)

        port = u.port or 443
        lines.append(f"  - name: {q(name)}")
        lines.append("    type: http")
        lines.append(f"    server: {u.hostname}")
        lines.append(f"    port: {port}")
        lines.append("    tls: true")
        lines.append("    skip-cert-verify: false")
        if u.username:
            lines.append(f"    username: {q(u.username)}")
            if u.password:
                lines.append(f"    password: {q(u.password)}")
        lines.append(f"    # region={region} city={a.get('city','')} isp={a.get('isp','')} clean={a.get('clean_count')}/{a.get('total_count')}")
    if not names:
        lines.append("  []")
    lines.append("")
    lines.append("proxy-groups:")
    lines.append(f"  - name: {q('UR-CLEAN')}")
    lines.append("    type: url-test")
    lines.append('    url: "https://api.bringyour.com/my-ip-info"')
    lines.append("    interval: 300")
    lines.append("    tolerance: 50")
    lines.append("    proxies:")
    if names:
        for n in names:
            lines.append(f"      - {q(n)}")
    else:
        lines.append("      - DIRECT")
    for region in sorted(region_names):
        lines.append(f"  - name: {q('UR-' + region)}")
        lines.append("    type: url-test")
        lines.append('    url: "https://api.bringyour.com/my-ip-info"')
        lines.append("    interval: 300")
        lines.append("    tolerance: 50")
        lines.append("    proxies:")
        for n in region_names[region]:
            lines.append(f"      - {q(n)}")
    lines.append("")
    lines.append("rules:")
    lines.append("  - MATCH,UR-CLEAN")
    lines.append("")
    return "\n".join(lines)


def write_labelled_qrs(state, out_dir):
    """为每条 CLEAN 线路生成带名称/地区/出口 IP 标注的原始代理 URL 二维码，并维护 orig_urls.txt。"""
    try:
        import qrcode
        from PIL import Image, ImageDraw, ImageFont
    except Exception:
        return

    os.makedirs(out_dir, exist_ok=True)
    outputs = set()
    rows = []
    font_candidates = [
        r"C:\Windows\Fonts\msyhbd.ttc",
        r"C:\Windows\Fonts\msyh.ttc",
        r"C:\Windows\Fonts\arialbd.ttf",
        r"C:\Windows\Fonts\arial.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ]
    font_path = next((p for p in font_candidates if os.path.exists(p)), None)

    for label, a in sorted(state.get("accounts", {}).items()):
        if a.get("verdict") != "CLEAN" or not a.get("proxy_url"):
            continue
        url = a["proxy_url"]
        cc = str(a.get("target_region", "")).upper()
        safe = str(label).replace("/", "_").replace(" ", "_")
        fname = f"ORIG_{cc}_{safe}_QR.png"
        path = os.path.join(out_dir, fname)

        qr = qrcode.QRCode(
            version=None,
            error_correction=qrcode.constants.ERROR_CORRECT_M,
            box_size=12,
            border=4,
        )
        qr.add_data(url)
        qr.make(fit=True)
        qimg = qr.make_image(fill_color="black", back_color="white").convert("RGB")

        width = max(qimg.width + 120, 900)
        caption_h = 150
        canvas = Image.new("RGB", (width, qimg.height + caption_h + 60), "white")
        canvas.paste(qimg, ((width - qimg.width) // 2, 30))
        draw = ImageDraw.Draw(canvas)

        title = f"{label}  |  {cc}  |  {a.get('exit_ip', '')}"
        sub = f"{a.get('city', '')} / {a.get('isp', '')}".strip(" /")

        def fit_font(text, start_size, min_size=18):
            size = start_size
            while size > min_size:
                f = ImageFont.truetype(font_path, size) if font_path else ImageFont.load_default()
                box = draw.textbbox((0, 0), text, font=f)
                if box[2] - box[0] <= width - 40:
                    return f
                size -= 2
            return ImageFont.truetype(font_path, min_size) if font_path else ImageFont.load_default()

        title_font = fit_font(title, 34)
        sub_font = fit_font(sub, 24, 16)
        y = qimg.height + 45
        tb = draw.textbbox((0, 0), title, font=title_font)
        draw.text(((width - (tb[2] - tb[0])) // 2, y), title, fill="black", font=title_font)
        y += 52
        if sub:
            sb = draw.textbbox((0, 0), sub, font=sub_font)
            draw.text(((width - (sb[2] - sb[0])) // 2, y), sub, fill="#333333", font=sub_font)

        tmp = path + ".tmp.png"
        canvas.save(tmp)
        os.replace(tmp, path)
        outputs.add(fname)
        rows.append(f"{label}\t{cc}\t{a.get('exit_ip', '')}\t{url}\t{path}")

    # 清理已失效/不再 CLEAN 的旧二维码
    for name in os.listdir(out_dir):
        if name.startswith("ORIG_") and name.endswith("_QR.png") and name not in outputs:
            try:
                os.remove(os.path.join(out_dir, name))
            except OSError:
                pass

    with open(os.path.join(out_dir, "orig_urls.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(rows) + ("\n" if rows else ""))


def write_country_yamls(state, cfg, out_dir):
    """按地区输出单国配置 yaml，并清理已失效地区的 yaml。"""
    regions = sorted({str(v.get("target_region", "")).upper() for v in state.get("accounts", {}).values()
                      if v.get("verdict") == "CLEAN" and v.get("proxy_url")})
    outputs = set()
    for cc in regions:
        sub = {"accounts": {k: v for k, v in state["accounts"].items()
                            if str(v.get("target_region", "")).upper() == cc and v.get("verdict") == "CLEAN"}}
        yaml_text = build_clash(sub, {"regions": [cc.lower()]})
        fname = cc + ".yaml"
        path = os.path.join(out_dir, fname)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(yaml_text)
        os.replace(tmp, path)
        outputs.add(fname)
    for name in os.listdir(out_dir):
        if name.endswith(".yaml") and name not in outputs and name != "clash.yaml":
            try:
                os.remove(os.path.join(out_dir, name))
            except OSError:
                pass
    return regions


def write_feed_qrs(regions, out_dir, base_url):
    """生成配置地址二维码（如有 public_base_url）：FEED_<CC>_QR.png / FEED_ALL_QR.png。"""
    try:
        import qrcode
    except Exception:
        return
    base = str(base_url or "").rstrip("/")
    if not base:
        return
    items = [("ALL", base + "/clash.yaml")] + [(cc, f"{base}/{cc}.yaml") for cc in regions]
    outputs = set()
    for tag, url in items:
        fname = f"FEED_{tag}_QR.png"
        qrcode.make(url).save(os.path.join(out_dir, fname))
        outputs.add(fname)
    for name in os.listdir(out_dir):
        if name.startswith("FEED_") and name.endswith("_QR.png") and name not in outputs:
            try:
                os.remove(os.path.join(out_dir, name))
            except OSError:
                pass


def write_feeds(state, cfg, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    yaml_text = build_clash(state, cfg)
    tmp = os.path.join(out_dir, "clash.yaml.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(yaml_text)
    os.replace(tmp, os.path.join(out_dir, "clash.yaml"))

    rows = []
    for label, a in sorted(state.get("accounts", {}).items()):
        if a.get("verdict") == "CLEAN" and a.get("proxy_url"):
            rows.append(a["proxy_url"])
    with open(os.path.join(out_dir, "list.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(rows) + ("\n" if rows else ""))

    write_labelled_qrs(state, out_dir)
    regions = write_country_yamls(state, cfg, out_dir)
    write_feed_qrs(regions, out_dir, cfg.get("public_base_url", ""))


def save_state(state, path):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


# ---------------------------------------------------------------------------
# 一轮采集
# ---------------------------------------------------------------------------
def run_cycle(accounts, cfg, state, log, recheck=False):
    locs = fetch_locations()
    missing = [cc for cc in cfg["regions"] if cc not in locs]
    if missing:
        log(f"警告：当前地区列表里没有 {missing}")

    assignments = []
    overrides = {k.lower(): v.lower() for k, v in (cfg.get("account_regions") or {}).items()}
    regions = [r.lower() for r in cfg["regions"]]
    for idx, acc in enumerate(accounts):
        label = acc.get("label") or acc.get("network_name") or f"UR{idx+1}"
        key = str(label).lower()
        cc = overrides.get(key) or overrides.get(str(acc.get("network_name", "")).lower())
        if not cc:
            cc = regions[idx % len(regions)]
        assignments.append((acc, cc))

    def task(item):
        acc, cc = item
        label = acc.get("label") or acc.get("network_name")
        prev = state["accounts"].get(label)
        return process_account(acc, cc, locs.get(cc), cfg, prev, log, recheck=recheck)

    log(f"===== 开始采集：{len(accounts)} 个账号 / 地区 {regions} /并发 {cfg['workers']} / 采样 {cfg['samples']} =====")
    t0 = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, int(cfg["workers"]))) as ex:
        futures = [ex.submit(task, item) for item in assignments]
        for fut in concurrent.futures.as_completed(futures):
            try:
                label, entry = fut.result()
            except Exception as e:  # noqa: BLE001
                log(f"采集任务异常: {e}")
                continue
            state["accounts"][label] = entry
            # 每完成一个账号就刷新一次 state 与配置，避免中途被打断后拿不到结果
            state["updated_at"] = utc_iso()
            save_state(state, cfg["state_file"])
            write_feeds(state, cfg, cfg["output_dir"])

    state["updated_at"] = utc_iso()
    state["cycle"] = int(state.get("cycle", 0)) + 1
    save_state(state, cfg["state_file"])
    write_feeds(state, cfg, cfg["output_dir"])

    clean = [a for a in state["accounts"].values() if a.get("verdict") == "CLEAN"]
    log(f"===== 本轮结束 {time.time()-t0:.0f}s：CLEAN {len(clean)}/{len(accounts)} | 配置已更新 {os.path.join(cfg['output_dir'], 'clash.yaml')} =====")
    return len(clean)


def load_accounts(path):
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    items = data if isinstance(data, list) else data.get("accounts", [])
    out = []
    for i, a in enumerate(items):
        if not isinstance(a, dict) or not (a.get("api_key") or a.get("seedphrase")):
            continue
        item = {
            "label": a.get("label") or a.get("id") or a.get("network_name") or f"UR{i+1:02d}",
            "network_name": a.get("network_name", ""),
        }
        if a.get("api_key"):
            item["api_key"] = a["api_key"]
        else:
            item["seedphrase"] = a["seedphrase"]
        out.append(item)
    if not out:
        raise RuntimeError(f"账号文件 {path} 里没有有效账号（api_key / seedphrase）")
    return out


def main():
    base_dir = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser(description="URnetwork clean line auto collector")
    ap.add_argument("--config", default=os.path.join(base_dir, "config.json"))
    ap.add_argument("--once", action="store_true", help="只跑一轮")
    ap.add_argument("--recheck", action="store_true", help="强制复检现有线路（不复用上次 CLEAN 结果）")
    args = ap.parse_args()

    with open(args.config, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    # 相对路径基于配置文件所在目录
    cfg_dir = os.path.dirname(os.path.abspath(args.config))

    def resolve(p):
        return p if os.path.isabs(p) else os.path.join(cfg_dir, p)

    cfg["accounts_file"] = resolve(cfg.get("accounts_file", "accounts.seed.json"))
    cfg["state_file"] = resolve(cfg.get("state_file", "state.json"))
    cfg["output_dir"] = resolve(cfg.get("output_dir", "feed"))
    log_path = cfg.get("log_file", "logs/ur_auto.log")
    log = Logger(resolve(log_path) if log_path else "")

    cfg.setdefault("regions", ["pt", "hk"])
    cfg["regions"] = [str(x).strip().lower() for x in cfg["regions"] if str(x).strip()]
    cfg.setdefault("workers", 4)
    cfg.setdefault("samples", 3)
    cfg.setdefault("attempts", 2)
    cfg.setdefault("interval_minutes", 60)

    accounts = load_accounts(cfg["accounts_file"])
    state = {"updated_at": "", "cycle": 0, "accounts": {}}
    if os.path.exists(cfg["state_file"]):
        try:
            with open(cfg["state_file"], "r", encoding="utf-8") as f:
                state = json.load(f)
            state.setdefault("accounts", {})
        except Exception as e:  # noqa: BLE001
            log(f"读取 state 失败，重新开始: {e}")

    log(f"账号 {len(accounts)} 个：{[a['label'] for a in accounts]}")
    if args.once:
        run_cycle(accounts, cfg, state, log, recheck=args.recheck)
        return

    while not STOP.is_set():
        try:
            run_cycle(accounts, cfg, state, log, recheck=args.recheck)
        except Exception as e:  # noqa: BLE001
            log(f"本轮异常: {e}")
        wait = max(1, float(cfg.get("interval_minutes", 60))) * 60
        log(f"等待 {wait/60:.0f} 分钟后下一轮...")
        STOP.wait(wait)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n已停止")