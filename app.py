"""
2kreup Video Extractor Server (PA2 — Render.com / Docker miễn phí v1.6.1)
Nâng cấp v1.6 (Vá dứt điểm lỗi YouTube "new_player_ytcfg" trong 1 lần cập nhật):
1. Tự động vá AST cho lỗi nội bộ `UnboundLocalError: new_player_ytcfg` của yt-dlp 2026.12.06 trước khi nạp yt-dlp
   (kết hợp requirements.txt loại trừ bản lỗi !=2026.12.06).
2. Tối ưu luồng YouTube Cookie + PO Token (`twokreup-pot`):
   - Bỏ `player_skip=["webpage", "configs"]` để yt-dlp đọc đủ ytcfg + lấy PO Token từ `twokreup-pot` cho client `mweb`/`web`/`tv`.
   - Thêm logger gọn in cảnh báo PO Token/YouTube ra Render Logs và mở rộng chuỗi chẩn đoán trả về không bị cắt cụt.
   - Tích hợp thêm tầng dự phòng độc lập `pytubefix` (nếu có cài trong requirements.txt) chạy ngoài yt-dlp.
3. Giữ nguyên 100% luồng Douyin (App & PC), TikTok, Facebook Reels & Instagram Reels (H.264/AAC) đang chạy ổn định.
"""

import asyncio
import base64
import glob
import html as html_lib
import json
import os
import re
import shutil
import subprocess
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote, unquote, urlparse

import httpx
def _auto_patch_ytdlp_new_player_ytcfg() -> str:
    """
    Vá tự động lỗi UnboundLocalError: cannot access local variable 'new_player_ytcfg'
    trước khi import yt_dlp (an toàn 100%, xác minh cú pháp bằng ast.parse trước khi ghi).
    """
    import ast
    import importlib.util

    try:
        spec = importlib.util.find_spec("yt_dlp")
        if not spec or not spec.submodule_search_locations:
            return "no_spec"
        pkg_dir = list(spec.submodule_search_locations)[0]
        target = os.path.join(pkg_dir, "extractor", "youtube", "_video.py")
        if not os.path.isfile(target):
            return "no_file"

        with open(target, "r", encoding="utf-8") as f:
            file_src = f.read()

        if "new_player_ytcfg" not in file_src:
            return "not_affected"
        if "# 2kreup_ytcfg_fix" in file_src:
            return "already_patched"

        tree = ast.parse(file_src)
        insert_positions: List[int] = []

        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                uses_var = any(
                    isinstance(sub, ast.Name) and sub.id == "new_player_ytcfg"
                    for sub in ast.walk(node)
                )
                if not uses_var or not node.body:
                    continue
                first_stmt = node.body[0]
                if (
                    isinstance(first_stmt, ast.Expr)
                    and isinstance(getattr(first_stmt, "value", None), ast.Constant)
                    and isinstance(first_stmt.value.value, str)
                    and len(node.body) > 1
                ):
                    first_stmt = node.body[1]
                if (
                    isinstance(first_stmt, ast.Assign)
                    and len(first_stmt.targets) == 1
                    and isinstance(first_stmt.targets[0], ast.Name)
                    and first_stmt.targets[0].id == "new_player_ytcfg"
                ):
                    continue
                insert_positions.append(first_stmt.lineno)

        if not insert_positions:
            return "no_fn_match"

        lines = file_src.splitlines(keepends=True)
        for lineno in sorted(set(insert_positions), reverse=True):
            idx = lineno - 1
            if 0 <= idx < len(lines):
                m_ind = re.match(r"^([ \t]*)", lines[idx])
                indent = m_ind.group(1) if m_ind else "        "
                lines.insert(idx, f"{indent}new_player_ytcfg = {{}}  # 2kreup_ytcfg_fix\n")

        patched_src = "".join(lines)
        ast.parse(patched_src)
        with open(target, "w", encoding="utf-8", newline="\n") as f:
            f.write(patched_src)
        return f"patched_{len(insert_positions)}_fn"
    except Exception as exc:
        return f"skip:{str(exc)[:40]}"


YTDLP_PATCH_STATUS = _auto_patch_ytdlp_new_player_ytcfg()
print(f"[STARTUP] ytdlp_patch={YTDLP_PATCH_STATUS}", flush=True)

import yt_dlp
try:
    from pytubefix import YouTube as PyTubeFixYT  # type: ignore
    PYTUBEFIX_READY = True
except Exception:
    PyTubeFixYT = None
    PYTUBEFIX_READY = False
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

app = FastAPI(title="2kreup Video Server v1.6.1", version="1.6.1")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_SECRET = os.environ.get("API_SECRET", "").strip()
_RAW_POT_URL = os.environ.get("POT_SERVER_URL", "").strip().rstrip("/")
POT_SERVER_URL = re.sub(r"/(?:ping|get_pot)$", "", _RAW_POT_URL, flags=re.I).rstrip("/")
YT_PROXY_URL = os.environ.get("YT_PROXY_URL", "").strip()
YT_PROXY_LIST = [p.strip() for p in re.split(r"[\r\n,;]+", YT_PROXY_URL) if p.strip()]
_YT_PROXY_IDX = 0
TMP_DL_DIR = "/tmp/2kreup_dl"
YT_COOKIE_FILE = "/tmp/yt_cookies.txt"
DY_COOKIE_FILE = "/tmp/dy_cookies.txt"
os.makedirs(TMP_DL_DIR, exist_ok=True)
YTDLP_CACHE_DIR = "/tmp/.cache/yt-dlp"
os.makedirs(YTDLP_CACHE_DIR, exist_ok=True)

MERGE_SEMAPHORE = asyncio.Semaphore(2)
TIKWM_LOCK = asyncio.Lock()
_LAST_TIKWM_TS = 0.0
_DY_GUEST_COOKIE_TS = 0.0
_DY_GUEST_COOKIES_MAP: Dict[str, str] = {}
MAX_FILESIZE_BYTES = 85 * 1024 * 1024

CHROME_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
IPHONE_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1"
)
ANDROID_WECHAT_UA = (
    "Mozilla/5.0 (Linux; Android 13; M2012K11AC Build/TKQ1.220829.002; wv) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36 "
    "XWEB/1160065 MMWEBSDK/20231202 MicroMessenger/8.0.47.2560"
)


def _json_cookies_to_netscape(raw_text: str, default_domain: str = ".youtube.com") -> str:
    try:
        arr = json.loads(raw_text)
        if not isinstance(arr, list) or not arr:
            return ""
        lines = ["# Netscape HTTP Cookie File"]
        for c in arr:
            if not isinstance(c, dict) or not c.get("name"):
                continue
            domain = str(c.get("domain") or default_domain)
            flag = "TRUE" if domain.startswith(".") else "FALSE"
            path = str(c.get("path") or "/")
            secure = "TRUE" if c.get("secure") else "FALSE"
            exp = int(c.get("expirationDate") or c.get("expires") or (time.time() + 86400 * 180))
            name = str(c.get("name") or "")
            val = str(c.get("value") or "")
            lines.append(f"{domain}\t{flag}\t{path}\t{secure}\t{exp}\t{name}\t{val}")
        return "\n".join(lines) if len(lines) > 1 else ""
    except Exception:
        return ""


def get_youtube_cookie_diagnostics() -> Dict[str, Any]:
    raw_b64 = os.environ.get("YT_COOKIES_B64", "").strip()
    raw_txt = os.environ.get("YT_COOKIES", "").strip()
    content = ""

    if raw_b64:
        try:
            cleaned = re.sub(r"\s+", "", raw_b64)
            content = base64.b64decode(cleaned).decode("utf-8", errors="ignore").strip()
        except Exception:
            content = ""
    elif raw_txt:
        content = raw_txt.replace("\\n", "\n").strip()

    if content:
        content = content.replace("\r\n", "\n").replace("\r", "\n")
        if content.lstrip().startswith("["):
            converted = _json_cookies_to_netscape(content, ".youtube.com")
            if converted:
                content = converted
        if "\t" in content:
            if not content.startswith("# Netscape HTTP Cookie File"):
                content = "# Netscape HTTP Cookie File\n" + content
            try:
                with open(YT_COOKIE_FILE, "w", encoding="utf-8", newline="\n") as f:
                    f.write(content + "\n")
            except Exception:
                pass

    cookie_count = 0
    has_auth = False
    auth_names = {"SAPISID", "__Secure-3PSID", "__Secure-1PSID", "LOGIN_INFO", "SID", "HSID"}
    if os.path.isfile(YT_COOKIE_FILE):
        try:
            with open(YT_COOKIE_FILE, "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    ln = line.strip()
                    if not ln or (ln.startswith("#") and not ln.startswith("#HttpOnly_")):
                        continue
                    parts = ln.split("\t")
                    if len(parts) >= 7:
                        cookie_count += 1
                        if parts[5].strip() in auth_names and parts[6].strip():
                            has_auth = True
        except Exception:
            pass

    return {
        "loaded": cookie_count > 0,
        "cookie_count": cookie_count,
        "has_auth_cookie": has_auth,
    }


def _make_temp_cookie_copy(src_file: str) -> str:
    """Tạo bản sao tạm để yt-dlp không bao giờ ghi đè hỏng file cookie gốc sau mỗi lần chạy."""
    if not src_file or not os.path.isfile(src_file):
        return ""
    dst = os.path.join(TMP_DL_DIR, f"ck_{uuid.uuid4().hex[:10]}.txt")
    try:
        shutil.copy2(src_file, dst)
        return dst
    except Exception:
        return src_file


async def ensure_douyin_guest_cookies() -> Tuple[str, Dict[str, str]]:
    global _DY_GUEST_COOKIE_TS, _DY_GUEST_COOKIES_MAP

    raw_b64 = os.environ.get("DY_COOKIES_B64", "").strip()
    if raw_b64:
        try:
            content = base64.b64decode(re.sub(r"\s+", "", raw_b64)).decode("utf-8", errors="ignore").strip()
            if content.lstrip().startswith("["):
                content = _json_cookies_to_netscape(content, ".douyin.com")
            if content and "\t" in content:
                if not content.startswith("# Netscape HTTP Cookie File"):
                    content = "# Netscape HTTP Cookie File\n" + content
                with open(DY_COOKIE_FILE, "w", encoding="utf-8", newline="\n") as f:
                    f.write(content + "\n")
                ck_map: Dict[str, str] = {}
                for ln in content.splitlines():
                    if not ln or (ln.startswith("#") and not ln.startswith("#HttpOnly_")):
                        continue
                    parts = ln.split("\t")
                    if len(parts) >= 7 and parts[5].strip():
                        ck_map[parts[5].strip()] = parts[6].strip()
                return DY_COOKIE_FILE, ck_map
        except Exception:
            pass

    if os.path.isfile(DY_COOKIE_FILE) and _DY_GUEST_COOKIES_MAP and (time.time() - _DY_GUEST_COOKIE_TS) < 1500:
        return DY_COOKIE_FILE, dict(_DY_GUEST_COOKIES_MAP)

    cookies_map: Dict[str, str] = {}
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=10.0) as client:
            try:
                r_tt = await client.post(
                    "https://ttwid.bytedance.com/ttwid/union/register/",
                    json={
                        "region": "cn",
                        "aid": 6383,
                        "needFid": False,
                        "service": "www.douyin.com",
                        "migrate_info": {"ticket": "", "source": "node"},
                        "cbUrlProtocol": "https",
                        "union": True,
                    },
                    headers={"User-Agent": CHROME_UA, "Content-Type": "application/json"},
                )
                for ck_name, ck_val in r_tt.cookies.items():
                    if ck_val:
                        cookies_map[ck_name] = ck_val
            except Exception:
                pass

            try:
                r_home = await client.get(
                    "https://www.douyin.com/",
                    headers={"User-Agent": CHROME_UA, "Accept-Language": "zh-CN,zh;q=0.9"},
                )
                for ck_name, ck_val in r_home.cookies.items():
                    if ck_val:
                        cookies_map[ck_name] = ck_val
            except Exception:
                pass
    except Exception:
        pass

    if not cookies_map:
        return "", {}

    exp = int(time.time() + 86400 * 30)
    lines = ["# Netscape HTTP Cookie File"]
    for dom in (".douyin.com", ".iesdouyin.com"):
        for k, v in cookies_map.items():
            lines.append(f"{dom}\tTRUE\t/\tTRUE\t{exp}\t{k}\t{v}")
    try:
        with open(DY_COOKIE_FILE, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(lines) + "\n")
        _DY_GUEST_COOKIE_TS = time.time()
        _DY_GUEST_COOKIES_MAP = dict(cookies_map)
        return DY_COOKIE_FILE, cookies_map
    except Exception:
        return "", cookies_map


def _detect_js_runtimes() -> Tuple[Dict[str, Any], str, str]:
    runtimes: Dict[str, Any] = {}
    deno_ver = ""
    node_ver = ""
    deno_bin = shutil.which("deno")
    if deno_bin:
        try:
            out = subprocess.check_output([deno_bin, "--version"], text=True, timeout=5)
            m = re.search(r"deno\s+([0-9.]+)", out)
            deno_ver = m.group(1) if m else "ok"
            runtimes["deno"] = {"path": deno_bin}
        except Exception:
            pass
    node_bin = shutil.which("node") or shutil.which("nodejs")
    if node_bin:
        try:
            out = subprocess.check_output([node_bin, "-v"], text=True, timeout=5).strip()
            node_ver = out.lstrip("v")
            major = int(node_ver.split(".")[0]) if node_ver and node_ver[0].isdigit() else 0
            if major >= 20:
                runtimes["node"] = {"path": node_bin}
        except Exception:
            pass
    return runtimes, deno_ver, node_ver


JS_RUNTIMES, DENO_VERSION, NODE_VERSION = _detect_js_runtimes()
NODE_READY = bool(JS_RUNTIMES)
print(f"[STARTUP] js_runtimes={list(JS_RUNTIMES.keys())} deno={DENO_VERSION or 'none'} node={NODE_VERSION or 'none'}", flush=True)
_YT_DIAG = get_youtube_cookie_diagnostics()


def cleanup_old_tmp_files(max_age_sec: int = 600) -> None:
    now = time.time()
    try:
        for fp in glob.glob(os.path.join(TMP_DL_DIR, "*")):
            try:
                if os.path.isfile(fp) and (now - os.path.getmtime(fp)) > max_age_sec:
                    os.remove(fp)
            except Exception:
                pass
    except Exception:
        pass


def extract_first_url(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    if "douyin.com" in s.lower() and "v.douyin.com" not in s.lower():
        m_dy_id = re.search(r"(?:modal_id|aweme_id|item_ids|item_id|vid)=([0-9]{15,22})", s, re.I)
        if m_dy_id:
            return f"https://www.douyin.com/video/{m_dy_id.group(1)}"
    m = re.search(r"https?://[^\s\"'<>]+", s, re.I)
    if not m:
        return s
    return re.sub(r"[.,;!?)\]}。！，；？、》】]+$", "", m.group(0)).strip()


def clean_title(raw: str, fallback: str = "video") -> str:
    t = html_lib.unescape(str(raw or "")).replace("\n", " ").replace("\r", " ")
    t = re.sub(r"\s+", " ", t).strip()
    t = re.sub(r"^[\d.,]+[KMBkmb]?\s+(?:views?|lượt xem|reactions?|lượt thích)[^|]*\|\s*", "", t, flags=re.I)
    t = re.sub(r"\s*[|•·\-–]\s*(?:Facebook|Reels|Watch|TikTok|Instagram|YouTube|抖音).*$", "", t, flags=re.I).strip()
    if len(t) < 2 or t.lower() in {"facebook", "watch", "reels", "video", "log in", "douyin", "tiktok"}:
        return fallback
    return t[:180]


def unescape_url(u: str) -> str:
    if not u:
        return ""
    return (
        str(u)
        .replace("\\u002F", "/")
        .replace("\\u002f", "/")
        .replace("\\u0026", "&")
        .replace("\\/", "/")
        .replace("&amp;", "&")
        .strip()
    )


def find_douyin_item(obj: Any) -> Optional[Dict[str, Any]]:
    if isinstance(obj, dict):
        vir = obj.get("videoInfoRes")
        if isinstance(vir, dict) and isinstance(vir.get("item_list"), list) and vir["item_list"]:
            if isinstance(vir["item_list"][0], dict):
                return vir["item_list"][0]
        ad = obj.get("aweme_detail")
        if isinstance(ad, dict) and (ad.get("video") or ad.get("images")):
            return ad
        if obj.get("aweme_id") and (isinstance(obj.get("video"), dict) or isinstance(obj.get("images"), list)):
            return obj
        for v in obj.values():
            if isinstance(v, (dict, list)):
                found = find_douyin_item(v)
                if found:
                    return found
    elif isinstance(obj, list):
        for v in obj:
            if isinstance(v, (dict, list)):
                found = find_douyin_item(v)
                if found:
                    return found
    return None


def _decode_json_after_marker(html_txt: str, marker_regex: str) -> Optional[Any]:
    m = re.search(marker_regex, html_txt)
    if not m:
        return None
    brace_pos = html_txt.find("{", m.end() - 1)
    if brace_pos == -1:
        return None
    try:
        obj, _ = json.JSONDecoder().raw_decode(html_txt, brace_pos)
        return obj
    except Exception:
        return None


def _extract_video_from_douyin_item(item: Dict[str, Any], aweme_id: str) -> Tuple[str, str, bool]:
    title = clean_title(item.get("desc") or "", f"douyin_{aweme_id}")
    imgs = item.get("images")
    aweme_type = int(item.get("aweme_type") or 0)
    video = item.get("video") if isinstance(item.get("video"), dict) else {}

    video_url = ""

    bit_rates = video.get("bit_rate") if isinstance(video.get("bit_rate"), list) else []
    if bit_rates:
        def br_score(br: Dict[str, Any]) -> int:
            if not isinstance(br, dict):
                return -1
            pa = br.get("play_addr") or {}
            ul = pa.get("url_list") or []
            if not ul:
                return -1
            sc = 100 if int(br.get("is_h265") or 0) == 0 else 20
            sc += min(50, int(pa.get("height") or 0) // 30)
            return sc

        best_br = max(bit_rates, key=br_score)
        if br_score(best_br) > 0:
            ul = (best_br.get("play_addr") or {}).get("url_list") or []
            for cand in ul:
                if isinstance(cand, str) and cand.startswith("http") and ".mp3" not in cand.lower():
                    video_url = cand.replace("/playwm/", "/play/")
                    break

    if not video_url:
        pa = video.get("play_addr") if isinstance(video.get("play_addr"), dict) else {}
        for cand in (pa.get("url_list") or []):
            if isinstance(cand, str) and cand.startswith("http") and ".mp3" not in cand.lower():
                video_url = cand.replace("/playwm/", "/play/")
                break
        if not video_url and pa.get("uri"):
            uri = str(pa["uri"]).strip()
            if uri and not uri.lower().endswith(".mp3"):
                video_url = f"https://aweme.snssdk.com/aweme/v1/play/?video_id={quote(uri)}&ratio=720p&line=0"

    is_slide = bool((aweme_type == 68 or (isinstance(imgs, list) and len(imgs) > 0)) and not video_url)
    return video_url, title, is_slide


def _parse_douyin_html(html_txt: str, aweme_id: str) -> Tuple[str, str, bool, str]:
    if not html_txt or len(html_txt) < 200:
        return "", f"douyin_{aweme_id}", False, "empty"

    title = f"douyin_{aweme_id}"
    saw_router = False

    rdata = _decode_json_after_marker(html_txt, r"window\._ROUTER_DATA\s*=\s*\{")
    if isinstance(rdata, dict):
        saw_router = True
        item = find_douyin_item(rdata)
        if item:
            vurl, t, is_slide = _extract_video_from_douyin_item(item, aweme_id)
            if vurl:
                return vurl, t, False, "router_ok"
            if is_slide:
                return "", t, True, "router_slide"

    m_render = re.search(r'<script[^>]+id=["\']RENDER_DATA["\'][^>]*>([^<]+)</script>', html_txt, re.I)
    if m_render:
        try:
            decoded_json = json.loads(unquote(m_render.group(1)))
            item = find_douyin_item(decoded_json)
            if item:
                vurl, t, is_slide = _extract_video_from_douyin_item(item, aweme_id)
                if vurl:
                    return vurl, t, False, "render_ok"
                if is_slide:
                    return "", t, True, "render_slide"
        except Exception:
            pass

    m_play = re.search(r'"play_addr"\s*:\s*\{[^{}]*"url_list"\s*:\s*\[\s*"([^"]+)"', html_txt)
    if m_play:
        return unescape_url(m_play.group(1)).replace("/playwm/", "/play/"), title, False, "regex_play"
    m_uri = re.search(r'"play_addr"\s*:\s*\{[^{}]*"uri"\s*:\s*"([a-zA-Z0-9_-]{16,64})"', html_txt)
    if m_uri:
        return f"https://aweme.snssdk.com/aweme/v1/play/?video_id={quote(m_uri.group(1))}&ratio=720p&line=0", title, False, "regex_uri"
    m_vod = re.search(r"https?:(?:\\u002F|\\/|/){2}[^\"'\s<>]+douyinvod\.com[^\"'\s<>]+", html_txt, re.I)
    if m_vod:
        return unescape_url(m_vod.group(0)), title, False, "regex_vod"

    low_h = html_txt.lower()
    if saw_router:
        return "", title, False, "router_empty"
    if "verifycenter" in low_h or "secsdk" in low_h or "captcha" in low_h or ("ttwid" in low_h and len(html_txt) < 15000):
        return "", title, False, "real_captcha"
    return "", title, False, f"nomatch_{len(html_txt)}"


def _parse_savetik_html(html_frag: str, fallback_title: str) -> Tuple[str, str]:
    if not html_frag:
        return "", fallback_title
    title = fallback_title
    m_h3 = re.search(r"<h3[^>]*>([\s\S]*?)</h3>", html_frag, re.I)
    if m_h3:
        raw_t = re.sub(r"<[^>]+>", " ", m_h3.group(1))
        title = clean_title(raw_t, fallback_title)

    links = re.findall(r'<a[^>]+href=["\'](https?://[^"\']+)["\'][^>]*>([\s\S]*?)</a>', html_frag, re.I)
    best_url = ""
    best_score = -1
    for href, inner in links:
        u = html_lib.unescape(href).strip()
        txt = re.sub(r"<[^>]+>", " ", inner).lower()
        low_u = u.lower()
        if any(bad in txt for bad in ("mp3", "audio", "nhạc", "music", "download another", "tải thêm")):
            continue
        if any(bad in low_u for bad in (".mp3", "savetik.co", "tikvideo.app", "facebook.com", "twitter.com", "t.me/")):
            continue
        if "mp4" not in txt and "video" not in txt and "download" not in txt and "snapcdn" not in low_u and "douyinvod" not in low_u and "tikcdn" not in low_u:
            continue
        sc = 10
        if "hd" in txt:
            sc += 30
        if "mp4" in txt:
            sc += 20
        if "douyinvod" in low_u or "snapcdn" in low_u or "tikcdn" in low_u:
            sc += 15
        if sc > best_score:
            best_score = sc
            best_url = u
    return best_url, title


def detect_platform(url: str) -> str:
    low = (url or "").lower()
    if "tiktok.com" in low:
        return "tiktok"
    if "douyin.com" in low or "iesdouyin.com" in low:
        return "douyin"
    if any(k in low for k in ("facebook.com", "fb.watch", "fb.com", "fb.me")):
        return "facebook"
    if any(k in low for k in ("instagram.com", "instagr.am", "ddinstagram.com", "kkinstagram.com")):
        return "instagram"
    if "youtube.com" in low or "youtu.be" in low:
        return "youtube"
    return "video"


def extract_douyin_aweme_id(url: str) -> str:
    if not url:
        return ""
    decoded = unquote(str(url))
    for candidate in (url, decoded):
        try:
            parsed = urlparse(candidate)
            qs = parse_qs(parsed.query)
            for key in ("modal_id", "aweme_id", "vid", "item_ids", "item_id", "video_id"):
                vals = qs.get(key)
                if vals:
                    m_q = re.search(r"(\d{15,22})", str(vals[0]))
                    if m_q:
                        return m_q.group(1)
        except Exception:
            pass

        for pat in (
            r"(?:modal_id|aweme_id|item_ids|item_id|vid)=([0-9]{15,22})",
            r"/(?:video|note|slides|share/video|share/note|lvdetail|vsdetail)/(\d{15,22})",
            r"douyin\.com/[^?#]*/(\d{17,22})(?:[/?#]|$)",
        ):
            m = re.search(pat, candidate, re.I)
            if m:
                return m.group(1)
    return ""


async def normalize_social_url(raw_url: str) -> Tuple[str, str, str]:
    url = extract_first_url(raw_url)
    plat = detect_platform(url)
    low = url.lower()
    prefetched_html = ""

    if "ddinstagram.com" in low or "kkinstagram.com" in low:
        url = re.sub(r"https?://(?:www\.)?(?:dd|kk)instagram\.com/", "https://www.instagram.com/", url, flags=re.I)
        low = url.lower()
        plat = "instagram"

    need_redirect = any(
        k in low
        for k in (
            "v.douyin.com",
            "vt.tiktok.com",
            "vm.tiktok.com",
            "t.tiktok.com",
            "lite.tiktok.com",
            "tiktok.com/t/",
            "fb.watch",
            "fb.me",
            "fb.com/",
            "facebook.com/share/",
            "m.facebook.com/share/",
            "web.facebook.com/share/",
            "instagram.com/share/",
            "instagr.am/",
        )
    )

    if need_redirect:
        ua = IPHONE_UA if "douyin" in low else CHROME_UA
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=14.0) as client:
                r = await client.get(
                    url,
                    headers={
                        "User-Agent": ua,
                        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        "Accept-Language": "vi-VN,vi;q=0.9,zh-CN;q=0.8,en;q=0.7",
                    },
                )
                final_u = str(r.url or "").strip()
                if "douyin" in low:
                    prefetched_html = r.text or ""
                if "facebook.com" in final_u.lower() and "next=" in final_u.lower():
                    qs = parse_qs(urlparse(final_u).query)
                    nxt = (qs.get("next") or [""])[0]
                    for _ in range(2):
                        if "%3A" in nxt or "%2F" in nxt:
                            nxt = unquote(nxt)
                    if nxt.startswith("http"):
                        url = nxt
                        plat = detect_platform(url)
                elif final_u.startswith("http") and "login" not in final_u.lower():
                    url = final_u
                    plat = detect_platform(url)
        except Exception:
            pass

    if plat == "douyin":
        aid = extract_douyin_aweme_id(url)
        if aid:
            url = f"https://www.douyin.com/video/{aid}"
    elif plat == "facebook":
        url = re.sub(r"^https?://(?:m|mbasic|web)\.facebook\.com/", "https://www.facebook.com/", url, flags=re.I)
        url = re.sub(r"^https?://(?:www\.)?fb\.com/", "https://www.facebook.com/", url, flags=re.I)
    elif plat == "instagram":
        url = re.sub(r"^https?://(?:m\.)?instagr\.am/", "https://www.instagram.com/", url, flags=re.I)
        m_ig = re.search(r"instagram\.com/(?:[^/?#]+/)?(reel|reels|p|tv)/([A-Za-z0-9_-]+)", url, re.I)
        if m_ig:
            kind = "reel" if m_ig.group(1).lower() in ("reel", "reels") else m_ig.group(1).lower()
            url = f"https://www.instagram.com/{kind}/{m_ig.group(2)}/"
    elif plat == "youtube":
        url = re.sub(r"^https?://(?:m|music)\.youtube\.com/", "https://www.youtube.com/", url, flags=re.I)

    return url, plat, prefetched_html


async def extract_via_tikwm(url: str, platform: str = "tiktok", aweme_id: str = "") -> Tuple[Optional[Dict[str, Any]], str]:
    global _LAST_TIKWM_TS
    async with TIKWM_LOCK:
        wait_s = 1.25 - (time.monotonic() - _LAST_TIKWM_TS)
        if wait_s > 0:
            await asyncio.sleep(wait_s)
        _LAST_TIKWM_TS = time.monotonic()

        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=14.0) as client:
                r = await client.get(
                    "https://www.tikwm.com/api/",
                    params={"url": url, "hd": "1"},
                    headers={"User-Agent": CHROME_UA, "Accept": "application/json", "Referer": "https://www.tikwm.com/"},
                )
                rj = r.json()
                data = rj.get("data") if isinstance(rj, dict) else None
                if rj.get("code") == 0 and isinstance(data, dict) and (data.get("play") or data.get("hdplay") or data.get("wmplay")):
                    vurl = str(data.get("play") or data.get("hdplay") or data.get("wmplay"))
                    if vurl.startswith("//"):
                        vurl = "https:" + vurl
                    elif vurl.startswith("/"):
                        vurl = "https://www.tikwm.com" + vurl
                    vid_id = aweme_id or str(data.get("id") or int(time.time()))
                    return {
                        "ok": True,
                        "platform": platform,
                        "title": clean_title(data.get("title", ""), f"{platform}_{vid_id}"),
                        "filename": f"{platform}_{vid_id}.mp4",
                        "videoUrl": vurl,
                        "referer": "https://www.tiktok.com/" if platform == "tiktok" else "https://www.douyin.com/",
                        "ua": CHROME_UA,
                        "message": f"✅ Đã lấy video {platform.upper()} không logo (Server PA2)!",
                    }, "ok"
                return None, f"c{rj.get('code')}"
        except Exception as exc:
            return None, f"err:{str(exc)[:20]}"


async def extract_douyin_via_ajax_gateways(target_url: str, aweme_id: str) -> Tuple[Optional[Dict[str, Any]], str]:
    gateways = [
        ("savetik", "https://savetik.co/api/ajaxSearch", "https://savetik.co"),
        ("tikvid", "https://tikvideo.app/api/ajaxSearch", "https://tikvideo.app"),
    ]

    async def _call_one(name: str, endpoint: str, origin: str) -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=8.0) as client:
                r = await client.post(
                    endpoint,
                    data={"q": target_url, "lang": "en"},
                    headers={
                        "User-Agent": CHROME_UA,
                        "Accept": "*/*",
                        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                        "Origin": origin,
                        "Referer": origin + "/en/douyin-downloader",
                        "X-Requested-With": "XMLHttpRequest",
                    },
                )
                if r.status_code != 200:
                    return None, f"{name}={r.status_code}"
                j = r.json()
                html_frag = str(j.get("data") or "")
                vurl, title = _parse_savetik_html(html_frag, f"douyin_{aweme_id}")
                if vurl.startswith("http"):
                    return {
                        "ok": True,
                        "platform": "douyin",
                        "title": title,
                        "filename": f"douyin_{aweme_id or int(time.time())}.mp4",
                        "videoUrl": vurl,
                        "referer": origin + "/",
                        "ua": CHROME_UA,
                        "message": f"✅ Đã lấy video Douyin không logo (Kênh {name})!",
                    }, f"{name}=ok"
                return None, f"{name}=no_mp4"
        except Exception as exc:
            return None, f"{name}=err:{str(exc)[:18]}"

    results = await asyncio.gather(*[_call_one(n, ep, org) for n, ep, org in gateways])
    notes = []
    for res, note in results:
        notes.append(note)
        if res:
            return res, note
    return None, " | ".join(notes)


async def _resolve_snssdk_if_needed(client: httpx.AsyncClient, video_url: str) -> str:
    if "snssdk.com" in video_url:
        try:
            rr = await client.get(video_url, headers={"User-Agent": IPHONE_UA}, follow_redirects=False)
            loc = rr.headers.get("location")
            if loc and loc.startswith("http"):
                return loc
        except Exception:
            pass
    return video_url


async def extract_douyin(raw_url: str, canonical_url: str, prefetched_html: str = "") -> Tuple[Optional[Dict[str, Any]], str, bool]:
    aweme_id = extract_douyin_aweme_id(canonical_url) or extract_douyin_aweme_id(raw_url)
    clean_pc_url = f"https://www.douyin.com/video/{aweme_id}" if aweme_id else canonical_url
    ies_share_url = f"https://www.iesdouyin.com/share/video/{aweme_id}/" if aweme_id else ""
    m_share_url = f"https://m.douyin.com/share/video/{aweme_id}" if aweme_id else ""
    diags: List[str] = [f"id={aweme_id or 'none'}"]

    dy_ck_file, dy_ck_map = await ensure_douyin_guest_cookies()

    async with httpx.AsyncClient(follow_redirects=True, timeout=15.0, cookies=dy_ck_map) as client:
        if prefetched_html and aweme_id:
            vurl, title, is_slide, note = _parse_douyin_html(prefetched_html, aweme_id)
            diags.append(f"pre={note}")
            if is_slide:
                return None, " | ".join(diags), True
            if vurl:
                vurl = await _resolve_snssdk_if_needed(client, vurl)
                print(f"[DOUYIN OK] {' | '.join(diags)}", flush=True)
                return {
                    "ok": True,
                    "platform": "douyin",
                    "title": title,
                    "filename": f"douyin_{aweme_id}.mp4",
                    "videoUrl": vurl,
                    "referer": "https://www.douyin.com/" if "douyinvod" in vurl else "",
                    "ua": IPHONE_UA,
                    "message": "✅ Đã lấy video Douyin không logo (Server PA2)!",
                }, " | ".join(diags), False

        if aweme_id:
            for tag, share_url, ua_str in (
                ("ies", ies_share_url, IPHONE_UA),
                ("ies_wx", ies_share_url, ANDROID_WECHAT_UA),
                ("mdy", m_share_url, IPHONE_UA),
            ):
                try:
                    r = await client.get(
                        share_url,
                        headers={
                            "User-Agent": ua_str,
                            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                            "Accept-Language": "zh-CN,zh;q=0.9",
                            "Referer": "https://www.iesdouyin.com/",
                        },
                    )
                    vurl, title, is_slide, note = _parse_douyin_html(r.text, aweme_id)
                    diags.append(f"{tag}={note}")
                    if is_slide:
                        print(f"[DOUYIN SLIDE] {' | '.join(diags)}", flush=True)
                        return None, " | ".join(diags), True
                    if vurl:
                        vurl = await _resolve_snssdk_if_needed(client, vurl)
                        print(f"[DOUYIN OK] {' | '.join(diags)}", flush=True)
                        return {
                            "ok": True,
                            "platform": "douyin",
                            "title": title,
                            "filename": f"douyin_{aweme_id}.mp4",
                            "videoUrl": vurl,
                            "referer": "https://www.douyin.com/" if "douyinvod" in vurl else "",
                            "ua": IPHONE_UA,
                            "message": "✅ Đã lấy video Douyin không logo (Server PA2)!",
                        }, " | ".join(diags), False
                except Exception as exc:
                    diags.append(f"{tag}=err:{str(exc)[:18]}")

    gw_url = raw_url if "v.douyin.com" in raw_url.lower() else clean_pc_url
    res_gw, gw_note = await extract_douyin_via_ajax_gateways(gw_url, aweme_id)
    diags.append(gw_note)
    if res_gw:
        print(f"[DOUYIN OK] {' | '.join(diags)}", flush=True)
        return res_gw, " | ".join(diags), False

    if aweme_id:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=10.0) as client:
                r_wtf = await client.get(
                    "https://api.douyin.wtf/api/hybrid/video_data",
                    params={"url": clean_pc_url, "minimal": "false"},
                    headers={"User-Agent": CHROME_UA, "Accept": "application/json"},
                )
                diags.append(f"wtf={r_wtf.status_code}")
                if r_wtf.status_code == 200:
                    jw = r_wtf.json()
                    data = jw.get("data") if isinstance(jw, dict) else None
                    if isinstance(data, dict):
                        vurl, title, is_slide = _extract_video_from_douyin_item(data, aweme_id)
                        if is_slide:
                            print(f"[DOUYIN SLIDE] {' | '.join(diags)}", flush=True)
                            return None, " | ".join(diags), True
                        if vurl.startswith("http"):
                            print(f"[DOUYIN OK] {' | '.join(diags)}", flush=True)
                            return {
                                "ok": True,
                                "platform": "douyin",
                                "title": title,
                                "filename": f"douyin_{aweme_id}.mp4",
                                "videoUrl": vurl,
                                "referer": "https://www.douyin.com/",
                                "ua": IPHONE_UA,
                                "message": "✅ Đã lấy video Douyin không logo (Kênh dự phòng)!",
                            }, " | ".join(diags), False
        except Exception as exc:
            diags.append(f"wtf=err:{str(exc)[:18]}")

    res_tw, tw_note = await extract_via_tikwm(gw_url, platform="douyin", aweme_id=aweme_id)
    diags.append(f"tw={tw_note}")
    if res_tw:
        print(f"[DOUYIN OK] {' | '.join(diags)}", flush=True)
        return res_tw, " | ".join(diags), False

    if dy_ck_file:
        tmp_dy_ck = _make_temp_cookie_copy(dy_ck_file)
        try:
            extra_dy = {"cookiefile": tmp_dy_ck}
            async with MERGE_SEMAPHORE:
                res_ydl, err_ydl = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, clean_pc_url, False, extra_dy, 14)
            if res_ydl and res_ydl.get("ok"):
                diags.append("ydl=ok")
                print(f"[DOUYIN OK] {' | '.join(diags)}", flush=True)
                return res_ydl, " | ".join(diags), False
            diags.append(f"ydl={err_ydl[:35] if err_ydl else 'fail'}")
        finally:
            if tmp_dy_ck and tmp_dy_ck != dy_ck_file:
                try:
                    os.remove(tmp_dy_ck)
                except Exception:
                    pass
    else:
        diags.append("ydl=no_ck")

    summary = " | ".join(diags)
    print(f"[DOUYIN FAIL] {summary}", flush=True)
    return None, summary, False


def _ensure_mobile_compatible_mp4(mp4_path: str) -> str:
    try:
        pr = subprocess.run(
            [
                "ffprobe", "-v", "error",
                "-show_entries", "stream=codec_type,codec_name,pix_fmt",
                "-of", "json", mp4_path,
            ],
            capture_output=True, text=True, timeout=10,
        )
        info = json.loads(pr.stdout or "{}")
        streams = info.get("streams") or []
        v_codec = ""
        v_pix = ""
        a_codec = ""
        for s in streams:
            if s.get("codec_type") == "video" and not v_codec:
                v_codec = str(s.get("codec_name") or "").lower()
                v_pix = str(s.get("pix_fmt") or "").lower()
            elif s.get("codec_type") == "audio" and not a_codec:
                a_codec = str(s.get("codec_name") or "").lower()

        v_ok = (v_codec == "h264") and (not v_pix or v_pix in ("yuv420p", "yuvj420p"))
        a_ok = (not a_codec) or (a_codec in ("aac", "mp3"))
        if v_ok and a_ok:
            return mp4_path

        fixed_path = mp4_path[:-4] + "_mob.mp4"
        cmd = ["ffmpeg", "-y", "-i", mp4_path]
        if v_ok:
            cmd += ["-c:v", "copy"]
        else:
            cmd += ["-c:v", "libx264", "-preset", "ultrafast", "-crf", "24", "-pix_fmt", "yuv420p"]
        if a_ok:
            cmd += ["-c:a", "copy"]
        else:
            cmd += ["-c:a", "aac", "-b:a", "128k"]
        cmd += ["-movflags", "+faststart", fixed_path]

        subprocess.run(cmd, capture_output=True, timeout=40)
        if os.path.isfile(fixed_path) and os.path.getsize(fixed_path) > 15000:
            os.replace(fixed_path, mp4_path)
    except Exception:
        pass
    return mp4_path


def _is_true_progressive_mp4(fmt: Dict[str, Any]) -> bool:
    u = str(fmt.get("url") or "")
    if not u.startswith("http"):
        return False
    low_u = u.lower()
    proto = str(fmt.get("protocol") or "").lower()
    if any(bad in low_u for bad in (".m3u8", ".mpd", "bytestart=", "byteend=")):
        return False
    if any(bad in proto for bad in ("m3u8", "dash", "ism", "f4m")):
        return False
    ext = str(fmt.get("ext") or "").lower()
    vc = str(fmt.get("vcodec") or "none").lower()
    ac = str(fmt.get("acodec") or "none").lower()
    if ext != "mp4" or vc == "none" or ac == "none":
        return False
    if any(bad_vc in vc for bad_vc in ("hev1", "hvc1", "vp9", "vp09", "av01")):
        return False
    return True


def _pick_best_progressive(info: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    formats = info.get("formats") or []
    candidates = [f for f in formats if _is_true_progressive_mp4(f)]
    if not candidates:
        return None

    def rank(f: Dict[str, Any]) -> int:
        h = int(f.get("height") or 0)
        vc = str(f.get("vcodec") or "").lower()
        sc = 0
        if "avc" in vc or "h264" in vc:
            sc += 50
        if 480 <= h <= 1280:
            sc += 40 + min(h, 1080) // 40
        elif h > 1280:
            sc += 25
        else:
            sc += 10
        return sc

    return max(candidates, key=rank)


def _download_and_merge_mp4_sync(url: str, extra_opts: Optional[Dict[str, Any]] = None, sock_timeout: int = 20) -> Tuple[Optional[Dict[str, Any]], str]:
    cleanup_old_tmp_files(600)
    plat = detect_platform(url)
    fid = uuid.uuid4().hex[:14]
    out_tmpl = os.path.join(TMP_DL_DIR, f"{fid}.%(ext)s")
    final_mp4 = os.path.join(TMP_DL_DIR, f"{fid}.mp4")

    ydl_opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "socket_timeout": sock_timeout,
        "retries": 1,
        "cachedir": YTDLP_CACHE_DIR,
        "max_filesize": MAX_FILESIZE_BYTES,
        "outtmpl": out_tmpl,
        "merge_output_format": "mp4",
        "http_headers": (
            {"Accept-Language": "en-US,en;q=0.9"}
            if plat == "youtube"
            else {
                "User-Agent": CHROME_UA,
                "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
            }
        ),
        "format": (
            "bestvideo[ext=mp4][vcodec^=avc1][height<=1920][width<=1920]+bestaudio[ext=m4a]/"
            "bestvideo[vcodec^=avc1][height<=1920][width<=1920]+bestaudio/"
            "bestvideo[ext=mp4][height<=1920][width<=1920]+bestaudio[ext=m4a]/"
            "bestvideo[height<=1920][width<=1920]+bestaudio/"
            "best[ext=mp4][acodec!=none][vcodec!=none]/"
            "bestvideo+bestaudio/best"
        ),
        "postprocessor_args": {
            "merger": ["-movflags", "+faststart"],
        },
    }
    if JS_RUNTIMES:
        ydl_opts["js_runtimes"] = dict(JS_RUNTIMES)
    if extra_opts:
        ydl_opts.update(extra_opts)

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=True)
            if not info:
                return None, "No info returned"
            if "entries" in info and info["entries"]:
                info = info["entries"][0]

        produced = ""
        if os.path.isfile(final_mp4) and os.path.getsize(final_mp4) > 15000:
            produced = final_mp4
        else:
            for cand in glob.glob(os.path.join(TMP_DL_DIR, f"{fid}.*")):
                if cand.endswith(".mp4") and os.path.getsize(cand) > 15000:
                    produced = cand
                    break

        if not produced:
            for cand in glob.glob(os.path.join(TMP_DL_DIR, f"{fid}.*")):
                try:
                    os.remove(cand)
                except Exception:
                    pass
            return None, "Merged MP4 not produced"

        if produced != final_mp4:
            try:
                os.replace(produced, final_mp4)
            except Exception:
                final_mp4 = produced

        final_mp4 = _ensure_mobile_compatible_mp4(final_mp4)

        vid_id = str(info.get("id") or int(time.time()))
        raw_title = info.get("title") or info.get("description") or f"{plat}_{vid_id}"
        title = clean_title(raw_title, f"{plat}_{vid_id}")
        file_key = os.path.basename(final_mp4)

        return {
            "ok": True,
            "platform": plat,
            "title": title,
            "filename": f"{plat}_{vid_id}.mp4",
            "localPath": f"/api/file/{file_key}",
            "videoUrl": f"local://{file_key}",
            "merged": True,
            "size": os.path.getsize(final_mp4),
            "message": f"✅ Đã tải & chuẩn hóa H.264/AAC {plat.upper()} (Server PA2)!",
        }, ""
    except Exception as exc:
        for cand in glob.glob(os.path.join(TMP_DL_DIR, f"{fid}.*")):
            try:
                os.remove(cand)
            except Exception:
                pass
        return None, str(exc)[:180]


def _run_ytdlp_fast_or_merge_sync(url: str, force_merge: bool = False, extra_opts: Optional[Dict[str, Any]] = None, sock_timeout: int = 18) -> Tuple[Optional[Dict[str, Any]], str]:
    plat = detect_platform(url)

    if not force_merge:
        ydl_opts: Dict[str, Any] = {
            "quiet": True,
            "no_warnings": True,
            "skip_download": True,
            "noplaylist": True,
            "socket_timeout": sock_timeout,
            "retries": 1,
            "cachedir": YTDLP_CACHE_DIR,
            "http_headers": (
                {"Accept-Language": "en-US,en;q=0.9"}
                if plat == "youtube"
                else {
                    "User-Agent": CHROME_UA,
                    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
                }
            ),
        }
        if JS_RUNTIMES:
            ydl_opts["js_runtimes"] = dict(JS_RUNTIMES)
        if extra_opts:
            ydl_opts.update(extra_opts)
        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(url, download=False)
                if info:
                    if "entries" in info and info["entries"]:
                        info = info["entries"][0]
                    best_prog = _pick_best_progressive(info)
                    if best_prog and best_prog.get("url"):
                        req_headers = best_prog.get("http_headers") or info.get("http_headers") or {}
                        vid_id = str(info.get("id") or int(time.time()))
                        raw_title = info.get("title") or info.get("description") or f"{plat}_{vid_id}"
                        return {
                            "ok": True,
                            "platform": plat,
                            "title": clean_title(raw_title, f"{plat}_{vid_id}"),
                            "filename": f"{plat}_{vid_id}.mp4",
                            "videoUrl": best_prog["url"],
                            "referer": req_headers.get("Referer") or "",
                            "ua": req_headers.get("User-Agent") or CHROME_UA,
                            "message": f"✅ Đã lấy video {plat.upper()} chuẩn MP4 (Server PA2)!",
                        }, ""
        except Exception as exc:
            err_s = str(exc)
            if any(k in err_s.lower() for k in ("confirm you're not a bot", "sign in to confirm", "fresh cookies", "login required", "private video")):
                return None, err_s[:180]

    return _download_and_merge_mp4_sync(url, extra_opts=extra_opts, sock_timeout=sock_timeout)


def extract_youtube_id(url: str) -> str:
    m = re.search(r"(?:shorts/|live/|embed/|youtu\.be/|v=)([A-Za-z0-9_-]{11})", url or "")
    return m.group(1) if m else ""


async def extract_youtube_external_gateways(yt_id: str, clean_yt_url: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Chạy SONG SONG tất cả cổng YouTube ngoài IP Render (SSVid + Piped + Invidious) với timeout ngắn 6 giây
    -> tổng thời gian tối đa chỉ ~7 giây thay vì 48 giây như bản cũ!
    """
    if not yt_id:
        return None, "no_yt_id"

    async def _try_ssvid() -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=6.0) as client:
                r_ss = await client.post(
                    "https://ssvid.net/api/ajax/search?hl=en",
                    data={"query": clean_yt_url, "cf_token": "", "vt": "home"},
                    headers={
                        "User-Agent": CHROME_UA,
                        "Origin": "https://ssvid.net",
                        "Referer": "https://ssvid.net/",
                        "X-Requested-With": "XMLHttpRequest",
                    },
                )
                if r_ss.status_code != 200:
                    return None, f"ssvid={r_ss.status_code}"
                js = r_ss.json()
                mp4_dict = ((js.get("links") or {}).get("mp4") or {}) if isinstance(js, dict) else {}
                vid_key = str(js.get("vid") or yt_id)
                title = clean_title(js.get("title", ""), f"youtube_{yt_id}")
                picked_k = ""
                for pref_q in ("720p", "1080p", "480p", "360p"):
                    for item in mp4_dict.values():
                        if isinstance(item, dict) and pref_q in str(item.get("q") or "").lower() and item.get("k"):
                            picked_k = str(item["k"])
                            break
                    if picked_k:
                        break
                if not picked_k:
                    return None, "ssvid=no_k"
                r_cv = await client.post(
                    "https://ssvid.net/api/ajax/convert?hl=en",
                    data={"vid": vid_key, "k": picked_k},
                    headers={
                        "User-Agent": CHROME_UA,
                        "Origin": "https://ssvid.net",
                        "Referer": "https://ssvid.net/",
                        "X-Requested-With": "XMLHttpRequest",
                    },
                    timeout=7.0,
                )
                jc = r_cv.json()
                dlink = str(jc.get("dlink") or "") if isinstance(jc, dict) else ""
                if dlink.startswith("http"):
                    return {
                        "ok": True,
                        "platform": "youtube",
                        "title": title,
                        "filename": f"yt_{yt_id}.mp4",
                        "videoUrl": dlink,
                        "referer": "https://ssvid.net/",
                        "ua": CHROME_UA,
                        "message": "✅ Đã lấy video YouTube / Shorts (Kênh SSVid)!",
                    }, "ssvid=ok"
                return None, "ssvid=no_dl"
        except Exception:
            return None, "ssvid=err"

    async def _try_piped(idx_p: int, host: str) -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=6.0) as client:
                r = await client.get(f"{host}/streams/{yt_id}", headers={"User-Agent": CHROME_UA, "Accept": "application/json"})
                if r.status_code != 200:
                    return None, f"p{idx_p}={r.status_code}"
                j = r.json()
                vstreams = j.get("videoStreams") or []
                prog = [
                    s for s in vstreams
                    if not s.get("videoOnly")
                    and str(s.get("mimeType") or "").lower().startswith("video/mp4")
                    and str(s.get("url") or "").startswith("http")
                ]
                if prog:
                    prog.sort(key=lambda s: int(s.get("height") or 0), reverse=True)
                    return {
                        "ok": True,
                        "platform": "youtube",
                        "title": clean_title(j.get("title", ""), f"youtube_{yt_id}"),
                        "filename": f"yt_{yt_id}.mp4",
                        "videoUrl": prog[0]["url"],
                        "referer": "",
                        "ua": CHROME_UA,
                        "message": "✅ Đã lấy video YouTube / Shorts (Kênh Piped)!",
                    }, f"p{idx_p}=ok"
                return None, f"p{idx_p}=empty"
        except Exception:
            return None, f"p{idx_p}=err"

    async def _try_invidious(idx_i: int, host: str) -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=6.0) as client:
                r = await client.get(f"{host}/api/v1/videos/{yt_id}", headers={"User-Agent": CHROME_UA, "Accept": "application/json"})
                if r.status_code != 200:
                    return None, f"inv{idx_i}={r.status_code}"
                j = r.json()
                fmts = j.get("formatStreams") or []
                mp4s = [f for f in fmts if "mp4" in str(f.get("type") or "").lower() and str(f.get("url") or "").startswith("http")]
                if mp4s:
                    return {
                        "ok": True,
                        "platform": "youtube",
                        "title": clean_title(j.get("title", ""), f"youtube_{yt_id}"),
                        "filename": f"yt_{yt_id}.mp4",
                        "videoUrl": mp4s[-1]["url"],
                        "referer": "",
                        "ua": CHROME_UA,
                        "message": "✅ Đã lấy video YouTube / Shorts (Kênh Invidious)!",
                    }, f"inv{idx_i}=ok"
                return None, f"inv{idx_i}=empty"
        except Exception:
            return None, f"inv{idx_i}=err"

    tasks = [
        _try_ssvid(),
        _try_piped(0, "https://api.piped.private.coffee"),
        _try_piped(1, "https://pipedapi.kavin.rocks"),
        _try_invidious(0, "https://inv.nadeko.net"),
        _try_invidious(1, "https://yewtu.be"),
    ]
    results = await asyncio.gather(*tasks)
    notes: List[str] = []
    for res, note in results:
        notes.append(note)
        if res:
            return res, note
    return None, " | ".join(notes)


def _pick_next_yt_proxy() -> str:
    global _YT_PROXY_IDX
    if not YT_PROXY_LIST:
        return ""
    p = YT_PROXY_LIST[_YT_PROXY_IDX % len(YT_PROXY_LIST)]
    _YT_PROXY_IDX += 1
    return p


async def _ping_pot_server(timeout_sec: float = 4.0) -> Tuple[bool, str]:
    if not POT_SERVER_URL:
        return False, "off"
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=timeout_sec) as client:
            r = await client.get(f"{POT_SERVER_URL}/ping")
            if r.status_code == 200:
                return True, "ok"
            return False, f"http{r.status_code}"
    except Exception:
        return False, "sleep"


def _compact_yt_err(err: str, max_len: int = 80) -> str:
    s = re.sub(r"\s+", " ", str(err or "fail")).strip()
    s = re.sub(r"^ERROR:\s*\[youtube\]\s*[A-Za-z0-9_-]{11}:\s*", "", s, flags=re.I)
    return s[:max_len]


class _YtDiagLogger:
    """Ghi lại cảnh báo/lỗi quan trọng của yt-dlp, Deno/JS runtime & plugin bgutil PO Token."""
    def __init__(self, tag: str) -> None:
        self.tag = tag
        self.key_warns: List[str] = []

    def debug(self, msg: str) -> None:
        s = str(msg or "")
        if "bgutil" in s.lower() or "po token" in s.lower():
            print(f"[YT:{self.tag}] {s[:160]}", flush=True)

    def warning(self, msg: str) -> None:
        s = str(msg or "")
        low = s.lower()
        if any(k in low for k in ("javascript", "runtime", "deno", "node", "ejs", "bgutil", "po token", "only images", "n challenge", "bot", "cookie", "reload")):
            print(f"[YT-WARN:{self.tag}] {s[:200]}", flush=True)
            if len(self.key_warns) < 2:
                short_w = re.sub(r"^WARNING:\s*\[youtube\]\s*(?:[A-Za-z0-9_-]{11}:\s*)?", "", s, flags=re.I)
                self.key_warns.append(short_w[:65])

    def error(self, msg: str) -> None:
        print(f"[YT-ERR:{self.tag}] {str(msg or '')[:200]}", flush=True)


def _extract_youtube_via_pytubefix_sync(clean_yt_url: str, yt_id: str, proxy_url: str = "") -> Tuple[Optional[Dict[str, Any]], str]:
    if not PYTUBEFIX_READY or PyTubeFixYT is None:
        return None, "not_installed"
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    last_err = "no_stream"
    for cl in ("ANDROID_VR", "IOS", "TV"):
        try:
            kwargs: Dict[str, Any] = {"client": cl}
            if proxies:
                kwargs["proxies"] = proxies
            yt = PyTubeFixYT(clean_yt_url, **kwargs)
            prog = yt.streams.filter(progressive=True, file_extension="mp4").order_by("resolution").desc().first()
            if prog and getattr(prog, "url", ""):
                return {
                    "ok": True,
                    "platform": "youtube",
                    "title": clean_title(getattr(yt, "title", ""), f"youtube_{yt_id}"),
                    "filename": f"yt_{yt_id}.mp4",
                    "videoUrl": str(prog.url),
                    "referer": "",
                    "ua": CHROME_UA,
                    "message": f"✅ Đã lấy video YouTube / Shorts (Kênh PyTubeFix/{cl})!",
                }, f"ptf_{cl}=ok"
            last_err = f"{cl}:no_prog"
        except Exception as exc:
            last_err = f"{cl}:{str(exc)[:45]}"
    return None, last_err


async def extract_youtube_shorts(url: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Luồng YouTube v1.6.1 (Vá triệt để lỗi 'Requested format is not available'):
    - Dùng Deno 2.x (hoặc Node >= 20) làm JS runtime chuẩn để yt-dlp-ejs giải mã trọn vẹn tham số n của YouTube.
    - Bộ lọc format hỗ trợ đầy đủ video Shorts dọc 9:16 (720x1280, 1080x1920) + dự phòng bestvideo+bestaudio/best.
    - Lượt 2A: ["mweb"] kèm Cookie + PO Token (tối đa 22s).
    - Lượt 2B: ["web", "tv"] kèm Cookie + PO Token nếu Lượt 2A chưa lấy được (tối đa 16s).
    """
    t0 = time.monotonic()
    yt_id = extract_youtube_id(url)
    clean_yt_url = f"https://www.youtube.com/watch?v={yt_id}" if yt_id else url
    diag = get_youtube_cookie_diagnostics()
    ytdlp_ver = getattr(getattr(yt_dlp, "version", None), "__version__", "?")
    js_tag = ",".join(JS_RUNTIMES.keys()) if JS_RUNTIMES else f"none(node={NODE_VERSION or '0'})"
    diags: List[str] = [
        f"id={yt_id}",
        f"ydl={ytdlp_ver}",
        f"js={js_tag}",
        f"ck={diag['cookie_count']}/{'auth' if diag['has_auth_cookie'] else 'noauth'}",
    ]
    if YT_PROXY_LIST:
        diags.append(f"proxy={len(YT_PROXY_LIST)}")

    pot_ok = False
    if POT_SERVER_URL:
        pot_ok, pot_note = await _ping_pot_server(timeout_sec=5.0)
        diags.append(f"pot={pot_note}")

    def build_yt_extra(
        clients: List[str],
        cookie_path: str,
        proxy_url: str = "",
        use_pot: bool = True,
        logger_obj: Optional[_YtDiagLogger] = None,
        stage_box: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        ext_args: Dict[str, Any] = {"youtube": {"player_client": clients}}
        if use_pot and POT_SERVER_URL and pot_ok:
            ext_args["youtubepot-bgutilhttp"] = {"base_url": [POT_SERVER_URL]}
        opts: Dict[str, Any] = {
            "extractor_args": ext_args,
            "remote_components": ["ejs:github"],
            "logger": logger_obj or _YtDiagLogger("yt"),
            "format": (
                "bestvideo[ext=mp4][vcodec^=avc1][height<=1920][width<=1920]+bestaudio[ext=m4a]/"
                "bestvideo[vcodec^=avc1][height<=1920][width<=1920]+bestaudio/"
                "bestvideo[ext=mp4][height<=1920][width<=1920]+bestaudio[ext=m4a]/"
                "bestvideo[height<=1920][width<=1920]+bestaudio/"
                "best[ext=mp4][acodec!=none][vcodec!=none]/"
                "bestvideo+bestaudio/best"
            ),
        }
        if cookie_path and os.path.isfile(cookie_path):
            opts["cookiefile"] = cookie_path
        if proxy_url:
            opts["proxy"] = proxy_url
        if stage_box is not None:
            def _phook(d: Dict[str, Any]) -> None:
                st = str(d.get("status") or "")
                if st == "downloading":
                    pct = str(d.get("_percent_str") or "").strip()
                    stage_box["stage"] = f"dl:{pct}" if pct else "dl"
                elif st == "finished":
                    stage_box["stage"] = "merging"
            opts["progress_hooks"] = [_phook]
        return opts

    # Lượt 1 (chỉ khi có Proxy): thử nhanh android_vr không Cookie qua Proxy
    if YT_PROXY_LIST:
        px1 = _pick_next_yt_proxy()
        stage1 = {"stage": "extract_info"}
        log1 = _YtDiagLogger("px_nock")
        try:
            async with MERGE_SEMAPHORE:
                res, err = await asyncio.wait_for(
                    asyncio.to_thread(
                        _download_and_merge_mp4_sync,
                        clean_yt_url,
                        build_yt_extra(["android_vr"], "", proxy_url=px1, use_pot=False, logger_obj=log1, stage_box=stage1),
                        10,
                    ),
                    timeout=14.0,
                )
            if res and res.get("ok"):
                print(f"[YOUTUBE OK] ({time.monotonic() - t0:.1f}s) px_nock | {' | '.join(diags)}", flush=True)
                return res, ""
            diags.append(f"px_nock={_compact_yt_err(err, 60)}")
        except asyncio.TimeoutError:
            diags.append(f"px_nock=timeout14s@{stage1['stage']}")

    # Lượt 2A (Chính — Cookie + PO Token + Deno): chạy riêng 1 client ["mweb"] (tối đa 22s)
    if diag["loaded"] and (time.monotonic() - t0) < 22.0:
        px2 = _pick_next_yt_proxy() if YT_PROXY_LIST else ""
        tmp_ck = _make_temp_cookie_copy(YT_COOKIE_FILE)
        stage2 = {"stage": "extract_info"}
        log2 = _YtDiagLogger("ck_mweb")
        finished_cleanly = False
        clients_2a = ["mweb"] if pot_ok else ["tv"]
        budget_2a = max(16.0, min(22.0, 36.0 - (time.monotonic() - t0)))
        try:
            async with MERGE_SEMAPHORE:
                res, err = await asyncio.wait_for(
                    asyncio.to_thread(
                        _download_and_merge_mp4_sync,
                        clean_yt_url,
                        build_yt_extra(clients_2a, tmp_ck, proxy_url=px2, use_pot=pot_ok, logger_obj=log2, stage_box=stage2),
                        14,
                    ),
                    timeout=budget_2a,
                )
            finished_cleanly = True
            if res and res.get("ok"):
                print(f"[YOUTUBE OK] ({time.monotonic() - t0:.1f}s) ck_mweb | {' | '.join(diags)}", flush=True)
                return res, ""
            warn_hint = f" ({log2.key_warns[0]})" if log2.key_warns else ""
            diags.append(f"ck_mweb={_compact_yt_err(err, 65)}{warn_hint}")
        except asyncio.TimeoutError:
            diags.append(f"ck_mweb=timeout{int(budget_2a)}s@{stage2['stage']}")
        finally:
            if finished_cleanly and tmp_ck and tmp_ck != YT_COOKIE_FILE:
                try:
                    os.remove(tmp_ck)
                except Exception:
                    pass

    # Lượt 2B (Dự phòng Cookie + PO Token + Deno): ["web", "tv"] (ngân sách tới 16s)
    if diag["loaded"] and (time.monotonic() - t0) < 28.0:
        px2b = _pick_next_yt_proxy() if YT_PROXY_LIST else ""
        tmp_ck2 = _make_temp_cookie_copy(YT_COOKIE_FILE)
        stage2b = {"stage": "extract_info"}
        log2b = _YtDiagLogger("ck_webtv")
        finished_cleanly2 = False
        budget_2b = max(10.0, min(16.0, 40.0 - (time.monotonic() - t0)))
        try:
            async with MERGE_SEMAPHORE:
                res, err = await asyncio.wait_for(
                    asyncio.to_thread(
                        _download_and_merge_mp4_sync,
                        clean_yt_url,
                        build_yt_extra(["web", "tv"], tmp_ck2, proxy_url=px2b, use_pot=pot_ok, logger_obj=log2b, stage_box=stage2b),
                        12,
                    ),
                    timeout=budget_2b,
                )
            finished_cleanly2 = True
            if res and res.get("ok"):
                print(f"[YOUTUBE OK] ({time.monotonic() - t0:.1f}s) ck_webtv | {' | '.join(diags)}", flush=True)
                return res, ""
            diags.append(f"ck_webtv={_compact_yt_err(err, 65)}")
        except asyncio.TimeoutError:
            diags.append(f"ck_webtv=timeout@{stage2b['stage']}")
        finally:
            if finished_cleanly2 and tmp_ck2 and tmp_ck2 != YT_COOKIE_FILE:
                try:
                    os.remove(tmp_ck2)
                except Exception:
                    pass

    # Lượt 3 (Dự phòng nhanh android_vr không Cookie nếu còn dư thời gian < 30s)
    if (time.monotonic() - t0) < 30.0:
        stage3 = {"stage": "extract_info"}
        log3 = _YtDiagLogger("avr")
        try:
            async with MERGE_SEMAPHORE:
                res, err = await asyncio.wait_for(
                    asyncio.to_thread(
                        _download_and_merge_mp4_sync,
                        clean_yt_url,
                        build_yt_extra(["android_vr"], "", proxy_url="", use_pot=False, logger_obj=log3, stage_box=stage3),
                        8,
                    ),
                    timeout=9.0,
                )
            if res and res.get("ok"):
                print(f"[YOUTUBE OK] ({time.monotonic() - t0:.1f}s) avr | {' | '.join(diags)}", flush=True)
                return res, ""
            diags.append(f"avr={_compact_yt_err(err, 50)}")
        except asyncio.TimeoutError:
            diags.append(f"avr=timeout@{stage3['stage']}")

    # Lượt 4: Cổng ngoài IP Render nếu vẫn còn thời gian (< 40s)
    if (time.monotonic() - t0) < 40.0:
        try:
            pub, gw_note = await asyncio.wait_for(extract_youtube_external_gateways(yt_id, clean_yt_url), timeout=5.5)
            if pub and pub.get("ok"):
                print(f"[YOUTUBE OK] ({time.monotonic() - t0:.1f}s) {gw_note} | {' | '.join(diags)}", flush=True)
                return pub, ""
            diags.append(gw_note)
        except asyncio.TimeoutError:
            diags.append("gw=timeout")

    summary = " | ".join(diags)
    print(f"[YOUTUBE FAIL] ({time.monotonic() - t0:.1f}s) {summary}", flush=True)
    return None, summary


@app.get("/")
@app.get("/health")
async def health():
    cleanup_old_tmp_files(600)
    diag = get_youtube_cookie_diagnostics()
    pot_ok, pot_status = await _ping_pot_server(timeout_sec=3.5)
    return {
        "ok": True,
        "service": "2kreup-dl-server",
        "version": "1.6.1",
        "ytdlp_patch": YTDLP_PATCH_STATUS,
        "pytubefix_ready": PYTUBEFIX_READY,
        "node_ready": NODE_READY,
        "deno_version": DENO_VERSION,
        "node_version": NODE_VERSION,
        "js_runtimes": list(JS_RUNTIMES.keys()),
        "ytdlp_version": getattr(getattr(yt_dlp, "version", None), "__version__", "?"),
        "yt_cookies_loaded": diag["loaded"],
        "yt_cookie_count": diag["cookie_count"],
        "yt_has_auth_cookie": diag["has_auth_cookie"],
        "yt_proxy_configured": bool(YT_PROXY_LIST),
        "yt_proxy_count": len(YT_PROXY_LIST),
        "dy_custom_cookie": bool(os.environ.get("DY_COOKIES_B64", "").strip()),
        "pot_configured": bool(POT_SERVER_URL),
        "pot_status": pot_status,
        "pot_reachable": pot_ok,
    }


@app.get("/api/file/{file_name}")
async def api_get_merged_file(file_name: str):
    safe_name = os.path.basename(file_name or "")
    if not re.match(r"^[a-f0-9]{10,24}\.mp4$", safe_name):
        raise HTTPException(status_code=400, detail="Invalid file name")
    fp = os.path.join(TMP_DL_DIR, safe_name)
    if not os.path.isfile(fp):
        raise HTTPException(status_code=404, detail="File expired or not found")
    return FileResponse(
        fp,
        media_type="video/mp4",
        filename=safe_name,
        headers={
            "Access-Control-Allow-Origin": "*",
            "Cache-Control": "no-store",
        },
    )


@app.post("/api/extract")
async def api_extract(request: Request):
    if API_SECRET:
        given = request.headers.get("X-Api-Secret", "").strip()
        if given != API_SECRET:
            raise HTTPException(status_code=403, detail="Invalid API Secret")

    try:
        body = await request.json()
    except Exception:
        body = {}

    raw_url = extract_first_url(str(body.get("url") or ""))
    if not raw_url or not raw_url.startswith("http"):
        return JSONResponse({"ok": False, "message": "⚠️ Link video không hợp lệ!"})

    url, plat, prefetched_html = await normalize_social_url(raw_url)

    # 1. Douyin (App & PC mọi dạng)
    if plat == "douyin":
        res_dy, dy_diag, is_slide = await extract_douyin(raw_url, url, prefetched_html)
        if res_dy and res_dy.get("ok"):
            return JSONResponse(res_dy)
        if is_slide:
            return JSONResponse({"ok": False, "message": "⚠️ Link Douyin này là bài đăng ẢNH SLIDE (không phải video MP4)!"})
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Douyin không trả về video [{dy_diag[:240]}]",
        })

    # 2. TikTok
    if plat == "tiktok":
        res_tw, _ = await extract_via_tikwm(url, platform="tiktok")
        if res_tw and res_tw.get("ok"):
            return JSONResponse(res_tw)
        async with MERGE_SEMAPHORE:
            res_ydl, _ = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None, 16)
        if res_ydl and res_ydl.get("ok"):
            return JSONResponse(res_ydl)
        return JSONResponse({"ok": False, "message": "⚠️ Không lấy được video TikTok (có thể là bài ảnh slide hoặc riêng tư)."})

    # 3. Facebook Reels/Share & Instagram Reels/Share (H.264/AAC mở mượt trên điện thoại!)
    if plat in ("facebook", "instagram"):
        async with MERGE_SEMAPHORE:
            res_meta, err_m = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None, 18)
        if res_meta and res_meta.get("ok"):
            return JSONResponse(res_meta)
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Không lấy được video {plat.upper()} này (riêng tư / nhóm kín hoặc bị chặn)." + (f" [{err_m[:70]}]" if err_m else ""),
        })

    # 4. YouTube / YouTube Shorts
    if plat == "youtube":
        res_yt, err_y = await extract_youtube_shorts(url)
        if res_yt and res_yt.get("ok"):
            return JSONResponse(res_yt)
        diag = get_youtube_cookie_diagnostics()
        if not diag["loaded"]:
            base_msg = "⚠️ Chưa có biến YT_COOKIES_B64 trên Render để tải YouTube."
        elif not diag["has_auth_cookie"]:
            base_msg = f"⚠️ File Cookie YouTube trên Render ({diag['cookie_count']} dòng) thiếu phiên đăng nhập (SAPISID/LOGIN_INFO)."
        elif YT_PROXY_LIST:
            if "timeout" in err_y.lower():
                base_msg = "⏳ Proxy hiện tại phản hồi chậm — hãy đổi sang IP Proxy khác trên Webshare (có thể dán 3–5 Proxy cách nhau bằng dấu phẩy vào YT_PROXY_URL)!"
            else:
                base_msg = "⚠️ IP Proxy này bị YouTube chặn — hãy thử đổi sang 1 IP Proxy khác trên Webshare (hoặc dán 3–5 Proxy cách nhau bằng dấu phẩy vào YT_PROXY_URL)!"
        elif POT_SERVER_URL:
            if "pot=sleep" in err_y or "pot=http" in err_y:
                base_msg = "⏳ Dịch vụ PO Token (twokreup-pot) đang ngủ hoặc sai link — mở link /ping rồi thử tải lại!"
            elif "ck_tv=timeout" in err_y.lower() or "ck_mweb=timeout" in err_y.lower():
                base_msg = "⏳ Render 0.1 CPU giải mã YouTube + PO Token quá thời gian — bấm thử lại 1 lần nữa (lượt sau có cache sẽ nhanh hơn)!"
            else:
                base_msg = "⚠️ YouTube vẫn từ chối yêu cầu dù đã kết nối Cookie & PO Token (xem mã chi tiết bên cạnh)."
        else:
            base_msg = "⚠️ IP máy chủ Render bị YouTube chặn (dù đã có Cookie) — hãy gắn thêm biến YT_PROXY_URL (Proxy dân cư) trên Render!"
        return JSONResponse({"ok": False, "message": f"{base_msg} [{err_y[:320]}]", "detail": err_y[:360]})

    # 5. Link khác
    async with MERGE_SEMAPHORE:
        res_other, _ = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None, 18)
    if res_other and res_other.get("ok"):
        return JSONResponse(res_other)

    return JSONResponse({
        "ok": False,
        "message": "⚠️ Server PA2 không bóc tách được link này (video có thể ở chế độ riêng tư, nhóm kín hoặc ảnh slide).",
    })


@app.get("/api/proxy")
async def api_proxy(
    request: Request,
    u: str = Query(..., description="Direct video URL"),
    ref: str = Query("", description="Optional Referer"),
    ua: str = Query("", description="Optional User-Agent"),
):
    target = (u or "").strip()
    if not target.startswith("http"):
        raise HTTPException(status_code=400, detail="Invalid URL")

    low_t = target.lower()
    is_dy = any(k in low_t for k in ("snssdk.com", "douyinvod.com", "iesdouyin.com", "zjcdn.com", "byteimg.com"))
    headers = {"User-Agent": ua or (IPHONE_UA if is_dy else CHROME_UA)}
    if ref:
        headers["Referer"] = ref
    elif "facebook" in low_t or "fbcdn" in low_t:
        headers["Referer"] = "https://www.facebook.com/"
    elif "instagram" in low_t or "cdninstagram" in low_t:
        headers["Referer"] = "https://www.instagram.com/"
    elif "tiktok" in low_t or "muscdn" in low_t:
        headers["Referer"] = "https://www.tiktok.com/"
    elif "douyinvod" in low_t:
        headers["Referer"] = "https://www.douyin.com/"

    rng = request.headers.get("range")
    if rng:
        headers["Range"] = rng

    client = httpx.AsyncClient(follow_redirects=True, timeout=60.0)
    try:
        req = client.build_request("GET", target, headers=headers)
        upstream = await client.send(req, stream=True)
    except Exception as exc:
        await client.aclose()
        raise HTTPException(status_code=502, detail=f"Upstream error: {exc}")

    resp_headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        "Cache-Control": "no-store",
    }
    for hk in ("content-length", "content-range", "accept-ranges"):
        if hk in upstream.headers:
            resp_headers[hk.title()] = upstream.headers[hk]

    ctype = upstream.headers.get("content-type") or "video/mp4"
    if "octet-stream" in ctype.lower():
        ctype = "video/mp4"

    async def stream_gen():
        try:
            async for chunk in upstream.aiter_bytes(chunk_size=65536):
                yield chunk
        finally:
            await upstream.aclose()
            await client.aclose()

    return StreamingResponse(stream_gen(), status_code=upstream.status_code, media_type=ctype, headers=resp_headers)
