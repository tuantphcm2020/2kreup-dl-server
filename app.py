"""
2kreup Video Extractor Server (PA2 — Render.com / Docker miễn phí v1.7)
Nâng cấp v1.7:
1. Gỡ bỏ hoàn toàn toàn bộ mã nguồn tải YouTube cho nhẹ RAM/CPU.
   Nếu nhận link YouTube -> trả thẳng thông báo yêu cầu thêm video MP4 từ máy.
2. Bổ sung tải video từ Shopee Video (không logo Shopee):
   - Hỗ trợ mọi dạng link chia sẻ từ App & Web Shopee: vn.shp.ee, shp.ee, s.shopee.vn, sv.shopee.vn/share-video/...,
     shopee.vn/universal-link/..., sv.shopee.co.id / com.my / co.th / ph / sg / com.br và link CDN vod.susercontent.com.
   - Bóc tách đa tầng: giải link rút gọn + phân tích HTML/JSON (__NEXT_DATA__, __INITIAL_STATE__, LD+JSON, meta, video tag)
     ưu tiên tuyệt đối luồng gốc KHÔNG LOGO (videoUrl / playUrl / origin_video_url / noWatermarkUrl), loại trừ link watermarkUrl.
   - Dự phòng chuẩn hóa H.264/AAC bằng FFmpeg nếu nguồn trả về HLS/codec lạ.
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
import yt_dlp
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

app = FastAPI(title="2kreup Video Server v1.7", version="1.7.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_SECRET = os.environ.get("API_SECRET", "").strip()
TMP_DL_DIR = "/tmp/2kreup_dl"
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

YT_UNSUPPORTED_MSG = "⚠️ Không hỗ trợ tải YouTube, hãy thêm video MP4 từ máy của bạn."

CHROME_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
IPHONE_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1"
)
ANDROID_CHROME_UA = (
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
)
ANDROID_WECHAT_UA = (
    "Mozilla/5.0 (Linux; Android 13; M2012K11AC Build/TKQ1.220829.002; wv) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/116.0.0.0 Mobile Safari/537.36 "
    "XWEB/1160065 MMWEBSDK/20231202 MicroMessenger/8.0.47.2560"
)


def _json_cookies_to_netscape(raw_text: str, default_domain: str = ".douyin.com") -> str:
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


def _make_temp_cookie_copy(src_file: str) -> str:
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
    t = re.sub(r"\s*[|•·\-–]\s*(?:Facebook|Reels|Watch|TikTok|Instagram|Shopee(?:\s+Video)?|抖音).*$", "", t, flags=re.I).strip()
    if len(t) < 2 or t.lower() in {
        "facebook", "watch", "reels", "video", "log in", "douyin", "tiktok",
        "shopee", "shopee video", "check out my video on shopee video",
    }:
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
        .replace("\\u003d", "=")
        .replace("\\u003D", "=")
        .replace("\\/", "/")
        .replace("&amp;", "&")
        .strip()
    )


def detect_platform(url: str) -> str:
    low = (url or "").lower()
    if any(k in low for k in ("youtube.com", "youtu.be", "youtube-nocookie.com")):
        return "youtube"
    if any(k in low for k in (
        "sv.shopee.", "shp.ee", "s.shopee.", "shopee.vn", "shopee.co.", "shopee.com.",
        "shopee.sg", "shopee.ph", "vod.susercontent.com", "cvf.shopee.",
    )):
        return "shopee"
    if "tiktok.com" in low:
        return "tiktok"
    if "douyin.com" in low or "iesdouyin.com" in low:
        return "douyin"
    if any(k in low for k in ("facebook.com", "fb.watch", "fb.com", "fb.me")):
        return "facebook"
    if any(k in low for k in ("instagram.com", "instagr.am", "ddinstagram.com", "kkinstagram.com")):
        return "instagram"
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

    if plat == "youtube":
        return url, "youtube", ""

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
            "shp.ee",
            "s.shopee.",
            "universal-link",
            "sv.shopee.",
        )
    )

    if need_redirect and "vod.susercontent.com" not in low:
        ua = IPHONE_UA if ("douyin" in low or plat == "shopee") else CHROME_UA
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
                if "douyin" in low or plat == "shopee":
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

    return url, plat, prefetched_html


# =============================================================================
# SHOPEE VIDEO EXTRACTOR (ƯU TIÊN TUYỆT ĐỐI BẢN KHÔNG LOGO SHOPEE)
# =============================================================================
def _is_shopee_watermark_url(u: str) -> bool:
    low = (u or "").lower()
    return any(k in low for k in (
        "watermark", "_wm.", "-wm.", "/wm/", "water_mark", "down-bs-",
    ))


def _score_shopee_candidate(url: str, key_hint: str = "") -> int:
    u = unescape_url(url)
    if not u.startswith("http"):
        return -999
    low = u.lower()
    kh = (key_hint or "").lower()
    if any(bad in low for bad in (".jpg", ".jpeg", ".png", ".webp", ".gif", ".svg", ".css", ".js", ".ico", "avatar", "cover")):
        return -999
    if not any(ok in low for ok in (".mp4", ".m3u8", "vod.susercontent.com", "cvf.shopee", "/mms/", "video")):
        return -999

    sc = 10
    if "vod.susercontent.com" in low or "cvf.shopee" in low:
        sc += 60
    if ".mp4" in low:
        sc += 40
    elif ".m3u8" in low:
        sc += 15

    # Ưu tiên mạnh các khóa JSON chứa bản gốc KHÔNG LOGO
    if any(k in kh for k in ("nowatermark", "no_watermark", "origin", "original", "playurl", "play_url", "videourl", "video_url", "rawvideo", "clean")):
        sc += 120
    # Phạt nặng các khóa hoặc đường dẫn chứa logo Shopee (watermark)
    if any(k in kh for k in ("watermark", "downloadurl", "download_url", "wmurl", "wm_url")):
        sc -= 200
    if _is_shopee_watermark_url(low):
        sc -= 180
    return sc


def _collect_shopee_candidates_from_obj(obj: Any, out_urls: List[Tuple[int, str, bool]], out_titles: List[str], key_hint: str = "") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            kl = str(k or "").lower()
            if isinstance(v, str):
                if v.startswith("http"):
                    sc = _score_shopee_candidate(v, kl)
                    if sc > -500:
                        is_wm = ("watermark" in kl) or ("downloadurl" in kl) or ("download_url" in kl) or _is_shopee_watermark_url(v)
                        out_urls.append((sc, unescape_url(v), is_wm))
                elif kl in ("caption", "desc", "description", "title", "video_caption", "video_title", "content") and 3 <= len(v.strip()) <= 300:
                    if not v.strip().startswith("http"):
                        out_titles.append(v.strip())
            elif isinstance(v, (dict, list)):
                _collect_shopee_candidates_from_obj(v, out_urls, out_titles, kl)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, (dict, list)):
                _collect_shopee_candidates_from_obj(item, out_urls, out_titles, key_hint)
            elif isinstance(item, str) and item.startswith("http"):
                sc = _score_shopee_candidate(item, key_hint)
                if sc > -500:
                    is_wm = ("watermark" in key_hint) or _is_shopee_watermark_url(item)
                    out_urls.append((sc, unescape_url(item), is_wm))


def _extract_shopee_redirect_from_html(html_txt: str) -> str:
    if not html_txt:
        return ""
    for pat in (
        r'https?://sv\.shopee\.[a-z.]+/share-video/[A-Za-z0-9_=%-]+',
        r'<meta[^>]+http-equiv=["\']refresh["\'][^>]+content=["\'][^"\']*url=([^"\'>\s]+)',
        r'window\.location(?:\.href|\.replace)?\s*(?:=|\()\s*["\'](https?://[^"\']+)["\']',
        r'"(?:universal_link|deep_link|redirect_url|share_url|web_url)"\s*:\s*"(https?:[^"]+share-video[^"]+)"',
    ):
        m = re.search(pat, html_txt, re.I)
        if m:
            u = unescape_url(m.group(1) if m.lastindex else m.group(0))
            if u.startswith("http") and "login" not in u.lower():
                return u
    return ""


def _parse_shopee_html(html_txt: str, fallback_id: str) -> Tuple[str, str, bool, str]:
    """Trả về (video_url, title, has_watermark, note)."""
    if not html_txt or len(html_txt) < 120:
        return "", f"shopee_{fallback_id}", False, "empty"

    candidates: List[Tuple[int, str, bool]] = []
    titles: List[str] = []

    # 1. __NEXT_DATA__
    m_next = re.search(r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>([\s\S]*?)</script>', html_txt, re.I)
    if m_next:
        try:
            _collect_shopee_candidates_from_obj(json.loads(m_next.group(1)), candidates, titles)
        except Exception:
            pass

    # 2. window.__INITIAL_STATE__ / window.__PRELOADED_STATE__
    for marker in (r"window\.__INITIAL_STATE__\s*=\s*\{", r"window\.__PRELOADED_STATE__\s*=\s*\{", r"window\.__DATA__\s*=\s*\{"):
        obj = _decode_json_after_marker(html_txt, marker)
        if obj is not None:
            _collect_shopee_candidates_from_obj(obj, candidates, titles)

    # 3. application/ld+json
    for m_ld in re.finditer(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>([\s\S]*?)</script>', html_txt, re.I):
        try:
            _collect_shopee_candidates_from_obj(json.loads(m_ld.group(1)), candidates, titles)
        except Exception:
            pass

    # 4. JSON key-value regex cho các trường phổ biến trên sv.shopee.vn
    for key_pat, hint in (
        (r'"(noWatermarkUrl|no_watermark_url|origin_video_url|originalVideoUrl|playUrl|play_url|videoUrl|video_url|mp4Url|mp4_url)"\s*:\s*"(https?:[^"]+)"', None),
        (r'"(watermarkUrl|watermark_url|downloadUrl|download_url)"\s*:\s*"(https?:[^"]+)"', None),
    ):
        for m in re.finditer(key_pat, html_txt, re.I):
            k_name = m.group(1)
            u = unescape_url(m.group(2))
            sc = _score_shopee_candidate(u, k_name)
            if sc > -500:
                is_wm = ("watermark" in k_name.lower()) or ("download" in k_name.lower()) or _is_shopee_watermark_url(u)
                candidates.append((sc, u, is_wm))

    # 5. <meta property="og:video..."> & <video src=...>
    for pat in (
        r'<meta[^>]+property=["\']og:video(?::url|:secure_url)?["\'][^>]+content=["\'](https?://[^"\']+)["\']',
        r'<meta[^>]+content=["\'](https?://[^"\']+)["\'][^>]+property=["\']og:video(?::url|:secure_url)?["\']',
        r'<video[^>]+src=["\'](https?://[^"\']+)["\']',
        r'<source[^>]+src=["\'](https?://[^"\']+)["\']',
    ):
        for m in re.finditer(pat, html_txt, re.I):
            u = unescape_url(m.group(1))
            sc = _score_shopee_candidate(u, "playUrl")
            if sc > -500:
                candidates.append((sc, u, _is_shopee_watermark_url(u)))

    # 6. Quét mọi URL CDN vod.susercontent.com / cvf.shopee.*.mp4 trực tiếp trong HTML
    for m in re.finditer(
        r'https?:(?:\\u002F|\\/|/){2}[A-Za-z0-9.-]*(?:vod\.susercontent\.com|cvf\.shopee\.[a-z.]+)[^"\'\s<>\\]+\.(?:mp4|m3u8)[^"\'\s<>\\]*',
        html_txt,
        re.I,
    ):
        u = unescape_url(m.group(0))
        sc = _score_shopee_candidate(u, "cdn")
        if sc > -500:
            candidates.append((sc, u, _is_shopee_watermark_url(u)))

    # Tiêu đề từ meta / title
    for t_pat in (
        r'<meta[^>]+property=["\']og:description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']',
        r'<title[^>]*>([^<]+)</title>',
    ):
        m_t = re.search(t_pat, html_txt, re.I)
        if m_t:
            titles.append(m_t.group(1))

    best_title = f"shopee_{fallback_id}"
    for cand_t in titles:
        ct = clean_title(cand_t, "")
        if ct and len(ct) >= 3:
            best_title = ct
            break

    if not candidates:
        low_h = html_txt.lower()
        if "verify" in low_h or "captcha" in low_h or "traffic" in low_h or "robot" in low_h:
            return "", best_title, False, "captcha"
        return "", best_title, False, f"no_mp4_{len(html_txt)}"

    # Luôn ưu tiên tuyệt đối bản KHÔNG LOGO nếu có ít nhất 1 ứng viên không watermark!
    clean_cands = [c for c in candidates if not c[2]]
    pool = clean_cands if clean_cands else candidates
    pool.sort(key=lambda x: x[0], reverse=True)
    _, best_url, is_wm = pool[0]
    return best_url, best_title, is_wm, ("clean_ok" if not is_wm else "wm_only")


def _extract_shopee_share_id(url: str) -> str:
    m = re.search(r"/share-video/([A-Za-z0-9_=%-]+)", url or "", re.I)
    if m:
        return unquote(m.group(1)).strip()
    qs = parse_qs(urlparse(url or "").query)
    for k in ("videoId", "video_id", "postId", "post_id", "id", "shareId"):
        if qs.get(k):
            return str(qs[k][0]).strip()
    return ""


async def extract_shopee_video(raw_url: str, canonical_url: str, prefetched_html: str = "") -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Tải video từ App Shopee Video (ưu tiên 100% bản KHÔNG LOGO Shopee):
    1. Nếu là link MP4 trực tiếp từ vod.susercontent.com / cvf.shopee -> dùng ngay.
    2. Giải mã link rút gọn (vn.shp.ee / shp.ee / s.shopee.vn / universal-link) sang trang sv.shopee.vn/share-video/...
    3. Phân tích HTML/JSON trang share-video (với cả UA iPhone Safari & Android Chrome) để lấy luồng gốc KHÔNG LOGO.
    4. Thử gọi API H5 công khai của sv.shopee nếu trang HTML bị dựng bằng JS.
    5. Nếu luồng lấy được là HLS (.m3u8) -> tự động ghép thành MP4 H.264/AAC bằng FFmpeg để mở mượt trên điện thoại.
    """
    diags: List[str] = []
    cur_url = canonical_url or raw_url
    low_u = cur_url.lower()

    # Trường hợp dán thẳng link CDN MP4 của Shopee
    if ("vod.susercontent.com" in low_u or "cvf.shopee." in low_u) and ".mp4" in low_u:
        return {
            "ok": True,
            "platform": "shopee",
            "title": f"shopee_{int(time.time())}",
            "filename": f"shopee_{int(time.time())}.mp4",
            "videoUrl": cur_url,
            "referer": "https://sv.shopee.vn/",
            "ua": IPHONE_UA,
            "message": "✅ Đã lấy video Shopee Video (không logo)!",
        }, "direct_cdn"

    # Nếu HTML ban đầu là trang trung gian chuyển hướng JS/meta-refresh -> giải tiếp sang sv.shopee.vn/share-video/...
    if prefetched_html:
        hop_url = _extract_shopee_redirect_from_html(prefetched_html)
        if hop_url and hop_url != cur_url and "share-video" in hop_url.lower():
            cur_url = hop_url
            prefetched_html = ""
            diags.append("hop=ok")

    share_id = _extract_shopee_share_id(cur_url) or _extract_shopee_share_id(raw_url)
    safe_id = re.sub(r"[^A-Za-z0-9]", "", share_id)[:14] or str(int(time.time()))
    parsed_cur = urlparse(cur_url)
    sv_host = parsed_cur.netloc if "sv.shopee." in (parsed_cur.netloc or "").lower() else "sv.shopee.vn"
    diags.append(f"sid={safe_id[:8]}")

    async def _finalize_shopee_url(vurl: str, title: str, is_wm: bool, tag: str) -> Dict[str, Any]:
        # Nếu là luồng HLS (.m3u8) -> tải & ghép thành MP4 H.264/AAC trên Render để Safari/Chrome đọc mượt
        if ".m3u8" in vurl.lower():
            async with MERGE_SEMAPHORE:
                res_m, _ = await asyncio.to_thread(
                    _download_and_merge_mp4_sync,
                    vurl,
                    {"http_headers": {"User-Agent": IPHONE_UA, "Referer": f"https://{sv_host}/"}},
                    18,
                )
            if res_m and res_m.get("ok"):
                res_m["platform"] = "shopee"
                res_m["title"] = title
                res_m["filename"] = f"shopee_{safe_id}.mp4"
                res_m["message"] = (
                    "✅ Đã tải video Shopee Video không logo (chuẩn MP4 H.264)!"
                    if not is_wm
                    else "✅ Đã tải video Shopee Video (bản gốc duy nhất có sẵn)!"
                )
                return res_m
        return {
            "ok": True,
            "platform": "shopee",
            "title": title,
            "filename": f"shopee_{safe_id}.mp4",
            "videoUrl": vurl,
            "referer": f"https://{sv_host}/",
            "ua": IPHONE_UA,
            "noWatermark": not is_wm,
            "message": (
                f"✅ Đã lấy video Shopee Video không logo ({tag})!"
                if not is_wm
                else f"✅ Đã lấy video Shopee Video ({tag} — nguồn Shopee chỉ lưu bản này)!"
            ),
        }

    # Tầng 1: Phân tích HTML đã tải sẵn (nếu có)
    if prefetched_html:
        vurl, title, is_wm, note = _parse_shopee_html(prefetched_html, safe_id)
        diags.append(f"pre={note}")
        if vurl:
            print(f"[SHOPEE OK] {' | '.join(diags)}", flush=True)
            return await _finalize_shopee_url(vurl, title, is_wm, "Server PA2"), " | ".join(diags)

    # Tầng 2: Gọi trực tiếp trang share-video với Mobile UA + Android UA
    fetch_urls = [cur_url]
    if share_id:
        clean_sv = f"https://{sv_host}/share-video/{quote(share_id, safe='=')}"
        if clean_sv not in fetch_urls:
            fetch_urls.insert(0, clean_sv)

    async with httpx.AsyncClient(follow_redirects=True, timeout=14.0) as client:
        for idx_u, target_u in enumerate(fetch_urls[:2]):
            for ua_tag, ua_str in (("ios", IPHONE_UA), ("and", ANDROID_CHROME_UA)):
                try:
                    r = await client.get(
                        target_u,
                        headers={
                            "User-Agent": ua_str,
                            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                            "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8",
                            "Referer": f"https://{sv_host}/",
                        },
                    )
                    # Nếu trả về trang redirect HTML tiếp -> đi theo 1 bước nữa
                    hop2 = _extract_shopee_redirect_from_html(r.text)
                    html_body = r.text
                    if hop2 and "share-video" in hop2.lower() and hop2 != str(r.url):
                        r2 = await client.get(
                            hop2,
                            headers={"User-Agent": ua_str, "Accept-Language": "vi-VN,vi;q=0.9", "Referer": f"https://{sv_host}/"},
                        )
                        html_body = r2.text
                        if not share_id:
                            share_id = _extract_shopee_share_id(str(r2.url)) or _extract_shopee_share_id(hop2)

                    vurl, title, is_wm, note = _parse_shopee_html(html_body, safe_id)
                    diags.append(f"h{idx_u}_{ua_tag}={r.status_code}:{note}")
                    if vurl:
                        print(f"[SHOPEE OK] {' | '.join(diags)}", flush=True)
                        return await _finalize_shopee_url(vurl, title, is_wm, "Server PA2"), " | ".join(diags)
                    if note == "captcha":
                        break
                except Exception as exc:
                    diags.append(f"h{idx_u}_{ua_tag}=err:{str(exc)[:18]}")

        # Tầng 3: Thử các endpoint JSON H5 của sv.shopee nếu đã tách được share_id
        if share_id:
            api_endpoints = [
                f"https://{sv_host}/api/v1/share/h5/get_video_info?share_id={quote(share_id)}",
                f"https://{sv_host}/api/v1/share/h5/video_detail?share_id={quote(share_id)}",
                f"https://{sv_host}/api/v1/video/share_info?video_id={quote(share_id)}",
            ]
            for a_idx, ep in enumerate(api_endpoints):
                try:
                    ra = await client.get(
                        ep,
                        headers={
                            "User-Agent": IPHONE_UA,
                            "Accept": "application/json, text/plain, */*",
                            "Referer": f"https://{sv_host}/share-video/{quote(share_id, safe='=')}",
                        },
                        timeout=8.0,
                    )
                    if ra.status_code != 200:
                        diags.append(f"api{a_idx}={ra.status_code}")
                        continue
                    try:
                        ja = ra.json()
                    except Exception:
                        diags.append(f"api{a_idx}=nonjson")
                        continue
                    cands: List[Tuple[int, str, bool]] = []
                    tits: List[str] = []
                    _collect_shopee_candidates_from_obj(ja, cands, tits)
                    if cands:
                        clean_c = [c for c in cands if not c[2]]
                        pool = clean_c if clean_c else cands
                        pool.sort(key=lambda x: x[0], reverse=True)
                        _, vurl, is_wm = pool[0]
                        title = clean_title(tits[0], f"shopee_{safe_id}") if tits else f"shopee_{safe_id}"
                        diags.append(f"api{a_idx}=ok")
                        print(f"[SHOPEE OK] {' | '.join(diags)}", flush=True)
                        return await _finalize_shopee_url(vurl, title, is_wm, "API Shopee"), " | ".join(diags)
                    diags.append(f"api{a_idx}=empty")
                except Exception as exc:
                    diags.append(f"api{a_idx}=err:{str(exc)[:16]}")

    # Tầng 4: Dự phòng cuối cùng qua yt-dlp (generic extractor)
    async with MERGE_SEMAPHORE:
        res_ydl, err_ydl = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, fetch_urls[0], False, None, 12)
    if res_ydl and res_ydl.get("ok"):
        res_ydl["platform"] = "shopee"
        res_ydl["message"] = "✅ Đã lấy video Shopee Video (Server PA2)!"
        print(f"[SHOPEE OK] ydl | {' | '.join(diags)}", flush=True)
        return res_ydl, " | ".join(diags)
    if err_ydl:
        diags.append(f"ydl={err_ydl[:35]}")

    summary = " | ".join(diags)
    print(f"[SHOPEE FAIL] {summary}", flush=True)
    return None, summary


# =============================================================================
# DOUYIN / TIKTOK / FACEBOOK / INSTAGRAM (GIỮ NGUYÊN 100% ĐANG CHẠY ỔN ĐỊNH)
# =============================================================================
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
        "http_headers": {
            "User-Agent": CHROME_UA,
            "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
        },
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
            "http_headers": {
                "User-Agent": CHROME_UA,
                "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
            },
        }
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
            if any(k in err_s.lower() for k in ("login required", "private video", "not available")):
                return None, err_s[:180]

    return _download_and_merge_mp4_sync(url, extra_opts=extra_opts, sock_timeout=sock_timeout)


@app.get("/")
@app.get("/health")
async def health():
    cleanup_old_tmp_files(600)
    return {
        "ok": True,
        "service": "2kreup-dl-server",
        "version": "1.7.0",
        "supported": ["shopee", "douyin", "tiktok", "facebook", "instagram"],
        "ytdlp_version": getattr(getattr(yt_dlp, "version", None), "__version__", "?"),
        "dy_custom_cookie": bool(os.environ.get("DY_COOKIES_B64", "").strip()),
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

    # 0. Chặn ngay YouTube theo yêu cầu
    if plat == "youtube":
        return JSONResponse({"ok": False, "message": YT_UNSUPPORTED_MSG})

    # 1. Shopee Video (không logo Shopee)
    if plat == "shopee":
        res_sp, sp_diag = await extract_shopee_video(raw_url, url, prefetched_html)
        if res_sp and res_sp.get("ok"):
            return JSONResponse(res_sp)
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Không lấy được video Shopee Video này (kiểm tra link chia sẻ từ mục Shopee Video công khai) [{sp_diag[:200]}]",
        })

    # 2. Douyin (App & PC mọi dạng)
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

    # 3. TikTok
    if plat == "tiktok":
        res_tw, _ = await extract_via_tikwm(url, platform="tiktok")
        if res_tw and res_tw.get("ok"):
            return JSONResponse(res_tw)
        async with MERGE_SEMAPHORE:
            res_ydl, _ = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None, 16)
        if res_ydl and res_ydl.get("ok"):
            return JSONResponse(res_ydl)
        return JSONResponse({"ok": False, "message": "⚠️ Không lấy được video TikTok (có thể là bài ảnh slide hoặc riêng tư)."})

    # 4. Facebook Reels/Share & Instagram Reels/Share (H.264/AAC mở mượt trên điện thoại!)
    if plat in ("facebook", "instagram"):
        async with MERGE_SEMAPHORE:
            res_meta, err_m = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None, 18)
        if res_meta and res_meta.get("ok"):
            return JSONResponse(res_meta)
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Không lấy được video {plat.upper()} này (riêng tư / nhóm kín hoặc bị chặn)." + (f" [{err_m[:70]}]" if err_m else ""),
        })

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
    is_sp = any(k in low_t for k in ("susercontent.com", "shopee."))
    headers = {"User-Agent": ua or (IPHONE_UA if (is_dy or is_sp) else CHROME_UA)}
    if ref:
        headers["Referer"] = ref
    elif is_sp:
        headers["Referer"] = "https://sv.shopee.vn/"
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
