"""
2kreup Video Extractor Server (PA2 — Render.com / Docker miễn phí v1.7.8)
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
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qs, quote, unquote, urlparse

import httpx
import yt_dlp
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

app = FastAPI(title="2kreup Video Server v1.7.8", version="1.7.8")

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


def _decode_json_str(raw: str) -> str:
    s = str(raw or "")
    if not s:
        return ""
    if "\\u" in s or "\\n" in s or "\\r" in s or '\\"' in s or "\\/" in s:
        try:
            # Escape only unescaped quotes so existing \" stays valid JSON
            safe = re.sub(r'(?<!\\)"', r'\"', s)
            return json.loads('"' + safe + '"')
        except Exception:
            s = re.sub(r"\\u([0-9a-fA-F]{4})", lambda m: chr(int(m.group(1), 16)), s)
            s = s.replace("\\n", " ").replace("\\r", " ").replace('\\"', '"').replace("\\/", "/")
    return s


def _is_generic_title(title: str) -> bool:
    t = (title or "").strip()
    if len(t) < 2:
        return True
    low = t.lower()
    if re.match(r"^(?:facebook\s+(?:reel|video)(?:\s+\d+)?|fb_\d+|ig_[a-z0-9_-]+|instagram_[a-z0-9_-]+|douyin_\d+|tiktok_\d+|shopee_[a-z0-9_-]+|video(?:_\d+)?)$", low):
        return True
    if re.match(r"^video\s+by\s+@?[a-z0-9._-]+$", low):
        return True
    if any(bad in low for bad in (
        "log in or sign up", "đăng nhập hoặc đăng ký", "log in to facebook",
        "you must log in", "bạn phải đăng nhập", "see posts, photos and more",
        "content not found", "page not found", "không tìm thấy trang",
        "instagram photo or video", "login • instagram", "create an account or log in",
        "check out my video on shopee",
    )):
        return True
    return low in {"facebook", "watch", "reels", "video", "log in", "sign up", "error", "instagram", "tiktok", "douyin", "shopee", "shopee video", "facebook watch", "facebook reels"}


def clean_title(raw: str, fallback: str = "video") -> str:
    s = _decode_json_str(str(raw or ""))
    t = html_lib.unescape(s).replace("\n", " ").replace("\r", " ")
    t = re.sub(r"\s+", " ", t).strip()

    # 1. Bỏ tiền tố Facebook Watch / Reels og:description:
    # VD: "12K views, 340 likes, 12 loves, 5 comments, 8 shares, Facebook Watch Videos from Bếp Nhà: Tiêu đề thật"
    m_fb_desc = re.match(
        r"^(?:[\d.,]+[KMBkmbTt]?\s+(?:views?|lượt xem|likes?|lượt thích|loves?|comments?|bình luận|shares?|lượt chia sẻ|reactions?|cảm xúc)[^:]{0,160}?)?(?:Facebook\s+(?:Watch\s+)?Videos?\s+(?:from|từ)|Video\s+trên\s+Facebook\s+Watch\s+của)\s+[^:]{1,80}:\s*([\s\S]+)$",
        t,
        flags=re.I,
    )
    if m_fb_desc and len(m_fb_desc.group(1).strip()) >= 2:
        t = m_fb_desc.group(1).strip()

    # 2. Bỏ tiền tố số lượt xem / cảm xúc có dấu | trên Facebook Reels (VD: "15K views · 234 reactions | Tiêu đề | Tên Trang")
    t = re.sub(
        r"^[\d.,]+[KMBkmbTt]?\s+(?:views?|lượt xem|reactions?|lượt thích|cảm xúc|likes?|comments?|bình luận|shares?|lượt chia sẻ)[^|]*\|\s*",
        "",
        t,
        flags=re.I,
    )

    # 3. Bỏ tiền tố Instagram og:description / og:title:
    # VD: '12K likes, 45 comments - user on December 10, 2026: "Tiêu đề thật"' hoặc 'User on Instagram: "Tiêu đề thật"'
    m_ig_q = re.match(
        r'^(?:[\d.,]+[KMBkmb]?\s+likes?,?\s*[\d.,]*[KMBkmb]?\s*(?:comments?)?\s*[-–]\s*)?[^:]{1,90}?\s+on\s+(?:Instagram|[A-Z][a-z]+\s+\d{1,2},\s*\d{4})\s*:\s*["“]?([\s\S]+?)["”]?\s*\.?$',
        t,
        flags=re.I,
    )
    if m_ig_q and len(m_ig_q.group(1).strip()) >= 2:
        t = m_ig_q.group(1).strip()

    # 4. Chỉ cắt hậu tố tên nền tảng ở CUỐI chuỗi (không cắt nhầm khi tiêu đề chứa chữ Reels/TikTok ở giữa!)
    t = re.sub(
        r"\s*[|•·\-–]\s*(?:Facebook(?:\s+(?:Reels|Watch))?|Reels|Watch|TikTok|Instagram|Shopee(?:\s+Video)?|抖音|Meta)\s*$",
        "",
        t,
        flags=re.I,
    ).strip()
    t = re.sub(r"\s+on\s+(?:Reels|Facebook|Instagram)$", "", t, flags=re.I).strip()
    t = t.strip(' "“”\'')
    if _is_generic_title(t):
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
    if any(k in low for k in ("instagram.com", "instagr.am", "ddinstagram.com", "kkinstagram.com", "vxinstagram.com", "instagramez.com")):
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

    if any(k in low for k in ("ddinstagram.com", "kkinstagram.com", "vxinstagram.com", "instagramez.com")):
        url = re.sub(r"https?://(?:[a-z0-9-]+\.)?(?:dd|kk|vx)instagram\.com/|https?://(?:www\.)?instagramez\.com/", "https://www.instagram.com/", url, flags=re.I)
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
        # Quan trọng: vn.shp.ee / shp.ee / s.shopee.* phải giải bằng CHROME_UA (PC) để chuyển thẳng sang sv.shopee.vn/share-video/...
        # (nếu dùng IPHONE_UA, vn.shp.ee sẽ đẩy sang trang mở App / App Store không có video!)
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
                if "douyin" in low or plat == "shopee":
                    prefetched_html = r.text or ""
                fb_resolved = ""
                if plat == "facebook" or "facebook.com" in final_u.lower():
                    for hr in list(r.history) + [r]:
                        cand_u = hr.headers.get("location") or str(hr.url or "")
                        if "next=" in cand_u.lower():
                            qs = parse_qs(urlparse(cand_u).query)
                            nxt = (qs.get("next") or [""])[0]
                            for _ in range(2):
                                if "%3A" in nxt or "%2F" in nxt or "%3a" in nxt or "%2f" in nxt:
                                    nxt = unquote(nxt)
                            if nxt.startswith("http") and "login" not in nxt.lower():
                                fb_resolved = nxt
                                break
                        if cand_u.startswith("http") and any(k in cand_u.lower() for k in ("/reel/", "/videos/", "/watch", "story_fbid=")) and "login" not in cand_u.lower():
                            fb_resolved = cand_u
                if fb_resolved:
                    url = fb_resolved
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
# SHOPEE VIDEO EXTRACTOR v1.7.1 (GIẢI LINK APP vn.shp.ee + LỌC TRIỆT ĐỂ LOGO SHOPEE)
# =============================================================================
def _normalize_url_key(u: str) -> str:
    """Chuẩn hóa URL (bỏ tham số query tạm) để nhận diện trùng lặp giữa og:video và watermarkUrl."""
    try:
        p = urlparse(unescape_url(u))
        return f"{p.netloc.lower()}{p.path}"
    except Exception:
        return unescape_url(u).split("?")[0].lower()


def _is_shopee_watermark_url(u: str) -> bool:
    low = (u or "").lower()
    # Lưu ý: KHÔNG đánh dấu down-bs- (đây chỉ là tên cụm máy chủ CDN BytePlus, không phải logo!)
    return any(k in low for k in (
        "watermark", "_wm.", "-wm.", "/wm/", "water_mark", "with_wm", "wm=1", "watermark=1",
    ))


def _is_shopee_wm_key(key_hint: str) -> bool:
    kh = (key_hint or "").lower()
    if any(clean_k in kh for clean_k in ("nowatermark", "no_watermark", "withoutwatermark", "without_watermark", "nowm", "no_wm")):
        return False
    return any(k in kh for k in ("watermark", "wmurl", "wm_url", "wmvideo", "wm_video", "downloadurl", "download_url", "sharevideo", "share_video"))


def _score_shopee_candidate(url: str, key_hint: str = "", source_kind: str = "json") -> int:
    u = unescape_url(url)
    if not u.startswith("http"):
        return -999
    low = u.lower()
    kh = (key_hint or "").lower()
    if any(bad in low for bad in (".jpg", ".jpeg", ".png", ".webp", ".gif", ".svg", ".css", ".js", ".ico", "avatar", "cover", "thumbnail", "poster")):
        return -999
    if not any(ok in low for ok in (".mp4", ".m3u8", "vod.susercontent.com", "cvf.shopee", "/mms/", "/video/")):
        return -999

    sc = 10
    if "vod.susercontent.com" in low or "cvf.shopee" in low:
        sc += 60
    if ".mp4" in low:
        sc += 35
    elif ".m3u8" in low:
        sc += 30  # Luồng HLS phát trực tiếp trên sv.shopee.vn thường là bản SẠCH không logo!

    if source_kind == "og":
        # Shopee thường đặt bản CÓ LOGO vào <meta property="og:video"> -> luôn hạ xuống dự phòng thấp nhất!
        return sc - 40
    if source_kind == "raw_cdn":
        return sc

    # Ưu tiên tuyệt đối các khóa JSON chứa luồng phát SẠCH không logo
    if any(k in kh for k in ("nowatermark", "no_watermark", "withoutwatermark", "nowm", "no_wm", "clean", "rawvideo", "raw_video", "originvideo", "origin_video", "originalvideo", "original_video")):
        sc += 180
    elif any(k in kh for k in ("playurl", "play_url", "hlsurl", "hls_url", "m3u8", "streamurl", "stream_url", "videourl", "video_url", "mp4url", "mp4_url", "cdnurl", "cdn_url")):
        sc += 130
    elif kh in ("url", "src", "link", "href"):
        sc += 95

    if _is_shopee_wm_key(kh):
        sc -= 300
    if _is_shopee_watermark_url(low):
        sc -= 250
    return sc


def _collect_shopee_candidates_from_obj(
    obj: Any,
    out_urls: List[Tuple[int, str, bool, str]],
    out_titles: List[str],
    wm_url_keys: Set[str],
    key_hint: str = "",
    parent_is_wm: bool = False,
    video_debug_out: Optional[List[str]] = None,
) -> None:
    if isinstance(obj, dict):
        # Ghi nhận cấu trúc khóa của object `video` (chỉ 1 lần) để chẩn đoán chính xác nếu Shopee đổi trường
        if video_debug_out is not None and not video_debug_out and key_hint == "video":
            kv_preview = []
            for dk, dv in list(obj.items())[:18]:
                if isinstance(dv, (str, int, float, bool)) or dv is None:
                    kv_preview.append(f"{dk}={str(dv)[:45]}")
                elif isinstance(dv, dict):
                    kv_preview.append(f"{dk}={{keys:{','.join(list(dv.keys())[:6])}}}")
                elif isinstance(dv, list):
                    kv_preview.append(f"{dk}=[len:{len(dv)}]")
            if kv_preview:
                video_debug_out.append(" | ".join(kv_preview))

        obj_wm = parent_is_wm
        for fk in ("isWatermark", "is_watermark", "hasWatermark", "has_watermark", "watermark", "withWatermark", "with_watermark"):
            val = obj.get(fk)
            if val is True or str(val).lower() in ("true", "1", "yes"):
                obj_wm = True
        for tk in ("type", "tag", "label", "profile", "name"):
            tv = str(obj.get(tk) or "").lower()
            if "watermark" in tv or tv in ("wm", "download"):
                obj_wm = True

        for k, v in obj.items():
            kl = str(k or "").lower()
            full_hint = f"{key_hint}.{kl}" if key_hint else kl
            if isinstance(v, str):
                vs = v.strip()
                if vs.startswith("//"):
                    vs = "https:" + vs
                if vs.startswith("http"):
                    sc = _score_shopee_candidate(vs, kl, source_kind="json")
                    if sc > -500:
                        u_clean = unescape_url(vs)
                        is_wm = obj_wm or _is_shopee_wm_key(kl) or _is_shopee_watermark_url(u_clean)
                        if is_wm:
                            wm_url_keys.add(_normalize_url_key(u_clean))
                        out_urls.append((sc, u_clean, is_wm, f"json:{full_hint[-40:]}"))
                elif (vs.startswith("{") or vs.startswith("[")) and len(vs) < 40000 and any(kw in vs.lower() for kw in ("susercontent", ".mp4", ".m3u8", "playurl", "videourl")):
                    try:
                        nested = json.loads(vs)
                        _collect_shopee_candidates_from_obj(nested, out_urls, out_titles, wm_url_keys, kl, parent_is_wm=obj_wm, video_debug_out=video_debug_out)
                    except Exception:
                        pass
                elif kl in ("caption", "desc", "description", "title", "video_caption", "video_title", "content") and 3 <= len(vs) <= 300:
                    if not vs.startswith("http"):
                        out_titles.append(vs)
            elif isinstance(v, (dict, list)):
                child_wm = obj_wm or _is_shopee_wm_key(kl)
                _collect_shopee_candidates_from_obj(v, out_urls, out_titles, wm_url_keys, kl, parent_is_wm=child_wm, video_debug_out=video_debug_out)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, (dict, list)):
                _collect_shopee_candidates_from_obj(item, out_urls, out_titles, wm_url_keys, key_hint, parent_is_wm=parent_is_wm, video_debug_out=video_debug_out)
            elif isinstance(item, str):
                vs = item.strip()
                if vs.startswith("//"):
                    vs = "https:" + vs
                if vs.startswith("http"):
                    u_clean = unescape_url(vs)
                    sc = _score_shopee_candidate(u_clean, key_hint, source_kind="json")
                    if sc > -500:
                        is_wm = parent_is_wm or _is_shopee_wm_key(key_hint) or _is_shopee_watermark_url(u_clean)
                        if is_wm:
                            wm_url_keys.add(_normalize_url_key(u_clean))
                        out_urls.append((sc, u_clean, is_wm, f"json:{key_hint[-35:]}"))


def _extract_shopee_redirect_from_url_or_html(cur_url: str, html_txt: str) -> str:
    """
    Giải link rút gọn từ App Shopee (vn.shp.ee / shp.ee / universal-link) kể cả khi link đích
    bị mã hóa %2F trong tham số redir=/deep_link= hoặc nằm trong JS/HTML!
    """
    # 1. Kiểm tra tham số query trong chính URL hiện tại (VD: universal-link?redir=https%3A%2F%2Fsv.shopee.vn%2F...)
    try:
        qs = parse_qs(urlparse(cur_url or "").query)
        for qk in ("redir", "redirect", "url", "target", "deep_link", "fallback", "fallback_url", "web_url", "link"):
            for raw_v in qs.get(qk) or []:
                val = str(raw_v)
                for _ in range(3):
                    if "%3A" in val or "%2F" in val or "%3a" in val or "%2f" in val:
                        val = unquote(val)
                if val.startswith("http") and ("sv.shopee." in val.lower() or "share-video" in val.lower()):
                    return val
    except Exception:
        pass

    if not html_txt:
        return ""

    # 2. Quét link sv.shopee.*/share-video/... dạng thường, dạng escape JSON và dạng URL-encoded trong HTML
    for pat in (
        r'https?://sv\.shopee\.[a-z.]+/share-video/[A-Za-z0-9_=%-]+(?:\?[^"\'\s<>\\]*)?',
        r'https?:(?:\\u002F|\\/|/){2}sv\.shopee\.[a-z.]+(?:\\u002F|\\/|/)share-video(?:\\u002F|\\/|/)[A-Za-z0-9_=%-]+',
        r'https?%3A%2F%2Fsv\.shopee\.[a-z.]+%2Fshare-video%2F[A-Za-z0-9_%-]+',
        r'<meta[^>]+http-equiv=["\']refresh["\'][^>]+content=["\'][^"\']*url=([^"\'>\s]+)',
        r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\'](https?://[^"\']+share-video[^"\']+)["\']',
        r'<meta[^>]+property=["\']og:url["\'][^>]+content=["\'](https?://[^"\']+share-video[^"\']+)["\']',
        r'window\.location(?:\.href|\.replace)?\s*(?:=|\()\s*["\'](https?://[^"\']+)["\']',
        r'"(?:universal_link|deep_link|redirect_url|share_url|web_url|redir)"\s*:\s*"(https?:[^"]+share-video[^"]+)"',
    ):
        m = re.search(pat, html_txt, re.I)
        if m:
            u = unescape_url(m.group(1) if m.lastindex else m.group(0))
            for _ in range(2):
                if "%3A" in u or "%2F" in u or "%3a" in u or "%2f" in u:
                    u = unquote(u)
            if u.startswith("http") and "login" not in u.lower() and "itunes.apple.com" not in u.lower() and "play.google.com" not in u.lower():
                return u
    return ""


def _parse_shopee_html(html_txt: str, fallback_id: str) -> Tuple[str, str, bool, str, str]:
    """
    Trả về (video_url, title, is_watermarked_or_og_only, note, source_tag).
    Đảm bảo: mọi URL bị gắn nhãn watermark trong JSON đều bị đưa vào danh sách đen (wm_url_keys),
    không bao giờ lọt lại qua <meta property="og:video"> hay regex CDN!
    """
    if not html_txt or len(html_txt) < 120:
        return "", f"shopee_{fallback_id}", False, "empty", ""

    candidates: List[Tuple[int, str, bool, str]] = []
    titles: List[str] = []
    wm_url_keys: Set[str] = set()

    video_debug_out: List[str] = []
    # 1. __NEXT_DATA__
    m_next = re.search(r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>([\s\S]*?)</script>', html_txt, re.I)
    if m_next:
        try:
            _collect_shopee_candidates_from_obj(json.loads(m_next.group(1)), candidates, titles, wm_url_keys, video_debug_out=video_debug_out)
        except Exception:
            pass
    if video_debug_out:
        print(f"[SHOPEE VIDEO OBJ] {video_debug_out[0][:400]}", flush=True)

    # 2. window.__INITIAL_STATE__ / window.__PRELOADED_STATE__ / window.__DATA__
    for marker in (r"window\.__INITIAL_STATE__\s*=\s*\{", r"window\.__PRELOADED_STATE__\s*=\s*\{", r"window\.__DATA__\s*=\s*\{"):
        obj = _decode_json_after_marker(html_txt, marker)
        if obj is not None:
            _collect_shopee_candidates_from_obj(obj, candidates, titles, wm_url_keys)

    # 3. application/ld+json
    for m_ld in re.finditer(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>([\s\S]*?)</script>', html_txt, re.I):
        try:
            _collect_shopee_candidates_from_obj(json.loads(m_ld.group(1)), candidates, titles, wm_url_keys)
        except Exception:
            pass

    # 4. Quét trực tiếp các cặp khóa JSON (đặc biệt tách riêng nhóm watermark vào danh sách đen trước!)
    for m in re.finditer(
        r'"(watermarkUrl|watermark_url|watermarkVideoUrl|watermark_video_url|wmVideoUrl|wmUrl|downloadUrl|download_url|shareVideoUrl)"\s*:\s*"(https?:[^"]+)"',
        html_txt,
        re.I,
    ):
        k_name = m.group(1)
        u = unescape_url(m.group(2))
        sc = _score_shopee_candidate(u, k_name, source_kind="json")
        if sc > -500:
            wm_url_keys.add(_normalize_url_key(u))
            candidates.append((sc, u, True, f"rx:{k_name}"))

    for m in re.finditer(
        r'"(noWatermarkUrl|no_watermark_url|origin_video_url|originalVideoUrl|rawVideoUrl|cleanVideoUrl|playUrl|play_url|hlsUrl|hls_url|m3u8Url|videoUrl|video_url|mp4Url|mp4_url)"\s*:\s*"(https?:[^"]+)"',
        html_txt,
        re.I,
    ):
        k_name = m.group(1)
        u = unescape_url(m.group(2))
        sc = _score_shopee_candidate(u, k_name, source_kind="json")
        if sc > -500:
            is_wm = _is_shopee_watermark_url(u) or (_normalize_url_key(u) in wm_url_keys)
            candidates.append((sc, u, is_wm, f"rx:{k_name}"))

    # 5. <video src=...> & <source src=...>
    for pat in (r'<video[^>]+src=["\'](https?://[^"\']+)["\']', r'<source[^>]+src=["\'](https?://[^"\']+)["\']'):
        for m in re.finditer(pat, html_txt, re.I):
            u = unescape_url(m.group(1))
            sc = _score_shopee_candidate(u, "playUrl", source_kind="json")
            if sc > -500:
                is_wm = _is_shopee_watermark_url(u) or (_normalize_url_key(u) in wm_url_keys)
                candidates.append((sc, u, is_wm, "tag:video"))

    # 6. Quét mọi URL CDN vod.susercontent.com / cvf.shopee.* (.mp4 & .m3u8) trong HTML
    for m in re.finditer(
        r'https?:(?:\\u002F|\\/|/){2}[A-Za-z0-9.-]*(?:vod\.susercontent\.com|cvf\.shopee\.[a-z.]+)[^"\'\s<>\\]+\.(?:mp4|m3u8)[^"\'\s<>\\]*',
        html_txt,
        re.I,
    ):
        u = unescape_url(m.group(0))
        sc = _score_shopee_candidate(u, "cdn", source_kind="raw_cdn")
        if sc > -500:
            is_wm = _is_shopee_watermark_url(u) or (_normalize_url_key(u) in wm_url_keys)
            candidates.append((sc, u, is_wm, "raw_cdn"))

    # 7. <meta property="og:video..."> — LUÔN đưa vào og_url_keys để không bị raw_cdn che mất nguồn gốc og:video!
    og_url_keys: Set[str] = set()
    for pat in (
        r'<meta[^>]+property=["\']og:video(?::url|:secure_url)?["\'][^>]+content=["\'](https?://[^"\']+)["\']',
        r'<meta[^>]+content=["\'](https?://[^"\']+)["\'][^>]+property=["\']og:video(?::url|:secure_url)?["\']',
    ):
        for m in re.finditer(pat, html_txt, re.I):
            u = unescape_url(m.group(1))
            sc = _score_shopee_candidate(u, "og_video", source_kind="og")
            if sc > -500:
                uk = _normalize_url_key(u)
                og_url_keys.add(uk)
                is_wm = _is_shopee_watermark_url(u) or (uk in wm_url_keys)
                candidates.append((sc, u, is_wm, "og:video"))

    # Tiêu đề từ meta / title (hỗ trợ cả 2 thứ tự thuộc tính property/content)
    for t_pat in (
        r'<meta[^>]+property=["\']og:description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:description["\']',
        r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:title["\']',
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
            return "", best_title, False, "captcha", ""
        return "", best_title, False, f"no_mp4_{len(html_txt)}", ""

    # Hợp nhất các ứng viên trùng URL và áp dụng danh sách đen wm_url_keys + kiểm tra nguồn thực sự (json/tag vs og/raw_cdn)
    dedup_map: Dict[str, Tuple[int, str, bool, str, bool]] = {}
    for sc, u, is_wm, src_tag in candidates:
        uk = _normalize_url_key(u)
        final_wm = is_wm or (uk in wm_url_keys)
        is_structured = src_tag.startswith(("json:", "rx:", "tag:"))
        prev = dedup_map.get(uk)
        if prev is None:
            dedup_map[uk] = (sc, u, final_wm, src_tag, is_structured)
        else:
            merged_wm = prev[2] or final_wm
            merged_struct = prev[4] or is_structured
            # Ưu tiên giữ nhãn nguồn có cấu trúc (json/rx/tag), nếu không có cấu trúc mà thuộc og_url_keys thì giữ "og:video"
            if is_structured and not prev[4]:
                dedup_map[uk] = (sc, u, merged_wm, src_tag, merged_struct)
            elif (not merged_struct) and (uk in og_url_keys):
                dedup_map[uk] = (min(sc, prev[0]), u, merged_wm, "og:video", False)
            elif sc > prev[0] and (is_structured == prev[4]):
                dedup_map[uk] = (sc, u, merged_wm, src_tag, merged_struct)
            else:
                dedup_map[uk] = (prev[0], prev[1], merged_wm, prev[3], merged_struct)

    all_unique = list(dedup_map.values())
    all_unique.sort(key=lambda x: (not x[2], x[4], x[0]), reverse=True)

    # In log gọn các ứng viên tìm được để kiểm chứng dễ dàng trên Render Logs
    dbg_items = [
        f"{x[3]}({'WM' if x[2] else 'CLEAN'}:{x[0]}:{urlparse(x[1]).path[-28:]})"
        for x in all_unique[:6]
    ]
    print(f"[SHOPEE CANDS] {' | '.join(dbg_items)}", flush=True)

    # Ưu tiên 1: Ứng viên sạch KHÔNG watermark và KHÔNG chỉ đến từ og:video
    clean_non_og = [c for c in all_unique if (not c[2]) and c[3] != "og:video"]
    if clean_non_og:
        _, best_url, _, src_tag, _ = clean_non_og[0]
        return best_url, best_title, False, f"clean_{src_tag}", src_tag

    # Ưu tiên 2: Nếu chỉ còn og:video hoặc bản watermark -> trả về và đánh dấu suspect_wm=True để tầng API thử tìm bản sạch trước!
    _, best_url, is_wm, src_tag, _ = all_unique[0]
    return best_url, best_title, True, ("wm_only" if is_wm else "og_only"), src_tag


def _extract_shopee_share_id(url: str) -> str:
    m = re.search(r"/share-video/([A-Za-z0-9_=%-]+)", url or "", re.I)
    if m:
        return unquote(m.group(1)).strip()
    qs = parse_qs(urlparse(url or "").query)
    for k in ("videoId", "video_id", "postId", "post_id", "id", "shareId", "post_share_id"):
        if qs.get(k):
            return str(qs[k][0]).strip()
    return ""


async def _resolve_shopee_short_url(raw_url: str, initial_url: str, initial_html: str) -> Tuple[str, str, str]:
    """
    Giải triệt để mọi link chia sẻ từ App Shopee (vn.shp.ee, shp.ee, s.shopee.vn, universal-link)
    sang trang sv.shopee.vn/share-video/... bằng cả Chrome PC UA và Mobile UA (tối đa 3 bước nhảy).
    """
    cur_url = initial_url or raw_url
    cur_html = initial_html or ""
    hop_notes: List[str] = []

    if "share-video" in cur_url.lower():
        return cur_url, cur_html, "direct_sv"

    # Kiểm tra ngay URL hiện tại & HTML đã tải sẵn xem có chứa link đích sv.shopee.*/share-video/... không
    hop0 = _extract_shopee_redirect_from_url_or_html(cur_url, cur_html)
    if hop0 and "share-video" in hop0.lower():
        return hop0, "", "hop0"

    # Thử giải lại link gốc bằng CHROME_UA (không redirect mù sang app deep-link), sau đó ANDROID_CHROME_UA
    async with httpx.AsyncClient(follow_redirects=True, timeout=14.0) as client:
        for ua_name, ua_str in (("pc", CHROME_UA), ("and", ANDROID_CHROME_UA), ("ios", IPHONE_UA)):
            target = raw_url
            for step in range(3):
                try:
                    r = await client.get(
                        target,
                        headers={
                            "User-Agent": ua_str,
                            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                            "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8",
                            "Sec-Fetch-Dest": "document",
                            "Sec-Fetch-Mode": "navigate",
                        },
                    )
                    final_u = str(r.url or target).strip()
                    body = r.text or ""
                    # Kiểm tra cả lịch sử redirect (r.history) xem có bước nào chứa share-video không
                    for hr in list(r.history) + [r]:
                        loc = hr.headers.get("location") or str(hr.url or "")
                        if "share-video" in loc.lower():
                            return loc, (body if hr is r else ""), f"{ua_name}_h{step}"
                        extracted_loc = _extract_shopee_redirect_from_url_or_html(loc, "")
                        if extracted_loc and "share-video" in extracted_loc.lower():
                            return extracted_loc, "", f"{ua_name}_q{step}"

                    if "share-video" in final_u.lower():
                        return final_u, body, f"{ua_name}_s{step}"

                    nxt = _extract_shopee_redirect_from_url_or_html(final_u, body)
                    if nxt and nxt != target:
                        hop_notes.append(f"{ua_name}->{urlparse(nxt).netloc}")
                        if "share-video" in nxt.lower():
                            return nxt, "", f"{ua_name}_js{step}"
                        target = nxt
                        continue
                    hop_notes.append(f"{ua_name}={r.status_code}:{urlparse(final_u).netloc}")
                    break
                except Exception as exc:
                    hop_notes.append(f"{ua_name}=err:{str(exc)[:16]}")
                    break

    return cur_url, cur_html, ",".join(hop_notes) or "unresolved"


def _build_shopee_clean_cdn_candidates(wm_url: str) -> List[Tuple[str, str]]:
    """
    Từ link watermarkVideoUrl của Shopee VOD (VD: .../mms/vn-11110124-6va0n-mqymwd4hi61858.16003551784719386.7729.mp4),
    tách phần gốc `vn-11110124-6va0n-mqymwd4hi61858` và sinh danh sách các đường dẫn bản KHÔNG LOGO trên chính CDN Shopee.
    """
    u = unescape_url(wm_url)
    if not u.startswith("http"):
        return []
    parsed = urlparse(u)
    path = parsed.path or ""
    if "/" not in path:
        return []
    dir_path, fname = path.rsplit("/", 1)
    if not fname.lower().endswith(".mp4"):
        return []

    parts = fname.split(".")
    if len(parts) < 3:
        clean_base = re.sub(r"(?:_wm|-wm|watermark)$", "", parts[0], flags=re.I)
        if clean_base and clean_base != parts[0]:
            base_prefix = f"{parsed.scheme}://{parsed.netloc}{dir_path}/{clean_base}"
            return [("strip_wm", f"{base_prefix}.mp4")]
        return []

    base_id = parts[0]
    if len(base_id) < 10:
        return []

    base_prefix = f"{parsed.scheme}://{parsed.netloc}{dir_path}/{base_id}"
    wm_norm = _normalize_url_key(u)

    # Bao phủ cả bản phát chuẩn (.default.mp4 — H.264 mở mượt mọi trình duyệt), các profile HD/SD và bản gốc (.mp4)
    profiles = [
        ("p_default", f"{base_prefix}.default.mp4"),
        ("p_1600008", f"{base_prefix}.1600008.mp4"),
        ("p_1600005", f"{base_prefix}.1600005.mp4"),
        ("p_1600009", f"{base_prefix}.1600009.mp4"),
        ("p_1600010", f"{base_prefix}.1600010.mp4"),
        ("p_1600007", f"{base_prefix}.1600007.mp4"),
        ("p_1600004", f"{base_prefix}.1600004.mp4"),
        ("p_1600325", f"{base_prefix}.1600325.mp4"),
        ("p_1600315", f"{base_prefix}.1600315.mp4"),
        ("p_1080p", f"{base_prefix}.1080p.mp4"),
        ("p_720p", f"{base_prefix}.720p.mp4"),
        ("p_ori", f"{base_prefix}.ori.mp4"),
        ("raw_mp4", f"{base_prefix}.mp4"),
    ]
    return [(tag, cand) for tag, cand in profiles if _normalize_url_key(cand) != wm_norm]


def _ffprobe_remote_mp4_sync(url: str, referer: str, ua: str = "") -> Dict[str, Any]:
    """
    Kiểm tra codec thật (h264 vs hevc, pix_fmt yuv420p vs 10-bit, độ phân giải) của link MP4 từ xa bằng ffprobe
    mà KHÔNG cần tải toàn bộ file (chỉ đọc phần header/moov qua HTTP Range trong ~0.5-1.5s).
    """
    res: Dict[str, Any] = {
        "ok": False,
        "v_codec": "",
        "v_pix": "",
        "a_codec": "",
        "width": 0,
        "height": 0,
        "browser_playable": False,
    }
    try:
        cmd = ["ffprobe", "-v", "error", "-user_agent", ua or IPHONE_UA]
        if referer:
            cmd += ["-headers", f"Referer: {referer}\r\n"]
        cmd += [
            "-show_entries", "stream=codec_type,codec_name,pix_fmt,width,height",
            "-of", "json",
            url,
        ]
        pr = subprocess.run(cmd, capture_output=True, text=True, timeout=6)
        info = json.loads(pr.stdout or "{}")
        streams = info.get("streams") or []
        for s in streams:
            ctype = s.get("codec_type")
            if ctype == "video" and not res["v_codec"]:
                res["v_codec"] = str(s.get("codec_name") or "").lower()
                res["v_pix"] = str(s.get("pix_fmt") or "").lower()
                res["width"] = int(s.get("width") or 0)
                res["height"] = int(s.get("height") or 0)
            elif ctype == "audio" and not res["a_codec"]:
                res["a_codec"] = str(s.get("codec_name") or "").lower()

        v_ok = (res["v_codec"] == "h264") and (not res["v_pix"] or res["v_pix"] in ("yuv420p", "yuvj420p"))
        a_ok = (not res["a_codec"]) or (res["a_codec"] in ("aac", "mp3"))
        res["ok"] = bool(res["v_codec"])
        res["browser_playable"] = bool(v_ok and a_ok)
    except Exception:
        pass
    return res


def _transcode_url_to_h264_mp4_sync(
    url: str,
    referer: str,
    plat: str,
    safe_id: str,
    title: str,
    tag: str,
    ua: str = "",
) -> Optional[Dict[str, Any]]:
    """
    Chuyển mã dự phòng sang chuẩn H.264 yuv420p + AAC + faststart (tối đa 720p) khi nguồn là HEVC/H.265/AV1/VP9
    để phát đủ HÌNH & TIẾNG và xuất video mượt 100% trên mọi trình duyệt (PC, iPhone, Android).
    """
    cleanup_old_tmp_files(600)
    fid = uuid.uuid4().hex[:14]
    out_mp4 = os.path.join(TMP_DL_DIR, f"{fid}.mp4")
    use_ua = ua or (IPHONE_UA if plat in ("shopee", "douyin") else CHROME_UA)
    cmd = ["ffmpeg", "-y", "-user_agent", use_ua]
    if referer:
        cmd += ["-headers", f"Referer: {referer}\r\n"]
    cmd += [
        "-i", url,
        "-vf", "scale='min(720,iw)':-2",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "24", "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", "128k",
        "-movflags", "+faststart",
        out_mp4,
    ]
    try:
        subprocess.run(cmd, capture_output=True, timeout=36)
        if os.path.isfile(out_mp4) and os.path.getsize(out_mp4) > 15000:
            file_key = os.path.basename(out_mp4)
            plat_label = "Shopee Video KHÔNG LOGO" if plat == "shopee" else f"{plat.upper()} không logo"
            return {
                "ok": True,
                "platform": plat,
                "title": title,
                "filename": f"{plat}_{safe_id}.mp4",
                "localPath": f"/api/file/{file_key}",
                "videoUrl": f"local://{file_key}",
                "merged": True,
                "size": os.path.getsize(out_mp4),
                "noWatermark": True,
                "message": f"✅ Đã lấy & chuẩn hóa H.264 {plat_label} ({tag})!",
            }
    except Exception:
        pass
    try:
        if os.path.isfile(out_mp4):
            os.remove(out_mp4)
    except Exception:
        pass
    return None


async def _ensure_remote_video_h264_playable(res: Dict[str, Any], require_audio: bool = False) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
    """
    Kiểm tra codec thật của videoUrl từ xa bằng ffprobe (~0.6-1.2s, 0 RAM):
    - Nếu đã là H.264 yuv420p (+ AAC/MP3) -> giữ nguyên tải thẳng cực nhanh.
    - Nếu là H.265/HEVC/AV1/VP9/10-bit -> tự chuyển chuẩn sang H.264/AAC bằng FFmpeg để không bị mất hình khi xem & xuất!
    - Nếu `require_audio=True` (dùng cho Facebook HTML) mà luồng không có audio -> báo False để nhảy sang yt-dlp ghép đủ tiếng.
    """
    if not res or not res.get("ok"):
        return res, {}
    if res.get("localPath") or res.get("merged"):
        return res, {"ok": True, "browser_playable": True}
    vurl = str(res.get("videoUrl") or "").strip()
    if not vurl.startswith("http"):
        return res, {}

    plat = str(res.get("platform") or "video")
    referer = str(res.get("referer") or "")
    ua = str(res.get("ua") or "")
    pinfo = await asyncio.to_thread(_ffprobe_remote_mp4_sync, vurl, referer, ua or (IPHONE_UA if plat in ("shopee", "douyin") else CHROME_UA))
    print(
        f"[CODEC CHECK:{plat.upper()}] ok={pinfo['ok']} v={pinfo['v_codec']}/{pinfo['v_pix']} "
        f"a={pinfo['a_codec'] or 'none'} {pinfo['width']}x{pinfo['height']} play={pinfo['browser_playable']}",
        flush=True,
    )

    if not pinfo.get("ok"):
        # ffprobe không đọc được từ xa (có thể CDN chặn ffprobe UA) -> giữ nguyên để trình duyệt/proxy thử tải
        return res, pinfo

    if require_audio and not pinfo.get("a_codec"):
        # Luồng Facebook video-only (DASH tách riêng hình) -> từ chối để tầng sau ghép đủ hình + tiếng!
        return None, pinfo

    if pinfo.get("browser_playable"):
        return res, pinfo

    # Video là HEVC/H.265/VP9/AV1 hoặc 10-bit -> tự chuyển chuẩn sang H.264/AAC!
    safe_id = re.sub(r"[^A-Za-z0-9]", "", str(res.get("filename") or ""))[:14] or str(int(time.time()))
    async with MERGE_SEMAPHORE:
        tc = await asyncio.to_thread(
            _transcode_url_to_h264_mp4_sync,
            vurl,
            referer,
            plat,
            safe_id,
            str(res.get("title") or f"{plat}_{safe_id}"),
            f"H264:{pinfo.get('v_codec') or 'fix'}",
            ua,
        )
    if tc and tc.get("ok"):
        return tc, pinfo
    return res, pinfo


async def _probe_shopee_clean_variants(wm_url: str, sv_host: str) -> Tuple[Optional[str], str, bool, str]:
    """
    Dò SONG SONG các bản MP4 KHÔNG LOGO trên CDN Shopee, sau đó kiểm tra codec thực tế bằng `ffprobe`:
    - Ưu tiên TUYỆT ĐỐI bản sạch chuẩn H.264 (`yuv420p`) để phát mượt đủ cả HÌNH lẫn TIẾNG trên mọi trình duyệt (tránh lỗi chỉ có tiếng mất hình do HEVC 10-bit trên `raw_mp4`!).
    - Nếu có nhiều bản H.264 sạch (<= 35 MB) -> chọn bản độ phân giải cao nhất.
    - Trả về (clean_url_or_None, best_tag, needs_transcode, probe_summary).
    """
    candidates = _build_shopee_clean_cdn_candidates(wm_url)
    if not candidates:
        return None, "", False, "no_cands"

    referer = f"https://{sv_host}/"
    headers = {
        "User-Agent": IPHONE_UA,
        "Referer": referer,
        "Range": "bytes=0-63",
    }

    async def _check_one(client: httpx.AsyncClient, idx: int, tag: str, cand_url: str) -> Tuple[int, str, str, int, str]:
        try:
            async with client.stream("GET", cand_url, headers=headers) as resp:
                if resp.status_code not in (200, 206):
                    return idx, tag, "", 0, f"{tag}:{resp.status_code}"
                ctype = (resp.headers.get("content-type") or "").lower()
                if "text/html" in ctype or "xml" in ctype or "json" in ctype:
                    return idx, tag, "", 0, f"{tag}:badtype"

                total_bytes = 0
                cr = resp.headers.get("content-range") or ""
                m_cr = re.search(r"/(\d+)$", cr.strip())
                if m_cr:
                    total_bytes = int(m_cr.group(1))
                elif resp.headers.get("content-length") and resp.headers["content-length"].isdigit():
                    total_bytes = int(resp.headers["content-length"])

                head_bytes = b""
                async for chunk in resp.aiter_bytes(chunk_size=128):
                    head_bytes += chunk
                    if len(head_bytes) >= 64:
                        break

                if b"ftyp" not in head_bytes[:32]:
                    return idx, tag, "", 0, f"{tag}:no_ftyp"
                if total_bytes and total_bytes < 20000:
                    return idx, tag, "", 0, f"{tag}:tiny"
                return idx, tag, cand_url, total_bytes, f"{tag}:OK({total_bytes // 1024}KB)"
        except Exception:
            return idx, tag, "", 0, f"{tag}:err"

    async with httpx.AsyncClient(follow_redirects=True, timeout=5.0) as client:
        results = await asyncio.gather(*[_check_one(client, i, tag, cu) for i, (tag, cu) in enumerate(candidates)])

    oks = [r for r in results if r[2]]
    summary = " | ".join(r[4] for r in oks) or " | ".join(r[4] for r in results[:5])
    print(f"[SHOPEE CLEAN PROBE] {summary}", flush=True)
    if not oks:
        return None, "", False, summary

    # Kiểm tra codec thực tế (H.264 vs HEVC 10-bit) song song trên tối đa 4 bản OK
    # (ưu tiên kiểm tra các bản nhẹ/profile trước, raw_mp4 sau)
    oks.sort(key=lambda r: (r[1] == "raw_mp4", r[0]))
    to_inspect = oks[:4]
    probe_infos = await asyncio.gather(*[asyncio.to_thread(_ffprobe_remote_mp4_sync, r[2], referer) for r in to_inspect])

    codec_logs: List[str] = []
    playable_list: List[Tuple[int, int, str, str, int]] = []  # (score, height, tag, url, total_bytes)
    non_playable_list: List[Tuple[int, str, str]] = []  # (total_bytes, tag, url)

    for (idx, tag, cand_url, total_bytes, _), pinfo in zip(to_inspect, probe_infos):
        vc = pinfo["v_codec"] or "?"
        vp = pinfo["v_pix"] or "?"
        wh = f"{pinfo['width']}x{pinfo['height']}"
        kb = total_bytes // 1024
        codec_logs.append(f"{tag}={vc}/{vp}/{wh}/{kb}KB/{'PLAY' if pinfo['browser_playable'] else 'NEED_FIX'}")

        if pinfo["browser_playable"]:
            # Ưu tiên H.264 yuv420p dưới 35MB, độ phân giải nét hơn đứng trước
            sc = 1000 if (total_bytes == 0 or total_bytes <= 35 * 1024 * 1024) else 500
            sc += min(300, max(pinfo["width"], pinfo["height"]) // 5)
            playable_list.append((sc, max(pinfo["width"], pinfo["height"]), tag, cand_url, total_bytes))
        else:
            non_playable_list.append((total_bytes or 999999999, tag, cand_url))

    print(f"[SHOPEE CODEC] {' | '.join(codec_logs)}", flush=True)

    # 1. Nếu có bất kỳ bản sạch nào chuẩn H.264/AAC mở trực tiếp mượt trên mọi trình duyệt -> chọn ngay!
    if playable_list:
        playable_list.sort(key=lambda x: (x[0], x[1]), reverse=True)
        _, _, best_tag, best_url, _ = playable_list[0]
        return best_url, best_tag, False, " | ".join(codec_logs)

    # 2. Nếu tất cả bản sạch đều là HEVC/H.265 -> chọn bản dung lượng nhỏ nhất để FFmpeg chuyển sang H.264 nhanh nhất!
    non_playable_list.sort(key=lambda x: x[0])
    _, best_tag, best_url = non_playable_list[0]
    return best_url, best_tag, True, " | ".join(codec_logs)


async def extract_shopee_video(raw_url: str, canonical_url: str, prefetched_html: str = "") -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Tải video từ App & Web Shopee Video v1.7.3 (KHÔNG LOGO + ĐẢM BẢO ĐỦ HÌNH & TIẾNG H.264/AAC):
    1. Giải link nút chia sẻ App (vn.shp.ee / shp.ee / s.shopee.vn / universal-link) -> sv.shopee.vn/share-video/...
    2. Phân tích HTML/JSON lấy link video & tiêu đề.
    3. Dò SONG SONG bản gốc KHÔNG LOGO trên CDN Shopee và kiểm tra codec bằng `ffprobe`:
       - Tự động ưu tiên bản sạch chuẩn H.264 `yuv420p` (như `.default.mp4` hoặc profile HD H.264) thay vì trả thẳng `raw_mp4` HEVC 10-bit gây lỗi "có tiếng không có hình"!
       - Nếu CDN chỉ có bản sạch dạng HEVC -> tự động chuyển chuẩn sang H.264/AAC qua FFmpeg trước khi gửi về web.
    """
    diags: List[str] = []
    cur_url = canonical_url or raw_url
    low_u = cur_url.lower()

    if ("vod.susercontent.com" in low_u or "cvf.shopee." in low_u) and ".mp4" in low_u:
        clean_direct, clean_tag, needs_tc, _ = await _probe_shopee_clean_variants(cur_url, "sv.shopee.vn")
        chosen_u = clean_direct or cur_url
        if needs_tc:
            async with MERGE_SEMAPHORE:
                res_tc = await asyncio.to_thread(_transcode_url_to_h264_mp4_sync, chosen_u, "https://sv.shopee.vn/", "shopee", str(int(time.time())), f"shopee_{int(time.time())}", clean_tag or "CDN")
            if res_tc:
                return res_tc, f"direct_cdn_tc:{clean_tag}"
        return {
            "ok": True,
            "platform": "shopee",
            "title": f"shopee_{int(time.time())}",
            "filename": f"shopee_{int(time.time())}.mp4",
            "videoUrl": chosen_u,
            "referer": "https://sv.shopee.vn/",
            "ua": IPHONE_UA,
            "message": f"✅ Đã lấy video Shopee Video KHÔNG LOGO ({clean_tag or 'CDN'})!",
        }, f"direct_cdn:{clean_tag or 'orig'}"

    # Bước 1: Giải link rút gọn từ App (vn.shp.ee/...) sang sv.shopee.vn/share-video/...
    cur_url, cur_html, resolve_note = await _resolve_shopee_short_url(raw_url, cur_url, prefetched_html)
    diags.append(f"res={resolve_note}")

    share_id = _extract_shopee_share_id(cur_url) or _extract_shopee_share_id(raw_url)
    safe_id = re.sub(r"[^A-Za-z0-9]", "", share_id)[:14] or str(int(time.time()))
    parsed_cur = urlparse(cur_url)
    sv_host = parsed_cur.netloc if "sv.shopee." in (parsed_cur.netloc or "").lower() else "sv.shopee.vn"
    diags.append(f"sid={safe_id[:8]}")

    async def _finalize_shopee_url(vurl: str, title: str, suspect_wm: bool, tag: str, needs_transcode: bool = False) -> Dict[str, Any]:
        if needs_transcode:
            async with MERGE_SEMAPHORE:
                res_tc = await asyncio.to_thread(_transcode_url_to_h264_mp4_sync, vurl, f"https://{sv_host}/", "shopee", safe_id, title, tag)
            if res_tc and res_tc.get("ok"):
                return res_tc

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
                    f"✅ Đã lấy video Shopee Video KHÔNG LOGO ({tag} • MP4 H.264)!"
                    if not suspect_wm
                    else f"✅ Đã lấy video Shopee Video ({tag} — nguồn Shopee chỉ cấp bản này)!"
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
            "noWatermark": not suspect_wm,
            "message": (
                f"✅ Đã lấy video Shopee Video KHÔNG LOGO ({tag})!"
                if not suspect_wm
                else f"✅ Đã lấy video Shopee Video ({tag} — nguồn Shopee chỉ lưu bản có logo)!"
            ),
        }

    fallback_wm_result: Optional[Tuple[str, str, str]] = None

    # Bước 2: Phân tích HTML đã giải sẵn (nếu có)
    if cur_html:
        vurl, title, suspect_wm, note, src_tag = _parse_shopee_html(cur_html, safe_id)
        diags.append(f"pre={note}")
        if vurl and not suspect_wm:
            print(f"[SHOPEE OK CLEAN] {' | '.join(diags)}", flush=True)
            return await _finalize_shopee_url(vurl, title, False, src_tag), " | ".join(diags)
        if vurl and fallback_wm_result is None:
            fallback_wm_result = (vurl, title, src_tag)

    # Bước 3: Tải trang share-video nếu Bước 2 chưa có kết quả
    fetch_urls = [cur_url]
    if share_id:
        clean_sv = f"https://{sv_host}/share-video/{quote(share_id, safe='=')}"
        if clean_sv not in fetch_urls:
            fetch_urls.insert(0, clean_sv)

    if fallback_wm_result is None:
        async with httpx.AsyncClient(follow_redirects=True, timeout=14.0) as client:
            for idx_u, target_u in enumerate(fetch_urls[:2]):
                for ua_tag, ua_str in (("ios", IPHONE_UA), ("pc", CHROME_UA)):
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
                        vurl, title, suspect_wm, note, src_tag = _parse_shopee_html(r.text or "", safe_id)
                        diags.append(f"h{idx_u}_{ua_tag}={r.status_code}:{note}")
                        if vurl and not suspect_wm:
                            print(f"[SHOPEE OK CLEAN] {' | '.join(diags)}", flush=True)
                            return await _finalize_shopee_url(vurl, title, False, src_tag), " | ".join(diags)
                        if vurl and fallback_wm_result is None:
                            fallback_wm_result = (vurl, title, src_tag)
                            break
                        if note == "captcha":
                            break
                    except Exception as exc:
                        diags.append(f"h{idx_u}_{ua_tag}=err:{str(exc)[:16]}")
                if fallback_wm_result is not None:
                    break

    # Bước 4: Đã có `watermarkVideoUrl` -> dò SONG SONG bản gốc KHÔNG LOGO + kiểm tra codec H.264 bằng ffprobe!
    if fallback_wm_result is not None:
        wm_vurl, title, src_tag = fallback_wm_result
        clean_cdn_url, clean_tag, needs_tc, probe_summary = await _probe_shopee_clean_variants(wm_vurl, sv_host)
        diags.append(f"probe={clean_tag or 'none'}")
        if clean_cdn_url:
            print(f"[SHOPEE OK CLEAN CDN] {clean_tag} (tc={needs_tc}) | {' | '.join(diags)}", flush=True)
            return await _finalize_shopee_url(clean_cdn_url, title, False, f"CDN:{clean_tag}", needs_transcode=needs_tc), " | ".join(diags)

        print(f"[SHOPEE OK FALLBACK] {src_tag} | {' | '.join(diags)} | {probe_summary[:120]}", flush=True)
        return await _finalize_shopee_url(wm_vurl, title, True, src_tag), " | ".join(diags)

    # Bước 5: Dự phòng cuối qua yt-dlp
    async with MERGE_SEMAPHORE:
        res_ydl, err_ydl = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, fetch_urls[0], False, None, 12)
    if res_ydl and res_ydl.get("ok"):
        res_ydl["platform"] = "shopee"
        res_ydl["message"] = "✅ Đã lấy video Shopee Video (Server PA2)!"
        print(f"[SHOPEE OK YDL] {' | '.join(diags)}", flush=True)
        return res_ydl, " | ".join(diags)
    if err_ydl:
        diags.append(f"ydl={err_ydl[:35]}")

    summary = " | ".join(diags)
    print(f"[SHOPEE FAIL] {summary}", flush=True)
    return None, summary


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

    # Bóc tiêu đề dự phòng từ JSON desc / meta nếu rơi vào nhánh regex
    for dy_tp in (
        r'"desc"\s*:\s*"((?:[^"\\]|\\.){2,300})"',
        r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']',
        r'<title[^>]*>([^<]+)</title>',
    ):
        m_dt = re.search(dy_tp, html_txt, re.I)
        if m_dt and m_dt.group(1):
            ct_dy = clean_title(m_dt.group(1), "")
            if ct_dy:
                title = ct_dy
                break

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
                if rj.get("code") == 0 and isinstance(data, dict):
                    imgs = data.get("images")
                    raw_play = str(data.get("play") or data.get("hdplay") or data.get("wmplay") or "")
                    if (isinstance(imgs, list) and len(imgs) > 0) or ".mp3" in raw_play.lower():
                        return None, "slide"
                    if raw_play:
                        vurl = raw_play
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


# =============================================================================
# FACEBOOK REELS / VIDEO / SHARE EXTRACTOR (v1.7.8 — KHÓA ĐÚNG VID_ID, CHỐNG NHẦM VIDEO 6S & LẤY ĐỦ TIÊU ĐỀ)
# =============================================================================
def _extract_fb_video_id(url: str) -> str:
    if not url:
        return ""
    for pat in (
        r"/(?:reel|reels|videos?)/(\d{8,24})",
        r"[?&](?:v|story_fbid|video_id)=(\d{8,24})",
        r"/posts/(\d{8,24})",
    ):
        m = re.search(pat, url, re.I)
        if m:
            return m.group(1)
    return ""


def _extract_fb_canonical_url_from_html(html_txt: str) -> str:
    """Chỉ lấy URL thật từ og:url / link canonical (KHÔNG quét bừa link Reels gợi ý trong trang!)."""
    if not html_txt:
        return ""
    for pat in (
        r'<meta[^>]+property=["\']og:url["\'][^>]+content=["\'](https?://[^"\']+)["\']',
        r'<meta[^>]+content=["\'](https?://[^"\']+)["\'][^>]+property=["\']og:url["\']',
        r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\'](https?://[^"\']+)["\']',
        r'<link[^>]+href=["\'](https?://[^"\']+)["\'][^>]+rel=["\']canonical["\']',
    ):
        m = re.search(pat, html_txt, re.I)
        if m and m.group(1):
            u = unescape_url(html_lib.unescape(m.group(1)))
            if "facebook.com" in u.lower() and _extract_fb_video_id(u):
                return u
    return ""


def _extract_fb_title_from_text(txt: str, vid_id: str = "") -> str:
    """
    Trích xuất tiêu đề/caption thật của Facebook Reels/Video:
    - Nếu có `vid_id`, ưu tiên tìm JSON caption nằm ngay gần `vid_id` trước (tránh dính bình luận/video gợi ý!).
    - Hỗ trợ đầy đủ cấu trúc Facebook 2025-2026 `"message":{"ranges":[],...,"text":"..."}` và meta 2 chiều.
    """
    if not txt or len(txt) < 80:
        return ""

    json_title_pats = (
        r'"savable_description"\s*:\s*\{[^{}]{0,300}"text"\s*:\s*"((?:[^"\\]|\\.){2,400})"',
        r'"message"\s*:\s*\{[^{}]{0,450}"text"\s*:\s*"((?:[^"\\]|\\.){2,400})"',
        r'"reel_caption"\s*:\s*"((?:[^"\\]|\\.){2,300})"',
        r'"video_title"\s*:\s*"((?:[^"\\]|\\.){2,300})"',
        r'"title"\s*:\s*\{[^{}]{0,200}"text"\s*:\s*"((?:[^"\\]|\\.){2,300})"',
    )

    # 1. Tìm đúng trong vùng JSON xung quanh vid_id trước tiên
    if vid_id:
        for m_id in re.finditer(re.escape(vid_id), txt):
            pos = m_id.start()
            chunk = txt[max(0, pos - 1200) : min(len(txt), pos + 6000)]
            for tp in json_title_pats:
                mt = re.search(tp, chunk, re.I)
                if mt and mt.group(1):
                    ct = clean_title(mt.group(1), "")
                    if ct and not _is_generic_title(ct):
                        return ct
            # Tránh quét quá nhiều lần nếu vid_id lặp lại hàng chục lần
            if pos > 300000:
                break

    # 2. Ưu tiên thẻ meta og:description / og:title / description / title của chính trang (luôn thuộc đúng bài viết!)
    for tp in (
        r'<meta[^>]+property=["\']og:description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:description["\']',
        r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+name=["\']description["\']',
        r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:title["\']',
        r'<meta[^>]+name=["\']twitter:title["\'][^>]+content=["\']([^"\']+)["\']',
        r'<title[^>]*>([^<]+)</title>',
    ):
        mt = re.search(tp, txt, re.I)
        if mt and mt.group(1):
            ct = clean_title(mt.group(1), "")
            if ct and not _is_generic_title(ct):
                return ct

    # 3. Dự phòng JSON toàn trang nếu meta bị ẩn
    for tp in json_title_pats:
        mt = re.search(tp, txt, re.I)
        if mt and mt.group(1):
            ct = clean_title(mt.group(1), "")
            if ct and not _is_generic_title(ct):
                return ct

    return ""


def _parse_fb_html_video(
    html_txt: str,
    fallback_title: str = "Facebook Video",
    vid_id: str = "",
    allow_unscoped: bool = False,
) -> Tuple[str, str]:
    """
    Bóc link MP4 & tiêu đề Facebook AN TOÀN TUYỆT ĐỐI:
    - KHÔNG BAO GIỜ quét mù `video.*.mp4` toàn trang (nguyên nhân gây lấy nhầm video lạ 6 giây!).
    - Khi có `vid_id` và `allow_unscoped=False` (trang /reel/ hoặc /watch/ có nhiều video gợi ý):
      CHỈ lấy `browser_native_*` / `playable_url*` nằm trong cụm JSON gắn liền với đúng `vid_id` đó!
    - Chỉ cho phép quét toàn trang khi `allow_unscoped=True` (trang đơn `/plugins/video.php`).
    """
    if not html_txt or len(html_txt) < 200:
        return "", fallback_title

    url_pats = (
        r'"browser_native_hd_url"\s*:\s*"([^"]+)"',
        r'"browser_native_sd_url"\s*:\s*"([^"]+)"',
        r'"playable_url_quality_hd"\s*:\s*"([^"]+)"',
        r'"playable_url"\s*:\s*"([^"]+)"',
        r'"progressive_url"\s*:\s*"([^"]+)"',
        r'"hd_src_no_ratelimit"\s*:\s*"([^"]+)"',
        r'"hd_src"\s*:\s*"([^"]+)"',
        r'"sd_src_no_ratelimit"\s*:\s*"([^"]+)"',
        r'"sd_src"\s*:\s*"([^"]+)"',
        r'\\"browser_native_hd_url\\"\s*:\s*\\"([^\\"]+)\\"',
        r'\\"browser_native_sd_url\\"\s*:\s*\\"([^\\"]+)\\"',
        r'\\"playable_url_quality_hd\\"\s*:\s*\\"([^\\"]+)\\"',
        r'\\"playable_url\\"\s*:\s*\\"([^\\"]+)\\"',
    )

    def _find_url_in_slice(chunk: str) -> str:
        for pat in url_pats:
            m = re.search(pat, chunk)
            if m and m.group(1):
                cand = unescape_url(m.group(1))
                low_c = cand.lower()
                if (
                    cand.startswith("http")
                    and "fbcdn" in low_c
                    and not any(bad in low_c for bad in ("rsrc.php", "bytestart=", "byteend=", "dash_", ".m3u8", ".mpd"))
                ):
                    return cand
        return ""

    video_url = ""
    if vid_id:
        # Khóa chặt quanh vị trí chứa đúng vid_id (cửa sổ hẹp để không dính sang reel gợi ý tiếp theo!)
        checked_windows = 0
        for m_id in re.finditer(rf'["\\/:=]{re.escape(vid_id)}["\\/&?,\s}}]', html_txt):
            pos = m_id.start()
            # Ưu tiên cửa sổ phía sau vid_id (nơi Facebook đặt metadata & browser_native_* của chính video đó)
            win = html_txt[max(0, pos - 400) : min(len(html_txt), pos + 5500)]
            cand = _find_url_in_slice(win)
            if cand:
                video_url = cand
                break
            checked_windows += 1
            if checked_windows >= 16:
                break

    if not video_url and (allow_unscoped or not vid_id):
        video_url = _find_url_in_slice(html_txt)

    found_title = _extract_fb_title_from_text(html_txt, vid_id=vid_id)
    return video_url, (found_title or fallback_title)


async def _fetch_fb_og_title(candidate_urls: List[str], vid_id: str = "") -> str:
    """
    Lấy tiêu đề thật Facebook Reels/Video SONG SONG (tối đa 4.5s tổng thời gian, không bao giờ gây timeout!).
    """
    seen: Set[str] = set()
    targets: List[str] = []
    for u in candidate_urls:
        u_clean = (u or "").strip()
        if u_clean.startswith("http") and u_clean not in seen:
            seen.add(u_clean)
            targets.append(u_clean)
    if not targets:
        return ""

    async def _one(u: str, hdrs: Dict[str, str]) -> str:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=4.5) as client:
                r = await client.get(u, headers=hdrs)
                t = _extract_fb_title_from_text(r.text or "", vid_id=vid_id)
                return t if (t and not _is_generic_title(t)) else ""
        except Exception:
            return ""

    tasks = [
        _one(targets[0], {"User-Agent": "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)", "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8"}),
        _one(targets[0], {"User-Agent": "Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)", "Accept-Language": "vi-VN,vi;q=0.9"}),
        _one("https://www.facebook.com/plugins/video.php?href=" + quote(targets[0].split("?")[0], safe="") + "&show_text=1&width=560", {"User-Agent": CHROME_UA, "Accept-Language": "vi-VN,vi;q=0.9"}),
    ]
    if len(targets) > 1:
        tasks.append(_one(targets[1], {"User-Agent": "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)", "Accept-Language": "vi-VN,vi;q=0.9"}))

    res_list = await asyncio.gather(*tasks)
    for t in res_list:
        if t and not _is_generic_title(t):
            return t
    return ""


async def _extract_fb_via_external_gateways(target_url: str, vid_id: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """Chạy SONG SONG các cổng bóc tách Facebook ngoài IP Render (vượt chặn IP AWS 100%)."""
    base_hdrs = {
        "User-Agent": CHROME_UA,
        "Accept": "*/*",
        "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8",
    }

    def _pick_best_mp4_link(html_frag: str) -> Tuple[str, str]:
        if not html_frag:
            return "", ""
        title = ""
        for g_pat in (
            r"<h3[^>]*>([\s\S]*?)</h3>",
            r'class=["\'][^"\']*results-item-text[^"\']*["\'][^>]*>([\s\S]*?)</div>',
            r'class=["\'][^"\']*(?:video-title|content|caption)[^"\']*["\'][^>]*>([\s\S]*?)</(?:div|p|span|h\d)>',
            r"<p[^>]*>([\s\S]{4,260}?)</p>",
        ):
            m_t = re.search(g_pat, html_frag, re.I)
            if m_t:
                cand_gt = clean_title(re.sub(r"<[^>]+>", " ", m_t.group(1)), "")
                if cand_gt and not _is_generic_title(cand_gt) and not any(skip in cand_gt.lower() for skip in ("download", "fdownloader", "getmyfb", "mp4", "render")):
                    title = cand_gt
                    break

        links = re.findall(r'<a[^>]+href=["\'](https?://[^"\']+)["\'][^>]*>([\s\S]*?)</a>', html_frag, re.I)
        best_u = ""
        best_sc = -1
        for href, inner in links:
            u = html_lib.unescape(href).strip()
            low_u = u.lower()
            txt = re.sub(r"<[^>]+>", " ", inner).lower()
            if any(b in txt for b in ("mp3", "audio", "render", "convert")):
                continue
            if any(b in low_u for b in (".mp3", "fdownloader.net", "getmyfb.com", "fdown.net", "facebook.com", "twitter.com", "instagram.com", "t.me/", "javascript:")):
                continue
            if not any(ok in low_u for ok in ("fbcdn", ".mp4", "snapcdn", "dl.", "cdn", "download", "video")):
                if "hd" not in txt and "sd" not in txt and "720" not in txt and "download" not in txt:
                    continue
            sc = 10
            if "720" in txt or "hd" in txt:
                sc += 35
            elif "1080" in txt:
                sc += 30
            elif "sd" in txt or "360" in txt:
                sc += 15
            if "fbcdn" in low_u or "snapcdn" in low_u or ".mp4" in low_u:
                sc += 25
            if sc > best_sc:
                best_sc = sc
                best_u = u
        return best_u, title

    async def _try_fdownloader() -> Tuple[Optional[Dict[str, Any]], str]:
        for ep, org in (
            ("https://v3.fdownloader.net/api/ajaxSearch", "https://fdownloader.net"),
            ("https://fdownloader.net/api/ajaxSearch", "https://fdownloader.net"),
        ):
            try:
                async with httpx.AsyncClient(follow_redirects=True, timeout=8.5) as client:
                    r = await client.post(
                        ep,
                        data={"q": target_url, "lang": "en", "web": "fdownloader.net", "v": "v2", "w": ""},
                        headers={
                            **base_hdrs,
                            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                            "Origin": org,
                            "Referer": org + "/en",
                            "X-Requested-With": "XMLHttpRequest",
                        },
                    )
                    if r.status_code != 200:
                        continue
                    j = r.json()
                    html_frag = str(j.get("data") or "")
                    vurl, title = _pick_best_mp4_link(html_frag)
                    if vurl.startswith("http"):
                        return {
                            "ok": True,
                            "platform": "facebook",
                            "title": title or (f"Facebook Reel {vid_id}" if vid_id else "Facebook Video"),
                            "filename": f"fb_{vid_id or int(time.time())}.mp4",
                            "videoUrl": vurl,
                            "referer": "https://www.facebook.com/",
                            "ua": CHROME_UA,
                            "message": "✅ Đã lấy video Facebook (Kênh FDownloader)!",
                        }, "fdl=ok"
            except Exception:
                continue
        return None, "fdl=fail"

    async def _try_getmyfb() -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=8.5) as client:
                r = await client.post(
                    "https://getmyfb.com/process",
                    data={"id": target_url, "locale": "en"},
                    headers={
                        **base_hdrs,
                        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                        "Origin": "https://getmyfb.com",
                        "Referer": "https://getmyfb.com/",
                        "HX-Request": "true",
                        "HX-Target": "target",
                    },
                )
                if r.status_code != 200:
                    return None, f"gmf={r.status_code}"
                vurl, title = _pick_best_mp4_link(r.text or "")
                if vurl.startswith("http"):
                    return {
                        "ok": True,
                        "platform": "facebook",
                        "title": title or (f"Facebook Reel {vid_id}" if vid_id else "Facebook Video"),
                        "filename": f"fb_{vid_id or int(time.time())}.mp4",
                        "videoUrl": vurl,
                        "referer": "https://www.facebook.com/",
                        "ua": CHROME_UA,
                        "message": "✅ Đã lấy video Facebook (Kênh GetMyFB)!",
                    }, "gmf=ok"
                return None, "gmf=no_mp4"
        except Exception as exc:
            return None, f"gmf=err:{str(exc)[:14]}"

    async def _try_fdown() -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=8.5) as client:
                r = await client.post(
                    "https://fdown.net/download.php",
                    data={"URLz": target_url},
                    headers={
                        **base_hdrs,
                        "Content-Type": "application/x-www-form-urlencoded",
                        "Origin": "https://fdown.net",
                        "Referer": "https://fdown.net/",
                    },
                )
                if r.status_code != 200:
                    return None, f"fdn={r.status_code}"
                txt = r.text or ""
                vurl = ""
                for pat in (
                    r'id=["\']hdlink["\'][^>]+href=["\'](https?://[^"\']+)["\']',
                    r'id=["\']sdlink["\'][^>]+href=["\'](https?://[^"\']+)["\']',
                    r'href=["\'](https?://[^"\']+)["\'][^>]+id=["\']hdlink["\']',
                    r'href=["\'](https?://[^"\']+)["\'][^>]+id=["\']sdlink["\']',
                ):
                    m = re.search(pat, txt, re.I)
                    if m:
                        vurl = html_lib.unescape(m.group(1)).strip()
                        break
                if vurl.startswith("http"):
                    fdn_title = ""
                    m_ft = re.search(r'class=["\'][^"\']*lib-header[^"\']*["\'][^>]*>([\s\S]*?)</div>', txt, re.I)
                    if m_ft:
                        fdn_title = clean_title(re.sub(r"<[^>]+>", " ", m_ft.group(1)), "")
                    return {
                        "ok": True,
                        "platform": "facebook",
                        "title": fdn_title or (f"Facebook Reel {vid_id}" if vid_id else "Facebook Video"),
                        "filename": f"fb_{vid_id or int(time.time())}.mp4",
                        "videoUrl": vurl,
                        "referer": "https://www.facebook.com/",
                        "ua": CHROME_UA,
                        "message": "✅ Đã lấy video Facebook (Kênh FDown)!",
                    }, "fdn=ok"
                return None, "fdn=no_mp4"
        except Exception as exc:
            return None, f"fdn=err:{str(exc)[:14]}"

    results = await asyncio.gather(_try_fdownloader(), _try_getmyfb(), _try_fdown())
    notes = []
    for res, note in results:
        notes.append(note)
        if res:
            return res, note
    return None, " | ".join(notes)


async def extract_facebook_video(raw_url: str, canonical_url: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Trích xuất Facebook Reels / Video / Share v1.7.8 (ổn định, nhanh, KHÔNG BAO GIỜ lấy nhầm video 6s):
    1. Giải link chia sẻ (share/r, share/v, fb.watch) bằng `og:url`/`canonical` để khóa đúng `vid_id` + lấy sẵn tiêu đề.
    2. Chạy SONG SONG `plugins/video.php` (embed đơn) + trang gốc khóa chặt theo `vid_id` (tối đa 7s).
    3. Thử `yt-dlp` (tự nhận đúng `vid_id`, ghép DASH HD+tiếng và lấy đúng tiêu đề/mô tả).
    4. Dự phòng SONG SONG các cổng ngoài IP Render (FDownloader, GetMyFB, FDown) truyền đúng link chuẩn `/reel/{vid_id}/`.
    5. Nếu vẫn thiếu tiêu đề -> gọi `_fetch_fb_og_title` song song (tối đa 4.5s) để điền tiêu đề thật.
    """
    diags: List[str] = []
    cur_url = canonical_url or raw_url
    vid_id = _extract_fb_video_id(cur_url) or _extract_fb_video_id(raw_url)
    nav_headers = {
        "User-Agent": CHROME_UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
    }

    best_title = ""

    # Bước 1: Nếu là link share/r, share/v hoặc fb.watch chưa ra ID -> giải 1 lượt qua facebookexternalhit lấy og:url & tiêu đề
    if not vid_id and any(k in cur_url.lower() for k in ("/share/", "fb.watch", "fb.me")):
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=8.0) as client:
                r_ext = await client.get(
                    cur_url,
                    headers={"User-Agent": "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)", "Accept-Language": "vi-VN,vi;q=0.9"},
                )
                body_ext = r_ext.text or ""
                # Chỉ tin URL redirect hoặc og:url / canonical (KHÔNG regex bừa cả trang dễ dính reel gợi ý!)
                resolved_cand = ""
                for hr in list(r_ext.history) + [r_ext]:
                    cu_h = hr.headers.get("location") or str(hr.url or "")
                    if _extract_fb_video_id(cu_h):
                        resolved_cand = cu_h
                        break
                if not resolved_cand:
                    resolved_cand = _extract_fb_canonical_url_from_html(body_ext)
                if resolved_cand:
                    vid_id = _extract_fb_video_id(resolved_cand)
                    if vid_id:
                        cur_url = f"https://www.facebook.com/reel/{vid_id}/" if "/reel" in resolved_cand.lower() else f"https://www.facebook.com/watch/?v={vid_id}"
                        diags.append("ext_id=ok")
                ext_t = _extract_fb_title_from_text(body_ext, vid_id=vid_id)
                if ext_t and not _is_generic_title(ext_t):
                    best_title = ext_t
        except Exception:
            pass

    diags.append(f"id={vid_id or 'none'}")
    clean_candidates = []
    if vid_id:
        is_reel_hint = "/reel" in cur_url.lower() or "/reel" in raw_url.lower() or "/share/r/" in raw_url.lower()
        primary_u = f"https://www.facebook.com/reel/{vid_id}/" if is_reel_hint else f"https://www.facebook.com/watch/?v={vid_id}"
        secondary_u = f"https://www.facebook.com/watch/?v={vid_id}" if is_reel_hint else f"https://www.facebook.com/reel/{vid_id}/"
        clean_candidates = [primary_u, secondary_u]
    else:
        clean_candidates = [cur_url]

    fallback_fb_title = f"Facebook Reel {vid_id}" if vid_id else "Facebook Video"

    async def _attach_fb_title(res_obj: Dict[str, Any]) -> Dict[str, Any]:
        nonlocal best_title
        cur_t = str(res_obj.get("title") or "").strip()
        if cur_t and not _is_generic_title(cur_t):
            return res_obj
        if best_title and not _is_generic_title(best_title):
            res_obj["title"] = best_title
            return res_obj
        og_t = await _fetch_fb_og_title(clean_candidates + [raw_url], vid_id=vid_id)
        if og_t and not _is_generic_title(og_t):
            best_title = og_t
            res_obj["title"] = og_t
            diags.append("og_title=ok")
        elif not cur_t:
            res_obj["title"] = fallback_fb_title
        return res_obj

    # Bước 2: Chạy SONG SONG trang gốc (khóa chặt vid_id) + plugins/video.php (embed đơn 1 video) — siêu nhanh ~1.5-3s!
    plug_url = "https://www.facebook.com/plugins/video.php?href=" + quote(clean_candidates[0].split("?")[0], safe="") + "&show_text=1&width=560"

    async def _fetch_one_fb_html(tag: str, hu: str, allow_unscoped: bool) -> Tuple[str, str, str, str]:
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=7.0) as client:
                r = await client.get(hu, headers=nav_headers)
                vurl, title = _parse_fb_html_video(r.text or "", "", vid_id=vid_id, allow_unscoped=allow_unscoped)
                return tag, vurl, title, str(r.status_code)
        except Exception as exc:
            return tag, "", "", f"err:{str(exc)[:12]}"

    html_results = await asyncio.gather(
        _fetch_one_fb_html("plug", plug_url, True),
        _fetch_one_fb_html("pg", clean_candidates[0], False),
    )

    for tag, vurl, title, st_note in html_results:
        if title and not _is_generic_title(title) and not best_title:
            best_title = title
        if vurl.startswith("http"):
            cand_fb = {
                "ok": True,
                "platform": "facebook",
                "title": best_title or fallback_fb_title,
                "filename": f"fb_{vid_id or int(time.time())}.mp4",
                "videoUrl": vurl,
                "referer": "https://www.facebook.com/",
                "ua": CHROME_UA,
                "message": "✅ Đã lấy video Facebook Reels/Video (Server PA2)!",
            }
            checked_fb, _ = await _ensure_remote_video_h264_playable(cand_fb, require_audio=True)
            if checked_fb:
                checked_fb = await _attach_fb_title(checked_fb)
                diags.append(f"{tag}=ok")
                print(f"[FB OK HTML] {' | '.join(diags)} | title={checked_fb.get('title','')[:60]}", flush=True)
                return checked_fb, " | ".join(diags)
            diags.append(f"{tag}=no_audio")
        else:
            diags.append(f"{tag}={st_note}")

    # Bước 3: Thử yt-dlp (chính xác 100% đúng vid_id, tự ghép DASH HD+tiếng & lấy mô tả thật!)
    ydl_target = clean_candidates[0]
    async with MERGE_SEMAPHORE:
        res_ydl, err_ydl = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, ydl_target, False, None, 12)
    if res_ydl and res_ydl.get("ok"):
        res_ydl = await _attach_fb_title(res_ydl)
        diags.append("ydl=ok")
        print(f"[FB OK YDL] {' | '.join(diags)} | title={res_ydl.get('title','')[:60]}", flush=True)
        return res_ydl, " | ".join(diags)
    diags.append(f"ydl={(err_ydl or 'fail')[:45]}")

    # Bước 4: Chạy SONG SONG các cổng ngoài IP Render (luôn truyền link chuẩn /reel/{vid_id}/ nếu đã giải được!)
    gw_url = clean_candidates[0] if vid_id else raw_url
    res_gw, gw_note = await _extract_fb_via_external_gateways(gw_url, vid_id)
    diags.append(gw_note)
    if res_gw and res_gw.get("ok"):
        checked_gw, _ = await _ensure_remote_video_h264_playable(res_gw, require_audio=False)
        final_gw = await _attach_fb_title(checked_gw or res_gw)
        print(f"[FB OK GW] {' | '.join(diags)} | title={final_gw.get('title','')[:60]}", flush=True)
        return final_gw, " | ".join(diags)

    summary = " | ".join(diags)
    print(f"[FB FAIL] {summary}", flush=True)
    return None, summary


# =============================================================================
# INSTAGRAM REELS / VIDEO / SHARE EXTRACTOR (v1.7.6 — 6 TẦNG CHUẨN 2026 + GIẢI MÃ JS PACKER)
# =============================================================================
def _extract_ig_shortcode(url: str) -> Tuple[str, str]:
    """Trả về (kind, shortcode) ví dụ ('reel', 'DDxxxx') hoặc ('p', 'DDxxxx')."""
    if not url:
        return "", ""
    m = re.search(r"(?:instagram\.com|instagramez\.com|vxinstagram\.com|ddinstagram\.com|kkinstagram\.com)/(?:[^/?#]+/)?(reel|reels|p|tv)/([A-Za-z0-9_-]{6,24})", url, re.I)
    if m:
        kind = "reel" if m.group(1).lower() in ("reel", "reels") else m.group(1).lower()
        return kind, m.group(2)
    return "", ""


def _unpack_dean_edwards_js(packed_text: str) -> str:
    """
    Giải mã chuỗi JS bị đóng gói dạng `eval(function(p,a,c,k,e,d){...}('...',62,123,'...'.split('|'),0,{}))`
    mà các cổng SaveIG / SnapInsta / IGDownloader / SaveClip trả về trong JSON `data`.
    """
    if not packed_text or "function(p,a,c,k,e," not in packed_text:
        return packed_text or ""

    m = re.search(
        r"}\s*\(\s*(['\"])((?:\\.|(?!\1).)+)\1\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*(['\"])((?:\\.|(?!\5).)*)\5\.split\(\s*['\"]\|['\"]\s*\)",
        packed_text,
        re.S,
    )
    if not m:
        return packed_text

    payload = m.group(2).replace("\\'", "'").replace('\\"', '"').replace("\\\\", "\\")
    radix = max(2, min(62, int(m.group(3))))
    count = int(m.group(4))
    symtab = m.group(6).split("|")
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

    def _encode_base(num: int, base: int) -> str:
        if num == 0:
            return "0"
        out = []
        while num > 0:
            num, rem = divmod(num, base)
            out.append(alphabet[rem])
        return "".join(reversed(out))

    lookup: Dict[str, str] = {}
    for idx in range(min(count, len(symtab))):
        tok = _encode_base(idx, radix)
        if symtab[idx]:
            lookup[tok] = symtab[idx]

    if not lookup:
        return payload
    return re.sub(r"\b[0-9A-Za-z]+\b", lambda mt: lookup.get(mt.group(0), mt.group(0)), payload)


def _walk_ig_json_for_media(obj: Any, target_sc: str, out_videos: List[Tuple[int, str]], out_titles: List[Tuple[int, str]], flags: Dict[str, bool]) -> None:
    """Đệ quy tìm video_url / video_versions / xig_polaris_media trong JSON nhúng của Instagram 2026."""
    if isinstance(obj, dict):
        # Kiểm tra xem node hiện tại có phải đúng bài viết cần lấy hay không
        node_sc = str(obj.get("shortcode") or obj.get("code") or "")
        is_target = bool(target_sc and node_sc == target_sc)
        bonus = 100 if is_target else 0

        if is_target and obj.get("is_video") is False and not obj.get("video_url") and not obj.get("video_versions"):
            flags["photo_only"] = True

        # 1. video_url trực tiếp
        vu = obj.get("video_url")
        if isinstance(vu, str) and vu.startswith("http"):
            out_videos.append((200 + bonus, unescape_url(vu)))

        # 2. video_versions[] (định dạng chuẩn của xig_polaris_media & xdt_api__v1__media__shortcode__web_info 2026)
        vv = obj.get("video_versions")
        if isinstance(vv, list) and vv:
            for item in vv:
                if isinstance(item, dict) and isinstance(item.get("url"), str) and item["url"].startswith("http"):
                    w = int(item.get("width") or 0)
                    h = int(item.get("height") or 0)
                    sc = 180 + bonus + min(80, (w * h) // 25000)
                    out_videos.append((sc, unescape_url(item["url"])))

        # 3. Tiêu đề / caption (ưu tiên tuyệt đối caption thuộc đúng shortcode mục tiêu!)
        cap = obj.get("caption")
        if isinstance(cap, dict) and isinstance(cap.get("text"), str) and len(cap["text"].strip()) >= 2:
            out_titles.append((200 + bonus, cap["text"].strip()))
        elif isinstance(cap, str) and len(cap.strip()) >= 2:
            out_titles.append((190 + bonus, cap.strip()))
        emc = obj.get("edge_media_to_caption")
        if isinstance(emc, dict) and isinstance(emc.get("edges"), list) and emc["edges"]:
            try:
                t0 = str(emc["edges"][0]["node"]["text"] or "").strip()
                if len(t0) >= 2:
                    out_titles.append((210 + bonus, t0))
            except Exception:
                pass

        for k, v in obj.items():
            if isinstance(v, (dict, list)):
                _walk_ig_json_for_media(v, target_sc, out_videos, out_titles, flags)
    elif isinstance(obj, list):
        for it in obj:
            if isinstance(it, (dict, list)):
                _walk_ig_json_for_media(it, target_sc, out_videos, out_titles, flags)


def _parse_ig_html_or_json(text: str, fallback_title: str, shortcode: str = "") -> Tuple[str, str, bool]:
    """
    Phân tích HTML/JSON Instagram 2026:
    - Ưu tiên đọc JSON nhúng `<script type="application/json">` chứa `xig_polaris_media` / `video_versions` / `xdt_shortcode_media`.
    - Quét thêm regex JSON, og:video và thẻ `<video>`.
    Trả về (video_url, title, is_photo_only).
    """
    if not text or len(text) < 80:
        return "", fallback_title, False

    out_videos: List[Tuple[int, str]] = []
    out_titles: List[Tuple[int, str]] = []
    flags = {"photo_only": False}

    # 0. Nếu text bản thân là JSON thuần (từ GraphQL)
    stripped = text.lstrip()
    if stripped.startswith("{"):
        try:
            _walk_ig_json_for_media(json.loads(stripped), shortcode, out_videos, out_titles, flags)
        except Exception:
            pass
    else:
        # 1. Đọc toàn bộ thẻ <script type="application/json"> trên trang Instagram (chuẩn xig_polaris_media 2026)
        for m_sc in re.finditer(r'<script[^>]+type=["\']application/json["\'][^>]*>([\s\S]*?)</script>', text, re.I):
            raw_j = m_sc.group(1)
            if not any(kw in raw_j for kw in ("video_url", "video_versions", "xig_polaris_media", "xdt_shortcode_media", "xdt_api__v1__media")):
                continue
            try:
                _walk_ig_json_for_media(json.loads(raw_j), shortcode, out_videos, out_titles, flags)
            except Exception:
                pass

    # 2. Quét regex dự phòng cho embed / HTML / JSON escape
    for pat in (
        r'"video_url"\s*:\s*"(https?:[^"]+)"',
        r'\\"video_url\\"\s*:\s*\\"(https?:[^\\"]+)\\"',
        r'"video_versions"\s*:\s*\[\s*\{[^{}]{0,320}"url"\s*:\s*"(https?:[^"]+)"',
        r'\\"video_versions\\"\s*:\s*\[\s*\{[^{}]{0,320}\\"url\\"\s*:\s*\\"(https?:[^\\"]+)\\"',
        r'<meta[^>]+property=["\']og:video(?::url|:secure_url)?["\'][^>]+content=["\'](https?://[^"\']+)["\']',
        r'<meta[^>]+content=["\'](https?://[^"\']+)["\'][^>]+property=["\']og:video(?::url|:secure_url)?["\']',
        r'<video[^>]+src=["\'](https?://[^"\']+)["\']',
        r'<source[^>]+src=["\'](https?://[^"\']+)["\']',
    ):
        m = re.search(pat, text, re.I)
        if m and m.group(1):
            cand = unescape_url(m.group(1))
            low_c = cand.lower()
            if cand.startswith("http") and not any(bad in low_c for bad in (".jpg", ".jpeg", ".png", ".webp", "static.cdninstagram.com/rsrc", "bytestart=", "byteend=")):
                out_videos.append((120, cand))

    # 3. Tiêu đề / caption từ meta & regex dự phòng (hỗ trợ cả 2 chiều property/content)
    for sc_t, tp in (
        (160, r'"edge_media_to_caption"\s*:\s*\{\s*"edges"\s*:\s*\[\s*\{\s*"node"\s*:\s*\{\s*"text"\s*:\s*"((?:[^"\\]|\\.){2,360})"'),
        (155, r'"caption"\s*:\s*\{\s*"text"\s*:\s*"((?:[^"\\]|\\.){2,360})"'),
        (150, r'class=["\']Caption["\'][^>]*>([\s\S]{3,400}?)</div>'),
        (140, r'<meta[^>]+property=["\']og:description["\'][^>]+content=["\']([^"\']+)["\']'),
        (140, r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:description["\']'),
        (135, r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)["\']'),
        (130, r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']'),
        (130, r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:title["\']'),
        (120, r'<meta[^>]+name=["\']twitter:title["\'][^>]+content=["\']([^"\']+)["\']'),
    ):
        mt = re.search(tp, text, re.I)
        if mt and mt.group(1):
            raw_t = re.sub(r"<[^>]+>", " ", mt.group(1))
            out_titles.append((sc_t, raw_t))

    out_titles.sort(key=lambda x: x[0], reverse=True)
    best_title = fallback_title
    for _, cand_t in out_titles:
        ct = clean_title(cand_t, "")
        if ct and not _is_generic_title(ct):
            best_title = ct
            break

    # Lọc sạch các URL ảnh / DASH phân mảnh và chọn bản điểm cao nhất
    clean_vids = [
        (sc, u) for sc, u in out_videos
        if u.startswith("http") and not any(bad in u.lower() for bad in (".jpg", ".jpeg", ".png", ".webp", "rsrc.php", "bytestart=", "byteend="))
    ]
    if clean_vids:
        clean_vids.sort(key=lambda x: x[0], reverse=True)
        return clean_vids[0][1], best_title, False

    is_photo = flags["photo_only"] or bool(
        '"is_video":false' in text.replace(" ", "").lower() or '\\"is_video\\":false' in text.replace(" ", "").lower()
    )
    return "", best_title, is_photo


async def _extract_ig_via_external_gateways(target_url: str, shortcode: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Chạy SONG SONG các cổng Instagram ngoài IP Render:
    - Tự giải mã Dean Edwards JS Packer (`eval(function(p,a,c,k,e,d)...)`) của SaveIG, IGDownloader, SnapInsta, SaveClip!
    - Kèm gương nhúng hiện đại 2026: InstaGramEZ (`instagramez.com`), VXInstagram (`vxinstagram.com`), DDInstagram.
    """
    base_hdrs = {
        "User-Agent": CHROME_UA,
        "Accept": "*/*",
        "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8",
    }

    def _pick_ig_mp4_from_raw(raw_frag: str) -> str:
        if not raw_frag:
            return ""
        # Giải mã lớp JS Packer nếu cổng trả về `eval(function(p,a,c,k,e,d)...)`
        unpacked = _unpack_dean_edwards_js(raw_frag)
        for blob in (unpacked, raw_frag):
            # 1. Tìm trong thẻ <a href="...">
            links = re.findall(r'<a[^>]+href=["\'](https?://[^"\']+)["\'][^>]*>([\s\S]*?)</a>', blob, re.I)
            best_u = ""
            best_sc = -1
            for href, inner in links:
                u = unescape_url(html_lib.unescape(href))
                low_u = u.lower()
                txt = re.sub(r"<[^>]+>", " ", inner).lower()
                if any(b in txt for b in ("photo", "image", "thumbnail", "cover", "mp3", "audio")):
                    continue
                if any(b in low_u for b in (".jpg", ".jpeg", ".png", ".webp", "saveig.app", "igdownloader.app", "snapinsta.app", "saveclip.app", "instagram.com", "facebook.com", "t.me/", "javascript:")):
                    continue
                if not any(ok in low_u for ok in (".mp4", "cdninstagram", "fbcdn", "snapcdn", "rapidcdn", "dl.", "download", "video", "token=")):
                    if "video" not in txt and "mp4" not in txt and "download" not in txt:
                        continue
                sc = 10
                if "video" in txt or "mp4" in txt:
                    sc += 35
                if "hd" in txt or "1080" in txt or "720" in txt:
                    sc += 20
                if any(h in low_u for h in ("snapcdn", "rapidcdn", "cdninstagram", "fbcdn", ".mp4")):
                    sc += 25
                if sc > best_sc:
                    best_sc = sc
                    best_u = u
            if best_u:
                return best_u

            # 2. Quét trực tiếp URL signed CDN (dl.snapcdn.app / d.rapidcdn.app / scontent*.cdninstagram.com) trong chuỗi đã giải mã
            for pat in (
                r'https?://(?:dl|d)\.(?:snapcdn|rapidcdn|snapsave)\.[a-z]+/[^"\'\s<>\\]+',
                r'https?://[A-Za-z0-9.-]*(?:cdninstagram\.com|fbcdn\.net)/[^"\'\s<>\\]+\.mp4[^"\'\s<>\\]*',
            ):
                m_u = re.search(pat, blob, re.I)
                if m_u:
                    cand = unescape_url(html_lib.unescape(m_u.group(0)))
                    if not any(bad in cand.lower() for bad in (".jpg", ".jpeg", ".png", ".webp")):
                        return cand
        return ""

    async def _try_ajax(name: str, endpoints: List[Tuple[str, str]]) -> Tuple[Optional[Dict[str, Any]], str]:
        last_st = "fail"
        for ep, org in endpoints:
            try:
                async with httpx.AsyncClient(follow_redirects=True, timeout=9.0) as client:
                    r = await client.post(
                        ep,
                        data={"q": target_url, "t": "media", "lang": "en", "v": "v2"},
                        headers={
                            **base_hdrs,
                            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                            "Origin": org,
                            "Referer": org + "/en",
                            "X-Requested-With": "XMLHttpRequest",
                        },
                    )
                    last_st = str(r.status_code)
                    if r.status_code != 200:
                        continue
                    body_txt = r.text or ""
                    frag = body_txt
                    try:
                        j = r.json()
                        if isinstance(j, dict):
                            frag = str(j.get("data") or j.get("html") or body_txt)
                    except Exception:
                        pass
                    vurl = _pick_ig_mp4_from_raw(frag)
                    if vurl.startswith("http"):
                        return {
                            "ok": True,
                            "platform": "instagram",
                            "title": f"instagram_{shortcode or int(time.time())}",
                            "filename": f"ig_{shortcode or int(time.time())}.mp4",
                            "videoUrl": vurl,
                            "referer": "",
                            "ua": CHROME_UA,
                            "message": f"✅ Đã lấy video Instagram Reels (Kênh {name})!",
                        }, f"{name}=ok"
                    last_st = "nomp4"
            except Exception as exc:
                last_st = f"err:{str(exc)[:10]}"
                continue
        return None, f"{name}={last_st}"

    async def _try_proxy_mirror(name: str, url_tpl: str) -> Tuple[Optional[Dict[str, Any]], str]:
        if not shortcode:
            return None, f"{name}=no_id"
        target_m = url_tpl.format(sc=shortcode)
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=8.5) as client:
                for ua_bot in ("TelegramBot (like TwitterBot)", "Mozilla/5.0 (compatible; Discordbot/2.0; +https://discordapp.com)"):
                    r = await client.get(
                        target_m,
                        headers={
                            "User-Agent": ua_bot,
                            "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
                        },
                    )
                    ctype = (r.headers.get("content-type") or "").lower()
                    if r.status_code == 200 and "video" in ctype:
                        return {
                            "ok": True,
                            "platform": "instagram",
                            "title": f"instagram_{shortcode}",
                            "filename": f"ig_{shortcode}.mp4",
                            "videoUrl": str(r.url),
                            "referer": "",
                            "ua": CHROME_UA,
                            "message": f"✅ Đã lấy video Instagram Reels (Kênh {name})!",
                        }, f"{name}=direct"
                    vurl, title, _ = _parse_ig_html_or_json(r.text or "", f"instagram_{shortcode}", shortcode)
                    if vurl.startswith("http"):
                        return {
                            "ok": True,
                            "platform": "instagram",
                            "title": title,
                            "filename": f"ig_{shortcode}.mp4",
                            "videoUrl": vurl,
                            "referer": "",
                            "ua": CHROME_UA,
                            "message": f"✅ Đã lấy video Instagram Reels (Kênh {name})!",
                        }, f"{name}=ok"
                return None, f"{name}={r.status_code}"
        except Exception as exc:
            return None, f"{name}=err:{str(exc)[:10]}"

    results = await asyncio.gather(
        _try_ajax("saveig", [("https://v3.saveig.app/api/ajaxSearch", "https://saveig.app"), ("https://saveig.app/api/ajaxSearch", "https://saveig.app")]),
        _try_ajax("igdl", [("https://v3.igdownloader.app/api/ajaxSearch", "https://igdownloader.app"), ("https://igdownloader.app/api/ajaxSearch", "https://igdownloader.app")]),
        _try_ajax("snapin", [("https://v3.snapinsta.app/api/ajaxSearch", "https://snapinsta.app"), ("https://snapinsta.app/api/ajaxSearch", "https://snapinsta.app")]),
        _try_ajax("sclip", [("https://v3.saveclip.app/api/ajaxSearch", "https://saveclip.app")]),
        _try_proxy_mirror("igez", "https://www.instagramez.com/reel/{sc}/"),
        _try_proxy_mirror("vxig", "https://vxinstagram.com/reel/{sc}/"),
        _try_proxy_mirror("ddig", "https://www.ddinstagram.com/reel/{sc}/"),
    )
    notes = []
    for res, note in results:
        notes.append(note)
        if res:
            return res, note
    return None, " | ".join(notes)


async def extract_instagram_video(raw_url: str, canonical_url: str) -> Tuple[Optional[Dict[str, Any]], str, bool]:
    """
    Trích xuất Instagram Reels / Video / Share 6 tầng chuẩn 2026 (vượt chặn IP Render):
    1. Giải link chia sẻ (/share/reel/..., instagr.am/...) lấy shortcode chuẩn.
    2. Tải trực tiếp trang bài viết (https://www.instagram.com/reel/{sc}/) bóc JSON nhúng `xig_polaris_media` (chuẩn 2026!).
    3. Thử Embed HTML (/embed/captioned/) + đa GraphQL doc_id (`8845758582119845`, `24368985919464652`, `10015901848480474`).
    4. Chạy SONG SONG 7 cổng ngoài IP Render (SaveIG/IGDownloader/SnapInsta/SaveClip có giải mã JS Packer + InstaGramEZ/VXInstagram/DDInstagram).
    5. Dự phòng cuối qua `yt-dlp` chuẩn hóa H.264/AAC.
    6. Xác thực codec H.264/AAC qua `ffprobe` để đảm bảo xem trước & xuất video mượt từ A-Z.
    """
    diags: List[str] = []
    cur_url = canonical_url or raw_url
    kind, shortcode = _extract_ig_shortcode(cur_url)
    if not shortcode:
        kind, shortcode = _extract_ig_shortcode(raw_url)

    # Bước 1: Giải link chia sẻ (/share/reel/..., instagr.am/...) để lấy shortcode thật
    if not shortcode and ("/share/" in cur_url.lower() or "instagr.am" in cur_url.lower()):
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=10.0) as client:
                for ua_s in (IPHONE_UA, CHROME_UA, "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)"):
                    r = await client.get(cur_url, headers={"User-Agent": ua_s, "Accept-Language": "vi-VN,vi;q=0.9"})
                    for hr in list(r.history) + [r]:
                        loc = hr.headers.get("location") or str(hr.url or "")
                        k2, sc2 = _extract_ig_shortcode(loc)
                        if sc2:
                            kind, shortcode = k2, sc2
                            cur_url = f"https://www.instagram.com/{kind}/{shortcode}/"
                            diags.append("share_res=ok")
                            break
                    if not shortcode:
                        k2, sc2 = _extract_ig_shortcode(r.text or "")
                        if sc2:
                            kind, shortcode = k2, sc2
                            cur_url = f"https://www.instagram.com/{kind}/{shortcode}/"
                            diags.append("share_body=ok")
                    if shortcode:
                        break
        except Exception:
            pass

    diags.append(f"sc={shortcode or 'none'}")
    best_title = f"instagram_{shortcode}" if shortcode else f"instagram_{int(time.time())}"
    is_photo_only = False
    clean_ig_url = f"https://www.instagram.com/{kind or 'reel'}/{shortcode}/" if shortcode else cur_url

    # Bước 2: Tải trực tiếp trang bài viết bóc JSON nhúng `xig_polaris_media` (chuẩn 2026) + Embed + Multi-doc_id GraphQL
    if shortcode:
        async with httpx.AsyncClient(follow_redirects=True, timeout=10.0) as client:
            page_targets = [
                ("pg_r", f"https://www.instagram.com/reel/{shortcode}/", {
                    "User-Agent": CHROME_UA,
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                    "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
                    "Sec-Fetch-Dest": "document",
                    "Sec-Fetch-Mode": "navigate",
                    "Sec-Fetch-Site": "none",
                    "Sec-Fetch-User": "?1",
                }),
                ("emb_r", f"https://www.instagram.com/reel/{shortcode}/embed/captioned/", {
                    "User-Agent": CHROME_UA,
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "en-US,en;q=0.9",
                }),
                ("emb_p", f"https://www.instagram.com/p/{shortcode}/embed/captioned/", {
                    "User-Agent": CHROME_UA,
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "en-US,en;q=0.9",
                }),
            ]
            for tag, ep, hdrs in page_targets:
                try:
                    r = await client.get(ep, headers=hdrs)
                    vurl, title, is_ph = _parse_ig_html_or_json(r.text or "", best_title, shortcode)
                    if title and title != best_title:
                        best_title = title
                    if is_ph:
                        is_photo_only = True
                    if vurl.startswith("http"):
                        diags.append(f"{tag}=ok")
                        cand_ig = {
                            "ok": True,
                            "platform": "instagram",
                            "title": best_title,
                            "filename": f"ig_{shortcode}.mp4",
                            "videoUrl": vurl,
                            "referer": "https://www.instagram.com/",
                            "ua": CHROME_UA,
                            "message": "✅ Đã lấy video Instagram Reels (Server PA2)!",
                        }
                        checked, _ = await _ensure_remote_video_h264_playable(cand_ig, require_audio=False)
                        print(f"[IG OK {tag.upper()}] {' | '.join(diags)}", flush=True)
                        return (checked or cand_ig), " | ".join(diags), False
                    diags.append(f"{tag}={r.status_code}")
                except Exception as exc:
                    diags.append(f"{tag}=err:{str(exc)[:12]}")

            # Thử GraphQL với các doc_id phổ biến trên cả /graphql/query lẫn /api/graphql
            gql_attempts = [
                ("gql1", "https://www.instagram.com/graphql/query", "8845758582119845", {"shortcode": shortcode}),
                ("gql2", "https://www.instagram.com/graphql/query", "24368985919464652", {"shortcode": shortcode}),
                ("gql3", "https://www.instagram.com/api/graphql", "10015901848480474", {"shortcode": shortcode, "fetch_tagged_user_count": None, "hoisted_comment_id": None, "hoisted_reply_id": None}),
            ]
            for gtag, gep, doc_id, vdict in gql_attempts:
                try:
                    r_gql = await client.post(
                        gep,
                        data={"variables": json.dumps(vdict, separators=(",", ":")), "doc_id": doc_id, "lsd": "AVqbxe3J_YA"},
                        headers={
                            "User-Agent": CHROME_UA,
                            "Content-Type": "application/x-www-form-urlencoded",
                            "X-FB-LSD": "AVqbxe3J_YA",
                            "X-IG-App-ID": "936619743392459",
                            "X-ASBD-ID": "359341",
                            "Sec-Fetch-Site": "same-origin",
                            "Origin": "https://www.instagram.com",
                            "Referer": clean_ig_url,
                        },
                        timeout=7.0,
                    )
                    vurl, title, is_ph = _parse_ig_html_or_json(r_gql.text or "", best_title, shortcode)
                    if title and title != best_title:
                        best_title = title
                    if is_ph:
                        is_photo_only = True
                    if vurl.startswith("http"):
                        diags.append(f"{gtag}=ok")
                        cand_ig = {
                            "ok": True,
                            "platform": "instagram",
                            "title": best_title,
                            "filename": f"ig_{shortcode}.mp4",
                            "videoUrl": vurl,
                            "referer": "https://www.instagram.com/",
                            "ua": CHROME_UA,
                            "message": "✅ Đã lấy video Instagram Reels (GraphQL PA2)!",
                        }
                        checked, _ = await _ensure_remote_video_h264_playable(cand_ig, require_audio=False)
                        print(f"[IG OK {gtag.upper()}] {' | '.join(diags)}", flush=True)
                        return (checked or cand_ig), " | ".join(diags), False
                    diags.append(f"{gtag}={r_gql.status_code}")
                except Exception as exc:
                    diags.append(f"{gtag}=err:{str(exc)[:10]}")

    if is_photo_only:
        return None, " | ".join(diags), True

    async def _attach_ig_title(res_obj: Dict[str, Any]) -> Dict[str, Any]:
        nonlocal best_title
        cur_t = str(res_obj.get("title") or "").strip()
        if cur_t and not _is_generic_title(cur_t):
            return res_obj
        if best_title and not _is_generic_title(best_title):
            res_obj["title"] = best_title
            return res_obj
        # Thử lấy tiêu đề thật SONG SONG qua Crawler UA / gương nhúng (tối đa 4.5s tổng thời gian!)
        og_targets = [clean_ig_url]
        if shortcode:
            og_targets += [f"https://www.instagramez.com/reel/{shortcode}/", f"https://vxinstagram.com/reel/{shortcode}/"]

        async def _one_ig_og(ou: str) -> str:
            ua_pick = "facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)" if "instagram.com" in ou else "TelegramBot (like TwitterBot)"
            try:
                async with httpx.AsyncClient(follow_redirects=True, timeout=4.5) as c_og:
                    ro = await c_og.get(ou, headers={"User-Agent": ua_pick, "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8"})
                    _, ot, _ = _parse_ig_html_or_json(ro.text or "", "", shortcode)
                    return ot if (ot and not _is_generic_title(ot)) else ""
            except Exception:
                return ""

        got_titles = await asyncio.gather(*[_one_ig_og(ou) for ou in og_targets])
        for ot in got_titles:
            if ot and not _is_generic_title(ot):
                best_title = ot
                res_obj["title"] = ot
                diags.append("ig_og_title=ok")
                return res_obj
        return res_obj

    # Bước 3: Chạy SONG SONG 7 cổng ngoài IP Render (có giải mã Dean Edwards JS Packer + gương 2026)
    res_gw, gw_note = await _extract_ig_via_external_gateways(clean_ig_url, shortcode)
    diags.append(gw_note)
    if res_gw and res_gw.get("ok"):
        checked_gw, _ = await _ensure_remote_video_h264_playable(res_gw, require_audio=False)
        final_ig = await _attach_ig_title(checked_gw or res_gw)
        print(f"[IG OK GW] {' | '.join(diags)} | title={final_ig.get('title','')[:60]}", flush=True)
        return final_ig, " | ".join(diags), False

    # Bước 4: Dự phòng cuối qua yt-dlp (tự chuẩn hóa H.264/AAC)
    async with MERGE_SEMAPHORE:
        res_ydl, err_ydl = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, clean_ig_url, False, None, 14)
    if res_ydl and res_ydl.get("ok"):
        res_ydl = await _attach_ig_title(res_ydl)
        diags.append("ydl=ok")
        print(f"[IG OK YDL] {' | '.join(diags)} | title={res_ydl.get('title','')[:60]}", flush=True)
        return res_ydl, " | ".join(diags), False
    diags.append(f"ydl={(err_ydl or 'fail')[:45]}")

    summary = " | ".join(diags)
    print(f"[IG FAIL] {summary}", flush=True)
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


def _pick_ytdlp_title(info: Dict[str, Any], plat: str, vid_id: str) -> str:
    """Ưu tiên lấy tiêu đề/mô tả thật từ yt-dlp, tránh rơi vào tiêu đề rỗng hoặc 'Video by ...' trên Reels."""
    fallback = f"{plat}_{vid_id}"
    for key in ("description", "fulltitle", "title"):
        val = info.get(key)
        if isinstance(val, str) and len(val.strip()) >= 2:
            ct = clean_title(val, "")
            if ct and not _is_generic_title(ct):
                return ct
    return fallback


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
        title = _pick_ytdlp_title(info, plat, vid_id)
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
                        return {
                            "ok": True,
                            "platform": plat,
                            "title": _pick_ytdlp_title(info, plat, vid_id),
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
        "version": "1.7.8",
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

    # 2. Douyin (App & PC mọi dạng + kiểm tra codec H.264 dự phòng tránh mất hình trên PC/Mobile)
    if plat == "douyin":
        res_dy, dy_diag, is_slide = await extract_douyin(raw_url, url, prefetched_html)
        if res_dy and res_dy.get("ok"):
            checked_dy, _ = await _ensure_remote_video_h264_playable(res_dy, require_audio=False)
            return JSONResponse(checked_dy or res_dy)
        if is_slide:
            return JSONResponse({"ok": False, "message": "⚠️ Link Douyin này là bài đăng ẢNH SLIDE (không phải video MP4)!"})
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Douyin không trả về video [{dy_diag[:240]}]",
        })

    # 3. TikTok (tự chặn bài ảnh slide .mp3)
    if plat == "tiktok":
        if "/photo/" in url.lower():
            return JSONResponse({"ok": False, "message": "⚠️ Link TikTok này là bài đăng ẢNH SLIDE (không phải video MP4)!"})
        res_tw, tw_note = await extract_via_tikwm(url, platform="tiktok")
        if res_tw and res_tw.get("ok"):
            return JSONResponse(res_tw)
        if tw_note == "slide":
            return JSONResponse({"ok": False, "message": "⚠️ Link TikTok này là bài đăng ẢNH SLIDE (không phải video MP4)!"})
        async with MERGE_SEMAPHORE:
            res_ydl, _ = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None, 16)
        if res_ydl and res_ydl.get("ok"):
            return JSONResponse(res_ydl)
        return JSONResponse({"ok": False, "message": "⚠️ Không lấy được video TikTok (có thể là bài ảnh slide hoặc riêng tư)."})

    # 4A. Facebook Reels / Video / Share (4 tầng vượt chặn IP Render)
    if plat == "facebook":
        res_fb, fb_diag = await extract_facebook_video(raw_url, url)
        if res_fb and res_fb.get("ok"):
            return JSONResponse(res_fb)
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Không lấy được video FACEBOOK này (kiểm tra video đặt chế độ Công khai, không thuộc nhóm kín) [{fb_diag[:200]}]",
        })

    # 4B. Instagram Reels / Video / Share (5 tầng vượt chặn IP Render + chuẩn H.264/AAC)
    if plat == "instagram":
        res_ig, ig_diag, is_photo = await extract_instagram_video(raw_url, url)
        if res_ig and res_ig.get("ok"):
            return JSONResponse(res_ig)
        if is_photo:
            return JSONResponse({"ok": False, "message": "⚠️ Link Instagram này là bài đăng ẢNH (không phải video Reels/MP4)!"})
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Không lấy được video INSTAGRAM này (tài khoản riêng tư hoặc bài đăng ảnh) [{ig_diag[:200]}]",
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
        if upstream.status_code in (401, 403) and "Referer" in headers:
            await upstream.aclose()
            no_ref_hdrs = {k: v for k, v in headers.items() if k != "Referer"}
            req2 = client.build_request("GET", target, headers=no_ref_hdrs)
            upstream = await client.send(req2, stream=True)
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
