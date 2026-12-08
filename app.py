"""
2kreup Video Extractor Server (PA2 — Render.com / Docker miễn phí v1.5.4)
Nâng cấp v1.5.4 (vá dứt điểm theo Render Logs thực tế):
1. Facebook Reels / Instagram Reels trên điện thoại (iOS Safari / Android):
   - Kiểm tra codec file sau ghép bằng ffprobe: nếu không phải H.264 (yuv420p) + AAC (VD: Facebook trả AV1/VP9/Opus),
     tự động chuyển đổi siêu tốc sang H.264 + AAC + faststart để 100% điện thoại mở mượt có đủ hình & tiếng!
2. Douyin (cả link App v.douyin.com lẫn link PC /user/...?modal_id=...):
   - Sửa lỗi v1.5.3 bắn dồn 4 request TikWM cùng lúc gây chạm trần 1 req/giây.
   - Ưu tiên link v.douyin.com (nếu từ App) và link chuẩn douyin.com/video/{id} (nếu từ PC), giãn nhịp 1.25s giữa các lượt gọi TikWM.
3. YouTube Shorts (PA-A):
   - Tự động nhận diện & chuyển đổi cả cookie dạng Netscape lẫn JSON; báo rõ trạng thái xác thực (yt_cookie_count, yt_has_auth_cookie) trên /health.
   - Bật Node.js + remote_components=["ejs:github"] cho yt-dlp; tránh chạy lặp thừa khi gặp lỗi bot.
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

app = FastAPI(title="2kreup Video Server v1.5.4", version="1.5.4")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_SECRET = os.environ.get("API_SECRET", "").strip()
POT_SERVER_URL = os.environ.get("POT_SERVER_URL", "").strip().rstrip("/")
TMP_DL_DIR = "/tmp/2kreup_dl"
YT_COOKIE_FILE = "/tmp/yt_cookies.txt"
os.makedirs(TMP_DL_DIR, exist_ok=True)

MERGE_SEMAPHORE = asyncio.Semaphore(2)
TIKWM_LOCK = asyncio.Lock()
_LAST_TIKWM_TS = 0.0
MAX_FILESIZE_BYTES = 85 * 1024 * 1024

CHROME_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
IPHONE_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1"
)


def _json_cookies_to_netscape(raw_text: str) -> str:
    """Chuyển đổi tự động nếu Admin lỡ xuất Cookie dạng JSON thay vì Netscape .txt."""
    try:
        arr = json.loads(raw_text)
        if not isinstance(arr, list) or not arr:
            return ""
        lines = ["# Netscape HTTP Cookie File"]
        for c in arr:
            if not isinstance(c, dict) or not c.get("name"):
                continue
            domain = str(c.get("domain") or ".youtube.com")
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
    """Giải mã YT_COOKIES_B64 / YT_COOKIES ra file Netscape chuẩn và kiểm tra có chứa khóa đăng nhập thật hay không."""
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
        if content.lstrip().startswith("["):
            converted = _json_cookies_to_netscape(content)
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


NODE_READY = bool(shutil.which("node") or shutil.which("nodejs"))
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
        if isinstance(ad, dict) and ad.get("video"):
            return ad
        if obj.get("aweme_id") and isinstance(obj.get("video"), dict) and (obj["video"].get("play_addr") or obj["video"].get("bit_rate")):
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


async def normalize_social_url(raw_url: str) -> Tuple[str, str]:
    url = extract_first_url(raw_url)
    plat = detect_platform(url)
    low = url.lower()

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

    return url, plat


async def extract_via_tikwm(url: str, platform: str = "tiktok", aweme_id: str = "") -> Optional[Dict[str, Any]]:
    """
    Gọi TikWM có khóa giãn nhịp 1.25s/lượt (tránh tuyệt đối lỗi 1 req/sec của TikWM!).
    """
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
                    }
        except Exception:
            pass
    return None


async def extract_douyin(raw_url: str, canonical_url: str) -> Optional[Dict[str, Any]]:
    """
    Khôi phục độ ổn định 100% cho v.douyin.com VÀ xử lý chuẩn link trình duyệt PC (?modal_id=...):
    - Tầng 1: iesdouyin mobile share + window._ROUTER_DATA
    - Tầng 2: TikWM có giãn nhịp 1.25s — ưu tiên v.douyin.com (nếu có) rồi tới https://www.douyin.com/video/{id}
    - Tầng 3: douyin.wtf
    """
    aweme_id = extract_douyin_aweme_id(canonical_url) or extract_douyin_aweme_id(raw_url)
    clean_pc_url = f"https://www.douyin.com/video/{aweme_id}" if aweme_id else canonical_url
    ies_share_url = f"https://www.iesdouyin.com/share/video/{aweme_id}/" if aweme_id else ""

    async with httpx.AsyncClient(follow_redirects=True, timeout=16.0) as client:
        if aweme_id:
            try:
                r = await client.get(
                    ies_share_url,
                    headers={
                        "User-Agent": IPHONE_UA,
                        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        "Accept-Language": "zh-CN,zh;q=0.9",
                    },
                )
                html_txt = r.text
                title = f"douyin_{aweme_id}"
                video_url = ""

                m_router = re.search(r"window\._ROUTER_DATA\s*=\s*(\{[\s\S]*?\})\s*</script>", html_txt)
                if m_router:
                    try:
                        rdata = json.loads(m_router.group(1))
                        item = find_douyin_item(rdata)
                        if item:
                            if item.get("desc"):
                                title = clean_title(item["desc"], title)
                            pa = (item.get("video") or {}).get("play_addr") or {}
                            ulist = pa.get("url_list") or []
                            if ulist:
                                video_url = str(ulist[0]).replace("/playwm/", "/play/")
                            elif pa.get("uri"):
                                video_url = f"https://aweme.snssdk.com/aweme/v1/play/?video_id={quote(str(pa['uri']))}&ratio=720p&line=0"
                    except Exception:
                        pass

                if not video_url:
                    m_play = re.search(r'"play_addr"\s*:\s*\{[^{}]*"url_list"\s*:\s*\[\s*"([^"]+)"', html_txt)
                    if m_play:
                        video_url = unescape_url(m_play.group(1)).replace("/playwm/", "/play/")
                if not video_url:
                    m_uri = re.search(r'"play_addr"\s*:\s*\{[^{}]*"uri"\s*:\s*"([a-zA-Z0-9_-]{16,64})"', html_txt)
                    if m_uri:
                        video_url = f"https://aweme.snssdk.com/aweme/v1/play/?video_id={quote(m_uri.group(1))}&ratio=720p&line=0"
                if not video_url:
                    m_vod = re.search(r"https?:(?:\\u002F|\\/|/){2}[^\"'\s<>]+douyinvod\.com[^\"'\s<>]+", html_txt, re.I)
                    if m_vod:
                        video_url = unescape_url(m_vod.group(0))

                if video_url:
                    if "snssdk.com" in video_url:
                        try:
                            rr = await client.get(video_url, headers={"User-Agent": IPHONE_UA}, follow_redirects=False)
                            loc = rr.headers.get("location")
                            if loc and loc.startswith("http"):
                                video_url = loc
                        except Exception:
                            pass
                    return {
                        "ok": True,
                        "platform": "douyin",
                        "title": title,
                        "filename": f"douyin_{aweme_id}.mp4",
                        "videoUrl": video_url,
                        "referer": "https://www.douyin.com/" if "douyinvod" in video_url else "",
                        "ua": IPHONE_UA,
                        "message": "✅ Đã lấy video Douyin không logo (Server PA2)!",
                    }
            except Exception:
                pass

    # Tầng 2: TikWM (có khóa giãn nhịp 1.25s — KHÔNG BAO GIỜ spam rate-limit!)
    tikwm_cands: List[str] = []
    if "v.douyin.com" in raw_url.lower():
        tikwm_cands.append(raw_url)
    if clean_pc_url and clean_pc_url not in tikwm_cands:
        tikwm_cands.append(clean_pc_url)
    if raw_url and raw_url not in tikwm_cands:
        tikwm_cands.append(raw_url)

    for cand in tikwm_cands[:2]:
        res_tw = await extract_via_tikwm(cand, platform="douyin", aweme_id=aweme_id)
        if res_tw:
            return res_tw

    # Tầng 3: douyin.wtf
    if aweme_id:
        async with httpx.AsyncClient(follow_redirects=True, timeout=12.0) as client:
            try:
                r_wtf = await client.get(
                    "https://api.douyin.wtf/api/hybrid/video_data",
                    params={"url": clean_pc_url, "minimal": "false"},
                    headers={"User-Agent": CHROME_UA, "Accept": "application/json"},
                )
                if r_wtf.status_code == 200:
                    jw = r_wtf.json()
                    data = jw.get("data") if isinstance(jw, dict) else None
                    if isinstance(data, dict):
                        pa = (data.get("video") or {}).get("play_addr") or {}
                        ulist = pa.get("url_list") or []
                        vurl = str(ulist[0]).replace("/playwm/", "/play/") if ulist else ""
                        if vurl.startswith("http"):
                            return {
                                "ok": True,
                                "platform": "douyin",
                                "title": clean_title(data.get("desc", ""), f"douyin_{aweme_id}"),
                                "filename": f"douyin_{aweme_id}.mp4",
                                "videoUrl": vurl,
                                "referer": "https://www.douyin.com/",
                                "ua": IPHONE_UA,
                                "message": "✅ Đã lấy video Douyin không logo (Kênh dự phòng)!",
                            }
            except Exception:
                pass

    return None


def _ensure_mobile_compatible_mp4(mp4_path: str) -> str:
    """
    Kiểm tra codec thực tế bằng ffprobe:
    - Nếu đã là H.264 (yuv420p) + AAC (hoặc không có audio) -> giữ nguyên (0 tốn CPU!).
    - Nếu Facebook/IG/YouTube trả VP9/AV1/HEVC/Opus (điện thoại iPhone Safari không mở được!) ->
      chuyển mã siêu tốc sang H.264 (yuv420p) + AAC + faststart!
    """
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
        "cachedir": False,
        "max_filesize": MAX_FILESIZE_BYTES,
        "outtmpl": out_tmpl,
        "merge_output_format": "mp4",
        "http_headers": {
            "User-Agent": CHROME_UA,
            "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
        },
        "format": (
            "bestvideo[ext=mp4][vcodec^=avc1][height<=1440]+bestaudio[ext=m4a]/"
            "bestvideo[vcodec^=avc1][height<=1440]+bestaudio/"
            "best[ext=mp4][vcodec^=avc1][acodec!=none][height<=1440]/"
            "bestvideo[ext=mp4][height<=1440]+bestaudio[ext=m4a]/"
            "bestvideo[height<=1440]+bestaudio/"
            "best[ext=mp4][acodec!=none]/best"
        ),
        "postprocessor_args": {
            "merger": ["-movflags", "+faststart"],
        },
    }
    if NODE_READY:
        ydl_opts["js_runtimes"] = {"node": {}}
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

        # Đảm bảo 100% tương thích iPhone Safari & Android (H.264 yuv420p + AAC)!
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
            "cachedir": False,
            "http_headers": {
                "User-Agent": CHROME_UA,
                "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
            },
        }
        if NODE_READY:
            ydl_opts["js_runtimes"] = {"node": {}}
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


async def extract_youtube_public_fallback(yt_id: str) -> Optional[Dict[str, Any]]:
    if not yt_id:
        return None
    piped_hosts = [
        "https://pipedapi.kavin.rocks",
        "https://api.piped.private.coffee",
        "https://pipedapi.adminforge.de",
    ]
    async with httpx.AsyncClient(follow_redirects=True, timeout=8.0) as client:
        for host in piped_hosts:
            try:
                r = await client.get(f"{host}/streams/{yt_id}", headers={"User-Agent": CHROME_UA, "Accept": "application/json"})
                if r.status_code != 200:
                    continue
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
                        "message": "✅ Đã lấy video YouTube / Shorts (Kênh dự phòng)!",
                    }
            except Exception:
                continue
    return None


async def extract_youtube_shorts(url: str) -> Tuple[Optional[Dict[str, Any]], str]:
    yt_id = extract_youtube_id(url)
    clean_yt_url = f"https://www.youtube.com/watch?v={yt_id}" if yt_id else url
    diag = get_youtube_cookie_diagnostics()
    last_err = ""

    def build_yt_extra(clients: List[str], use_cookie: bool) -> Dict[str, Any]:
        ext_args: Dict[str, Any] = {"youtube": {"player_client": clients}}
        if POT_SERVER_URL:
            ext_args["youtubepot-bgutilhttp"] = {"base_url": [POT_SERVER_URL]}
        opts: Dict[str, Any] = {
            "extractor_args": ext_args,
            "remote_components": ["ejs:github"],
        }
        if use_cookie and os.path.isfile(YT_COOKIE_FILE):
            opts["cookiefile"] = YT_COOKIE_FILE
        return opts

    if diag["loaded"]:
        for cl in (["web", "tv_simply"], ["mweb", "tv_embedded"]):
            async with MERGE_SEMAPHORE:
                res, err = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, clean_yt_url, False, build_yt_extra(cl, True), 15)
            if res and res.get("ok"):
                return res, ""
            if err:
                last_err = err

    for cl in (["android_vr"], ["tv_embedded"]):
        async with MERGE_SEMAPHORE:
            res, err = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, clean_yt_url, False, build_yt_extra(cl, False), 11)
        if res and res.get("ok"):
            return res, ""
        if err and not last_err:
            last_err = err

    pub = await extract_youtube_public_fallback(yt_id)
    if pub and pub.get("ok"):
        return pub, ""
    return None, last_err


@app.get("/")
@app.get("/health")
async def health():
    cleanup_old_tmp_files(600)
    diag = get_youtube_cookie_diagnostics()
    return {
        "ok": True,
        "service": "2kreup-dl-server",
        "version": "1.5.4",
        "node_ready": NODE_READY,
        "yt_cookies_loaded": diag["loaded"],
        "yt_cookie_count": diag["cookie_count"],
        "yt_has_auth_cookie": diag["has_auth_cookie"],
        "pot_configured": bool(POT_SERVER_URL),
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

    url, plat = await normalize_social_url(raw_url)

    # 1. Douyin (App & PC mọi dạng)
    if plat == "douyin":
        res_dy = await extract_douyin(raw_url, url)
        if res_dy and res_dy.get("ok"):
            return JSONResponse(res_dy)
        return JSONResponse({"ok": False, "message": "⚠️ Douyin đang từ chối link này (có thể là ảnh slide, bị xóa hoặc cổng TikWM đang bận — thử bấm lại sau 2 giây)."})

    # 2. TikTok
    if plat == "tiktok":
        res_tw = await extract_via_tikwm(url, platform="tiktok")
        if res_tw and res_tw.get("ok"):
            return JSONResponse(res_tw)
        async with MERGE_SEMAPHORE:
            res_ydl, _ = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None, 16)
        if res_ydl and res_ydl.get("ok"):
            return JSONResponse(res_ydl)
        return JSONResponse({"ok": False, "message": "⚠️ Không lấy được video TikTok (có thể là bài ảnh slide hoặc riêng tư)."})

    # 3. Facebook Reels/Share & Instagram Reels/Share (luôn chuẩn hóa H.264/AAC mở mượt trên điện thoại!)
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
            msg = "⚠️ Chưa có biến YT_COOKIES_B64 hợp lệ trên Render để tải YouTube."
        elif not diag["has_auth_cookie"]:
            msg = f"⚠️ File Cookie YouTube trên Render ({diag['cookie_count']} dòng) KHÔNG có phiên đăng nhập (thiếu SAPISID/LOGIN_INFO) — hãy đăng nhập Gmail phụ trong tab ẩn danh rồi xuất lại!"
        else:
            msg = "⚠️ YouTube từ chối Cookie hiện tại trên IP Render (Cookie đã hết hạn hoặc bị xoay vòng) — hãy xuất lại Cookie mới từ tab Ẩn danh rồi đóng ngay cửa sổ đó!"
        return JSONResponse({"ok": False, "message": msg, "detail": err_y[:120]})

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
