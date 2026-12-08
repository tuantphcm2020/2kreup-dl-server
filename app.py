"""
2kreup Video Extractor Server (PA2 — Render.com / Docker miễn phí v1.5.1)
Hỗ trợ tải video KHÔNG cần Cookie cho: Douyin, TikTok, Facebook Reels, Instagram Reels, YouTube Shorts.
Nâng cấp v1.5.1:
- Tự động ghép hình + tiếng bằng FFmpeg (H.264/AAC +faststart) cho Facebook Reels, Instagram Reels & YouTube Shorts
  khi nền tảng trả về luồng tách DASH (hết hoàn toàn lỗi mất hình, mất tiếng, sai thời lượng!).
- Xoay vòng nhiều YouTube client (android_vr -> ios -> tv_embedded -> mweb) tăng tỷ lệ tải YouTube Shorts.
- Giới hạn hàng đợi tối đa 2 tác vụ FFmpeg đồng thời + giới hạn dung lượng 85MB bảo vệ RAM 512MB gói Free Render.
- Tự động dọn sạch file tạm trong /tmp/2kreup_dl sau khi tải hoặc quá 10 phút.
"""

import asyncio
import glob
import html as html_lib
import json
import os
import re
import time
import uuid
from typing import Any, Dict, Optional
from urllib.parse import quote

import httpx
import yt_dlp
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

app = FastAPI(title="2kreup Video Server v1.5.1", version="1.5.1")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_SECRET = os.environ.get("API_SECRET", "").strip()
TMP_DL_DIR = "/tmp/2kreup_dl"
os.makedirs(TMP_DL_DIR, exist_ok=True)

# Bảo vệ RAM 512MB gói Free Render: tối đa 2 tác vụ tải+ghép FFmpeg chạy đồng thời
MERGE_SEMAPHORE = asyncio.Semaphore(2)
MAX_FILESIZE_BYTES = 85 * 1024 * 1024

CHROME_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
IPHONE_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1"
)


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
    m = re.search(r"https?://[^\s\"'<>]+", s, re.I)
    if not m:
        return s
    return re.sub(r"[.,;!?)\]}。！，；？]+$", "", m.group(0)).strip()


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
    if not isinstance(obj, dict):
        return None
    vir = obj.get("videoInfoRes")
    if isinstance(vir, dict) and isinstance(vir.get("item_list"), list) and vir["item_list"]:
        return vir["item_list"][0]
    ad = obj.get("aweme_detail")
    if isinstance(ad, dict) and ad.get("video"):
        return ad
    for v in obj.values():
        if isinstance(v, dict):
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
    if "facebook.com" in low or "fb.watch" in low:
        return "facebook"
    if "instagram.com" in low:
        return "instagram"
    if "youtu" in low:
        return "youtube"
    return "video"


async def extract_via_tikwm(url: str, platform: str = "tiktok", aweme_id: str = "") -> Optional[Dict[str, Any]]:
    async with httpx.AsyncClient(follow_redirects=True, timeout=16.0) as client:
        try:
            r = await client.get(
                "https://www.tikwm.com/api/",
                params={"url": url, "hd": "1"},
                headers={"User-Agent": CHROME_UA, "Accept": "application/json", "Referer": "https://www.tikwm.com/"},
            )
            rj = r.json()
            data = rj.get("data") if isinstance(rj, dict) else None
            if rj.get("code") == 0 and isinstance(data, dict) and (data.get("play") or data.get("hdplay")):
                vurl = str(data.get("play") or data.get("hdplay"))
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
                    "referer": "https://www.tiktok.com/",
                    "ua": CHROME_UA,
                    "message": f"✅ Đã lấy video {platform.upper()} không logo (Server PA2)!",
                }
        except Exception:
            pass
    return None


async def extract_douyin(url: str) -> Optional[Dict[str, Any]]:
    """Giữ nguyên luồng Douyin đã hoạt động ổn định 100% ở v1.5."""
    target_url = url
    async with httpx.AsyncClient(follow_redirects=True, timeout=20.0) as client:
        if "v.douyin.com" in url.lower():
            try:
                r = await client.get(url, headers={"User-Agent": IPHONE_UA, "Accept-Language": "zh-CN,zh;q=0.9"})
                if str(r.url):
                    target_url = str(r.url)
            except Exception:
                pass

        m_id = re.search(r"(?:modal_id=|/video/|/note/|/slides/|vid=)(\d{10,24})", target_url)
        aweme_id = m_id.group(1) if m_id else ""

        if aweme_id:
            try:
                share_url = f"https://www.iesdouyin.com/share/video/{aweme_id}/"
                r = await client.get(
                    share_url,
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

    for cand in ([url, f"https://www.douyin.com/video/{aweme_id}"] if aweme_id else [url]):
        res_tw = await extract_via_tikwm(cand, platform="douyin", aweme_id=aweme_id)
        if res_tw:
            return res_tw

    return None


def _is_true_progressive_mp4(fmt: Dict[str, Any]) -> bool:
    """Chỉ chấp nhận link trực tiếp khi ĐẢM BẢO có cả hình H.264 lẫn tiếng AAC, KHÔNG phải phân mảnh DASH/HLS."""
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
    # Tránh HEVC/VP9/AV1 vốn hay gây đen màn hình trên một số trình duyệt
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


def _download_and_merge_mp4_sync(url: str, extra_opts: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """
    Tải và ghép chuẩn MP4 (H.264 + AAC + faststart) bằng yt-dlp + FFmpeg.
    Giải quyết 100% lỗi Facebook Reels, Instagram Reels & YouTube Shorts tách luồng DASH không hình/không tiếng!
    """
    cleanup_old_tmp_files(600)
    plat = detect_platform(url)
    fid = uuid.uuid4().hex[:14]
    out_tmpl = os.path.join(TMP_DL_DIR, f"{fid}.%(ext)s")
    final_mp4 = os.path.join(TMP_DL_DIR, f"{fid}.mp4")

    ydl_opts: Dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "socket_timeout": 25,
        "cachedir": False,
        "max_filesize": MAX_FILESIZE_BYTES,
        "outtmpl": out_tmpl,
        "merge_output_format": "mp4",
        "http_headers": {
            "User-Agent": CHROME_UA,
            "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
        },
        # Ưu tiên ghép luồng H.264 (avc1) + AAC (m4a) tối đa 1080p để phát mượt trên mọi trình duyệt
        "format": (
            "bestvideo[ext=mp4][vcodec^=avc1][height<=1080]+bestaudio[ext=m4a]/"
            "bestvideo[vcodec^=avc1][height<=1080]+bestaudio/"
            "best[ext=mp4][vcodec^=avc1][acodec!=none][height<=1080]/"
            "bestvideo[ext=mp4][height<=1080]+bestaudio[ext=m4a]/"
            "bestvideo[height<=1080]+bestaudio/"
            "best[ext=mp4][acodec!=none]/best"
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
                return None
            if "entries" in info and info["entries"]:
                info = info["entries"][0]

        # Tìm file mp4 kết quả trong /tmp/2kreup_dl
        produced = ""
        if os.path.isfile(final_mp4) and os.path.getsize(final_mp4) > 15000:
            produced = final_mp4
        else:
            for cand in glob.glob(os.path.join(TMP_DL_DIR, f"{fid}.*")):
                if cand.endswith(".mp4") and os.path.getsize(cand) > 15000:
                    produced = cand
                    break

        if not produced:
            # Dọn file rác nếu lỗi giữa chừng
            for cand in glob.glob(os.path.join(TMP_DL_DIR, f"{fid}.*")):
                try:
                    os.remove(cand)
                except Exception:
                    pass
            return None

        if produced != final_mp4:
            try:
                os.replace(produced, final_mp4)
            except Exception:
                final_mp4 = produced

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
            "message": f"✅ Đã tải & ghép chuẩn hình+tiếng {plat.upper()} (Server PA2)!",
        }
    except Exception:
        for cand in glob.glob(os.path.join(TMP_DL_DIR, f"{fid}.*")):
            try:
                os.remove(cand)
            except Exception:
                pass
        return None


def _run_ytdlp_fast_or_merge_sync(url: str, force_merge: bool = False, extra_opts: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """Kiểm tra nhanh progressive MP4 chuẩn; nếu chỉ có DASH tách luồng (FB/IG/YT) thì tự tải+ghép FFmpeg."""
    plat = detect_platform(url)

    if not force_merge:
        ydl_opts: Dict[str, Any] = {
            "quiet": True,
            "no_warnings": True,
            "skip_download": True,
            "noplaylist": True,
            "socket_timeout": 20,
            "cachedir": False,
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
                        }
        except Exception:
            pass

    # Fallback: tải & ghép bằng FFmpeg để chắc chắn có đủ hình H.264 + tiếng AAC!
    return _download_and_merge_mp4_sync(url, extra_opts=extra_opts)


async def extract_youtube_shorts(url: str) -> Optional[Dict[str, Any]]:
    """Xoay vòng nhiều YouTube client để vượt chặn bot trên IP datacenter (Render)."""
    clients_to_try = [
        ["android_vr"],
        ["ios"],
        ["tv_embedded"],
        ["mweb"],
        ["android", "web"],
    ]
    for cl in clients_to_try:
        extra = {"extractor_args": {"youtube": {"player_client": cl}}}
        async with MERGE_SEMAPHORE:
            res = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, extra)
        if res and res.get("ok"):
            return res
    return None


@app.get("/")
@app.get("/health")
async def health():
    cleanup_old_tmp_files(600)
    return {"ok": True, "service": "2kreup-dl-server", "version": "1.5.1"}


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

    url = extract_first_url(str(body.get("url") or ""))
    if not url or not url.startswith("http"):
        return JSONResponse({"ok": False, "message": "⚠️ Link video không hợp lệ!"})

    plat = detect_platform(url)

    # 1. Douyin (giữ luồng đã chạy mượt 100%)
    if plat == "douyin":
        res_dy = await extract_douyin(url)
        if res_dy and res_dy.get("ok"):
            return JSONResponse(res_dy)
        async with MERGE_SEMAPHORE:
            res_fb = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None)
        if res_fb and res_fb.get("ok"):
            return JSONResponse(res_fb)
        return JSONResponse({"ok": False, "message": "⚠️ Không lấy được video Douyin (có thể là ảnh slide hoặc đã bị xóa)."})

    # 2. TikTok (giữ luồng đã chạy mượt 100%)
    if plat == "tiktok":
        res_tw = await extract_via_tikwm(url, platform="tiktok")
        if res_tw and res_tw.get("ok"):
            return JSONResponse(res_tw)
        async with MERGE_SEMAPHORE:
            res_ydl = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None)
        if res_ydl and res_ydl.get("ok"):
            return JSONResponse(res_ydl)
        return JSONResponse({"ok": False, "message": "⚠️ Không lấy được video TikTok (có thể là ảnh slide hoặc riêng tư)."})

    # 3. Facebook Reels & Instagram Reels -> Ưu tiên ghép FFmpeg nếu chỉ có DASH tách luồng!
    if plat in ("facebook", "instagram"):
        async with MERGE_SEMAPHORE:
            res_meta = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None)
        if res_meta and res_meta.get("ok"):
            return JSONResponse(res_meta)
        return JSONResponse({
            "ok": False,
            "message": f"⚠️ Không lấy được video {plat.upper()} này (có thể đang ở chế độ riêng tư, nhóm kín hoặc giới hạn độ tuổi).",
        })

    # 4. YouTube / YouTube Shorts -> xoay vòng client vượt chặn IP datacenter + ghép FFmpeg
    if plat == "youtube":
        res_yt = await extract_youtube_shorts(url)
        if res_yt and res_yt.get("ok"):
            return JSONResponse(res_yt)
        return JSONResponse({
            "ok": False,
            "message": "⚠️ YouTube đang chặn IP máy chủ đối với video Shorts này — hãy thử link khác hoặc tải MP4 sẵn.",
        })

    # 5. Các link video công khai khác
    async with MERGE_SEMAPHORE:
        res_other = await asyncio.to_thread(_run_ytdlp_fast_or_merge_sync, url, False, None)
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
