"""
2kreup Video Extractor Server (PA2 — Hugging Face Spaces / Docker miễn phí)
Hỗ trợ tải video KHÔNG cần Cookie cho: Douyin, TikTok, Facebook Reels, Instagram Reels, YouTube Shorts.
Cổng mặc định: 7860 (chuẩn Hugging Face Spaces).
"""

import asyncio
import html as html_lib
import json
import os
import re
import time
from typing import Any, Dict, Optional
from urllib.parse import quote

import httpx
import yt_dlp
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI(title="2kreup Video Server v1.5", version="1.5.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_SECRET = os.environ.get("API_SECRET", "").strip()
CHROME_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
IPHONE_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1"
)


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
                # Ưu tiên play (H.264) để 100% có hình + tiếng trên Chrome/Safari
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
    """Tầng chuyên biệt cho Douyin chạy từ IP Hugging Face (vượt chặn IP Cloudflare)."""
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

        # Tầng 1: iesdouyin mobile share -> đọc window._ROUTER_DATA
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

    # Tầng 2: TikWM cho Douyin
    for cand in ([url, f"https://www.douyin.com/video/{aweme_id}"] if aweme_id else [url]):
        res_tw = await extract_via_tikwm(cand, platform="douyin", aweme_id=aweme_id)
        if res_tw:
            return res_tw

    return None


def _run_ytdlp_sync(url: str) -> Optional[Dict[str, Any]]:
    """Chạy yt-dlp ưu tiên định dạng MP4 H.264 có sẵn cả hình + tiếng (progressive)."""
    ydl_opts = {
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
        "format": "best[ext=mp4][vcodec^=avc1][acodec!=none]/best[ext=mp4][acodec!=none]/best[ext=mp4]/best",
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            if not info:
                return None
            if "entries" in info and info["entries"]:
                info = info["entries"][0]

            video_url = info.get("url") or ""
            req_headers = info.get("http_headers") or {}

            formats = info.get("formats") or []
            if formats:
                def score_fmt(f: Dict[str, Any]) -> int:
                    u = str(f.get("url") or "")
                    if not u.startswith("http") or ".m3u8" in u:
                        return -100
                    ext = str(f.get("ext") or "")
                    vc = str(f.get("vcodec") or "none")
                    ac = str(f.get("acodec") or "none")
                    if vc == "none":
                        return -50
                    sc = 0
                    if ext == "mp4":
                        sc += 40
                    if ac != "none":
                        sc += 50
                    if "avc" in vc or "h264" in vc:
                        sc += 30
                    h = int(f.get("height") or 0)
                    if 480 <= h <= 1280:
                        sc += 20
                    elif h > 1280:
                        sc += 10
                    return sc

                best = max(formats, key=score_fmt)
                if score_fmt(best) > 0 and best.get("url"):
                    video_url = best["url"]
                    req_headers = best.get("http_headers") or req_headers

            if not video_url or not video_url.startswith("http"):
                return None

            low = url.lower()
            plat = "video"
            if "tiktok.com" in low:
                plat = "tiktok"
            elif "douyin.com" in low or "iesdouyin.com" in low:
                plat = "douyin"
            elif "facebook.com" in low or "fb.watch" in low:
                plat = "facebook"
            elif "instagram.com" in low:
                plat = "instagram"
            elif "youtu" in low:
                plat = "youtube"

            vid_id = str(info.get("id") or int(time.time()))
            raw_title = info.get("title") or info.get("description") or f"{plat}_{vid_id}"
            title = clean_title(raw_title, f"{plat}_{vid_id}")

            return {
                "ok": True,
                "platform": plat,
                "title": title,
                "filename": f"{plat}_{vid_id}.mp4",
                "videoUrl": video_url,
                "referer": req_headers.get("Referer") or "",
                "ua": req_headers.get("User-Agent") or CHROME_UA,
                "message": f"✅ Đã lấy video {plat.upper()} thành công (Server PA2)!",
            }
    except Exception:
        return None


@app.get("/")
@app.get("/health")
async def health():
    return {"ok": True, "service": "2kreup-dl-server", "version": "1.5.0"}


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

    low = url.lower()

    # 1. Douyin: chạy bộ bóc tách chuyên biệt trước, rồi dự phòng yt-dlp
    if "douyin.com" in low or "iesdouyin.com" in low:
        res_dy = await extract_douyin(url)
        if res_dy and res_dy.get("ok"):
            return JSONResponse(res_dy)

    # 2. TikTok: chạy yt-dlp trước, rồi dự phòng TikWM
    if "tiktok.com" in low:
        res_ydl = await asyncio.to_thread(_run_ytdlp_sync, url)
        if res_ydl and res_ydl.get("ok"):
            return JSONResponse(res_ydl)
        res_tw = await extract_via_tikwm(url, platform="tiktok")
        if res_tw and res_tw.get("ok"):
            return JSONResponse(res_tw)
        return JSONResponse({"ok": False, "message": "⚠️ Không lấy được video TikTok (có thể là ảnh slide hoặc riêng tư)."})

    # 3. Facebook Reels / Instagram Reels / YouTube Shorts / Douyin dự phòng -> yt-dlp
    res_ydl = await asyncio.to_thread(_run_ytdlp_sync, url)
    if res_ydl and res_ydl.get("ok"):
        return JSONResponse(res_ydl)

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
