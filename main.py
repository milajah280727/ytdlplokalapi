from fastapi import FastAPI, Query, BackgroundTasks, Request, HTTPException, Depends
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
import yt_dlp
import os
import asyncio
from pathlib import Path
from dotenv import load_dotenv
import tempfile
import urllib.parse
import re
import time
from typing import Optional, Dict, Any, List
import aiofiles
import shutil
from functools import lru_cache
import httpx  # Diperlukan untuk proxy streaming

# Memuat variabel lingkungan dari file .env
load_dotenv()

app = FastAPI(title="YouTube Downloader API", version="3.4.0")

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- KONFIGURASI ---
MAX_CONCURRENT_DOWNLOADS = 5
TEMP_DIR = tempfile.mkdtemp(prefix="yt_downloader_")
CLEANUP_INTERVAL = 3600  # 1 jam
COOKIE_PATH = os.path.join(TEMP_DIR, "cookies.txt")

# Inisialisasi file cookie
cookie_txt = os.getenv("YOUTUBE_COOKIES", "")
if cookie_txt.strip():
    try:
        with open(COOKIE_PATH, "w") as f:
            f.write(cookie_txt.strip() + "\n")
        print(f"✅ Cookie file created at: {COOKIE_PATH}")
    except Exception as e:
        print(f"❌ Cookie write error: {e}")
        COOKIE_PATH = None

# --- SEMAPHORE UNTUK MENGONTROL UNDUHAN BERJAMAK ---
download_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)

# --- FUNGSI PEMBANTU ---

def create_content_disposition_header(filename: str) -> str:
    """Membuat header Content-Disposition yang benar dengan encoding UTF-8."""
    encoded_filename = urllib.parse.quote(filename.encode('utf-8'))
    return f'attachment; filename*=UTF-8\'\'{encoded_filename}'

def get_unique_resolutions(formats: List[Dict[str, Any]]) -> List[str]:
    """Mengambil daftar resolusi unik dari daftar format yt-dlp."""
    resolutions = set()
    for f in formats:
        if f.get('vcodec') != 'none' and f.get('height'):
            resolutions.add(str(f['height']))
    return sorted(list(resolutions), key=int)

@lru_cache(maxsize=128)
def get_cached_info(url: str) -> Dict[str, Any]:
    """Cache info video untuk mengurangi panggilan API."""
    ydl_opts = {
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        return ydl.extract_info(url, download=False)

async def get_ydl_info(url: str) -> Dict[str, Any]:
    """Mendapatkan info video dengan cache."""
    try:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, get_cached_info, url)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Gagal mengekstrak info: {str(e)}")

def get_best_video_stream_url(info: Dict[str, Any], resolution: str) -> Optional[str]:
    """Mencari URL stream video terbaik (file tunggal) pada atau di bawah resolusi yang diminta."""
    formats = info.get('formats', [])
    
    # Filter untuk format yang memiliki video dan audio, dan resolusinya sesuai
    valid_formats = [
        f for f in formats 
        if f.get('vcodec') != 'none' and f.get('acodec') != 'none' and f.get('height', 0) <= int(resolution)
    ]
    
    if not valid_formats:
        # Fallback ke format apa pun yang memiliki video dan audio
        valid_formats = [f for f in formats if f.get('vcodec') != 'none' and f.get('acodec') != 'none']

    if valid_formats:
        # Urutkan berdasarkan resolusi, lalu fps, lalu bitrate total
        best_format = max(valid_formats, key=lambda f: (f.get('height', 0), f.get('fps', 0), f.get('tbr', 0)))
        return best_format.get('url')
    
    return None

def get_best_audio_stream_url(info: Dict[str, Any]) -> Optional[str]:
    """Mencari URL stream audio terbaik."""
    formats = info.get('formats', [])
    audio_formats = [f for f in formats if f.get('vcodec') == 'none' and f.get('acodec') != 'none']
    
    if audio_formats:
        # Urutkan berdasarkan audio bitrate (abr)
        best_format = max(audio_formats, key=lambda f: f.get('abr', 0))
        return best_format.get('url')
        
    return None

async def range_requests(file_path: Path, request: Request, media_type: str):
    """Menangani HTTP Range Requests untuk streaming dari file lokal."""
    file_size = file_path.stat().st_size
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(file_size),
    }

    range_header = request.headers.get("Range")
    if not range_header:
        async def send_full_file():
            async with aiofiles.open(file_path, "rb") as f:
                while chunk := await f.read(64 * 1024):
                    yield chunk
        return StreamingResponse(send_full_file(), media_type=media_type, headers=headers)

    range_match = re.match(r'bytes=(\d+)-(\d*)', range_header)
    if not range_match:
        raise HTTPException(status_code=400, detail="Invalid Range header")
    
    start = int(range_match.group(1))
    end = int(range_match.group(2)) if range_match.group(2) else file_size - 1

    if start >= file_size or end >= file_size or start > end:
        raise HTTPException(status_code=416, detail="Requested Range Not Satisfiable")

    content_length = end - start + 1
    headers.update({
        "Content-Range": f"bytes {start}-{end}/{file_size}",
        "Content-Length": str(content_length),
    })

    async def send_chunk():
        async with aiofiles.open(file_path, "rb") as f:
            await f.seek(start)
            remaining = content_length
            while remaining > 0:
                chunk_size = min(64 * 1024, remaining)
                data = await f.read(chunk_size)
                if not data:
                    break
                remaining -= len(data)
                yield data

    return StreamingResponse(
        send_chunk(),
        status_code=206,
        headers=headers,
        media_type=media_type
    )

async def download_with_ydl(url: str, ydl_opts: Dict[str, Any]) -> Dict[str, Any]:
    """Mengunduh menggunakan yt-dlp dengan kontrol semaphore."""
    async with download_semaphore:
        loop = asyncio.get_event_loop()
        
        def _download():
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                return ydl.extract_info(url, download=True)
        
        try:
            info = await loop.run_in_executor(None, _download)
            return info
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Unduhan gagal: {str(e)}")

async def find_file_in_dir(directory: Path, extensions: List[str]) -> Optional[Path]:
    """Mencari file pertama dengan ekstensi yang cocok dalam direktori."""
    for ext in extensions:
        for file_path in directory.glob(f"*.{ext}"):
            return file_path
    return None

# --- DEPENDENCIES ---
async def get_client_ip(request: Request) -> str:
    """Mengekstrak IP klien dari permintaan."""
    forwarded = request.headers.get("X-Forwarded-For")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host

# --- ENDPOINTS ---

@app.get("/")
async def home():
    return {"message": "Server aktif!", "cookies": "loaded" if COOKIE_PATH else "none"}

@app.get("/info")
async def get_info(
    url: str = Query(...),
    client_ip: str = Depends(get_client_ip)
):
    info = await get_ydl_info(url)
    return {
        "title": info.get("title", "Unknown"),
        "author": info.get("uploader", "Unknown"),
        "duration": info.get("duration", 0),
        "thumbnail": info.get("thumbnail") or (info.get("thumbnails")[-1]["url"] if info.get("thumbnails") else None),
    }

@app.get("/get-formats")
async def get_formats(
    url: str = Query(...),
    client_ip: str = Depends(get_client_ip)
):
    info = await get_ydl_info(url)
    formats = info.get('formats', [])
    resolutions = get_unique_resolutions(formats)
    return {"formats": resolutions}

# --- ENDPOINT PENCARIAN ---
@app.get("/search")
async def search_videos(
    query: str = Query(...),
    client_ip: str = Depends(get_client_ip)
):
    """Mencari video di YouTube."""
    ydl_opts = {
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            search_results = ydl.extract_info(f"ytsearch{10}:{query}", download=False)
            videos = search_results.get('entries', [])
            
            formatted_results = []
            for video in videos:
                if video:
                    formatted_results.append({
                        'id': video.get('id'),
                        'title': video.get('title'),
                        'channel': video.get('uploader'),
                        'duration': video.get('duration'),
                        'thumbnail': video.get('thumbnail'),
                    })
            return {"results": formatted_results}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Pencarian gagal: {str(e)}")


# --- FUNGSI PEMBANTU TAMBAHAN UNTUK PROXY STREAMING YANG TANGGUH ---
async def proxy_stream(request: Request, stream_url: str, media_type: str = "video/mp4"):
    """Fungsi pembantu untuk mem-proxy stream dengan penanganan error yang lebih baik."""
    headers_to_forward = {
        k: v for k, v in request.headers.items()
        if k.lower() in ['range', 'user-agent']
    }

    async def stream_generator():
        try:
            async with httpx.AsyncClient(timeout=60.0) as client:
                async with client.stream("GET", stream_url, headers=headers_to_forward) as r:
                    r.raise_for_status()
                    
                    async for chunk in r.aiter_bytes(chunk_size=8192):
                        yield chunk
        except (httpx.ReadError, httpx.ConnectError, httpx.TimeoutException) as e:
            print(f"⚠️ Proxy stream error: {type(e).__name__} - {e}")
            return
        except Exception as e:
            print(f"❌ Unexpected proxy stream error: {e}")
            return

    response_headers = {
        "Accept-Ranges": "bytes",
    }

    return StreamingResponse(
        stream_generator(),
        media_type=media_type,
        headers=response_headers
    )

# --- ENDPOINT STREAMING CEPAT (PROXY) - DIREKOMENDASIKAN ---
@app.get("/proxy-stream-video")
async def proxy_stream_video(
    request: Request,
    url: str = Query(...), 
    resolution: str = Query("1080"),
    client_ip: str = Depends(get_client_ip)
):
    """Endpoint streaming video tercepat dengan mem-proxy langsung dari YouTube."""
    info = await get_ydl_info(url)
    stream_url = get_best_video_stream_url(info, resolution)

    if not stream_url:
        raise HTTPException(status_code=404, detail="Tidak dapat menemukan URL stream video yang sesuai")

    return await proxy_stream(request, stream_url, media_type="video/mp4")

@app.get("/proxy-stream-audio")
async def proxy_stream_audio(
    request: Request,
    url: str = Query(...),
    client_ip: str = Depends(get_client_ip)
):
    """Endpoint streaming audio tercepat dengan mem-proxy langsung dari YouTube."""
    info = await get_ydl_info(url)
    stream_url = get_best_audio_stream_url(info)

    if not stream_url:
        raise HTTPException(status_code=404, detail="Tidak dapat menemukan URL stream audio yang sesuai")

    return await proxy_stream(request, stream_url, media_type="audio/mpeg")

# --- ENDPOINT UNTUK MENDAPATKAN URL LANGSUNG ---
@app.get("/get-direct-stream-url")
async def get_direct_stream_url(
    url: str = Query(...), 
    resolution: str = Query("720"),
    client_ip: str = Depends(get_client_ip)
):
    info = await get_ydl_info(url)
    
    stream_url = get_best_video_stream_url(info, resolution)
    if not stream_url:
        stream_url = get_best_audio_stream_url(info)

    if not stream_url:
        raise HTTPException(status_code=404, detail="Tidak dapat menemukan URL stream yang sesuai")
    
    return {"stream_url": stream_url}


# --- ENDPOINT UNDUHAN ---
async def process_media_request(
    url: str,
    ydl_opts_base: Dict[str, Any],
    file_extensions: List[str],
    request: Optional[Request] = None,
    is_download: bool = False,
    client_ip: str = "unknown",
    temp_dir_prefix: str = "yt_media_"
):
    """Fungsi pembantu untuk menangani logika unduhan dan streaming (lebih lambat)."""
    
    temp_dir = Path(tempfile.mkdtemp(prefix=temp_dir_prefix, dir=TEMP_DIR))
    print(f"🎬 Processing media request to temporary directory: {temp_dir}")

    ydl_opts = ydl_opts_base.copy()
    ydl_opts['outtmpl'] = str(temp_dir / '%(title)s.%(ext)s')

    try:
        info = await download_with_ydl(url, ydl_opts)
        media_file = await find_file_in_dir(temp_dir, file_extensions)
        
        if not media_file:
            raise HTTPException(status_code=500, detail="File media tidak ditemukan setelah pemrosesan")

        title = info.get("title", "media")
        
        if media_file.suffix == ".mp3":
            response_media_type = "audio/mpeg"
        elif media_file.suffix == ".mp4":
            response_media_type = "video/mp4"
        else:
            response_media_type = f"application/{media_file.suffix[1:]}"

        if is_download:
            async def file_sender():
                async with aiofiles.open(media_file, "rb") as f:
                    while chunk := await f.read(64 * 1024):
                        yield chunk
            
            content_header = create_content_disposition_header(f"{title}{media_file.suffix}")
            response = StreamingResponse(
                file_sender(),
                media_type=response_media_type,
                headers={"Content-Disposition": content_header}
            )
        else:
            if not request:
                raise HTTPException(status_code=500, detail="Request object is required for streaming")
            response = await range_requests(media_file, request, response_media_type)

        response.background = BackgroundTasks()
        response.background.add_task(shutil.rmtree, temp_dir, ignore_errors=True)
        
        return response

    except HTTPException:
        shutil.rmtree(temp_dir, ignore_errors=True)
        raise
    except Exception as e:
        shutil.rmtree(temp_dir, ignore_errors=True)
        raise HTTPException(status_code=500, detail=str(e))

# ====================================================================
# PERUBAHAN: Gunakan @app.api_route untuk menerima GET dan POST
# ====================================================================
@app.api_route("/download", methods=["GET", "POST"])
async def download_video(
    request: Request, # Tambahkan request jika diperlukan di masa depan
    url: str = Query(...), 
    quality: str = Query("1080"),
    client_ip: str = Depends(get_client_ip)
):
    ydl_opts = {
        'format': f'best[height<={quality}]+bestaudio/best[height<={quality}]/best',
        'merge_output_format': 'mp4',
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
        'retries': 3,
    }
    return await process_media_request(url, ydl_opts, ["mp4", "webm", "mkv"], is_download=True, client_ip=client_ip, temp_dir_prefix="download_video_")

@app.api_route("/download-audio", methods=["GET", "POST"])
async def download_audio(
    request: Request, # Tambahkan request jika diperlukan di masa depan
    url: str = Query(...), 
    quality: str = Query("best"),
    client_ip: str = Depends(get_client_ip)
):
    format_selector = 'bestaudio/best' if quality == "best" else f'bestaudio[abr<={quality}]/bestaudio'
    ydl_opts = {
        'format': format_selector,
        'writethumbnail': True,
        'postprocessors': [
            {'key': 'FFmpegExtractAudio', 'preferredcodec': 'mp3', 'preferredquality': quality if quality != "best" else '0'},
            {'key': 'EmbedThumbnail'},
        ],
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
        'retries': 3,
    }
    return await process_media_request(url, ydl_opts, ["mp3"], is_download=True, client_ip=client_ip, temp_dir_prefix="download_audio_")
# ====================================================================

# --- TUGAS PEMBERSIHAN ---
async def cleanup_task():
    """Pembersihan berkala direktori sementara."""
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        try:
            current_time = time.time()
            for dir_path in Path(TEMP_DIR).iterdir():
                if dir_path.is_dir():
                    dir_age = current_time - dir_path.stat().st_mtime
                    if dir_age > CLEANUP_INTERVAL:
                        print(f"🧹 Cleaning up old temporary directory: {dir_path}")
                        shutil.rmtree(dir_path, ignore_errors=True)
        except Exception as e:
            print(f"Error during cleanup: {e}")

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(cleanup_task())

@app.on_event("shutdown")
async def shutdown_event():
    try:
        shutil.rmtree(TEMP_DIR, ignore_errors=True)
        print("Cleaned up temporary directory on shutdown")
    except Exception as e:
        print(f"Error during shutdown cleanup: {e}")