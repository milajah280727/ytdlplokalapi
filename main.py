from fastapi import FastAPI, Query, BackgroundTasks, Request  # <-- TAMBAHKAN Request
from fastapi.responses import JSONResponse, StreamingResponse
import yt_dlp
import os
import uuid
import asyncio
from pathlib import Path
from dotenv import load_dotenv
import tempfile
import urllib.parse
import re # Untuk parsing header

# Memuat variabel lingkungan dari file .env
load_dotenv()

app = FastAPI()

# --- FUNGSI PEMBANTU ---

def create_content_disposition_header(filename: str) -> str:
    encoded_filename = urllib.parse.quote(filename.encode('utf-8'))
    return f'attachment; filename*=UTF-8\'\'{encoded_filename}'

def get_unique_resolutions(formats):
    """Mengambil daftar resolusi unik dari daftar format yt-dlp."""
    resolutions = set()
    for f in formats:
        if f.get('vcodec') != 'none' and f.get('height'):
            resolutions.add(str(f['height']))
    return sorted(list(resolutions), key=int)

# --- FUNGSI UNTUK MENANGANI RANGE REQUESTS ---
async def range_requests(file_path: Path, request: Request):
    """Fungsi untuk mengirim file dengan dukungan HTTP Range Requests."""
    file_size = file_path.stat().st_size
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(file_size),
    }

    range_header = request.headers.get("Range")
    if range_header is None:
        # Jika tidak ada Range header, kirim file keseluruhan
        return StreamingResponse(
            file_path.open("rb"),
            media_type="video/mp4", # Sesuaikan jika perlu
            headers=headers
        )

    # Jika ada Range header, parse untuk mendapatkan start dan end byte
    range_match = re.match(r'bytes=(\d+)-(\d*)', range_header)
    start = int(range_match.group(1))
    end = int(range_match.group(2)) if range_match.group(2) else file_size - 1

    # Validasi range
    if start >= file_size or end >= file_size or start > end:
        return JSONResponse(
            {"detail": "Requested Range Not Satisfiable"},
            status_code=416
        )

    content_length = end - start + 1
    headers.update({
        "Content-Range": f"bytes {start}-{end}/{file_size}",
        "Content-Length": str(content_length),
    })

    async def send_chunk():
        with file_path.open("rb") as f:
            f.seek(start)
            remaining = content_length
            while remaining > 0:
                chunk_size = min(4096, remaining)
                data = f.read(chunk_size)
                if not data:
                    break
                remaining -= len(data)
                yield data

    return StreamingResponse(
        send_chunk(),
        status_code=206,  # 206 Partial Content
        headers=headers,
        media_type="video/mp4" # Sesuaikan jika perlu
    )

# --- PEMROSESAN COOKIE ---
COOKIE_PATH = None
cookie_txt = os.getenv("YOUTUBE_COOKIES", "")
if cookie_txt.strip():
    try:
        temp_cookie_file = tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.txt', encoding='utf-8')
        COOKIE_PATH = temp_cookie_file.name
        temp_cookie_file.write(cookie_txt.strip() + "\n")
        temp_cookie_file.close()
        print(f"✅ Cookie file created at: {COOKIE_PATH}")
    except Exception as e:
        print(f"❌ Cookie write error: {e}")
        COOKIE_PATH = None

# --- ENDPOINT UTAMA ---
@app.get("/")
async def home():
    return {"message": "Server aktif!", "cookies": "loaded" if COOKIE_PATH else "none"}

# --- ENDPOINT INFO VIDEO ---
@app.get("/info")
async def get_info(url: str = Query(...)):
    ydl_opts = {
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
        return {
            "title": info.get("title", "Unknown"),
            "author": info.get("uploader", "Unknown"),
            "duration": info.get("duration", 0),
            "thumbnail": info.get("thumbnail") or (info.get("thumbnails")[-1]["url"] if info.get("thumbnails") else None),
        }
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

# --- ENDPOINT BARU: UNTUK MENDAPATKAN DAFTAR RESOLUSI ---
@app.get("/get-formats")
async def get_formats(url: str = Query(...)):
    """Mengembalikan daftar resolusi video yang tersedia."""
    ydl_opts = {
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            formats = info.get('formats', [])
            resolutions = get_unique_resolutions(formats)
            return {"formats": resolutions}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

# --- ENDPOINT STREAMING VIDEO ---
@app.get("/stream-video")
async def stream_video(
    request: Request, # <-- TAMBAHKAN Request
    url: str = Query(...), 
    resolution: str = Query("720"),
    background_tasks: BackgroundTasks = BackgroundTasks()
):
    temp_dir_path = tempfile.mkdtemp(prefix="yt_video_stream_")
    temp_dir = Path(temp_dir_path)
    print(f"🎬 Preparing video stream ({resolution}p) to temporary directory: {temp_dir}")

    # Pilih format video dan audio terbaik sesuai resolusi
    format_selector = f'bestvideo[height={resolution}]+bestaudio/best[height={resolution}]/best'
    
    ydl_opts = {
        'format': format_selector,
        'merge_output_format': 'mp4',
        'outtmpl': str(temp_dir / '%(title)s.%(ext)s'),
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
        'retries': 3,
    }

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            ydl.download([url]) # Gunakan download untuk memastikan file siap

        video_file = next((f for f in temp_dir.iterdir() if f.suffix == ".mp4"), None)
        if not video_file:
            return JSONResponse({"error": "Video stream tidak dapat disiapkan"}, status_code=500)

        # Jadwalkan pembersihan setelah 1 jam (streaming bisa lama)
        background_tasks.add_task(cleanup, temp_dir, delay=3600)

        # Gunakan fungsi range_requests untuk streaming
        return await range_requests(video_file, request)

    except Exception as e:
        background_tasks.add_task(cleanup, temp_dir)
        return JSONResponse({"error": str(e)}, status_code=500)

# --- ENDPOINT STREAMING AUDIO ---
@app.get("/stream-audio")
async def stream_audio(
    request: Request, # <-- TAMBAHKAN Request
    url: str = Query(...),
    background_tasks: BackgroundTasks = BackgroundTasks()
):
    temp_dir_path = tempfile.mkdtemp(prefix="yt_audio_stream_")
    temp_dir = Path(temp_dir_path)
    print(f"🎵 Preparing audio stream to temporary directory: {temp_dir}")

    ydl_opts = {
        'format': 'bestaudio/best',
        'postprocessors': [{
            'key': 'FFmpegExtractAudio',
            'preferredcodec': 'mp3',
            'preferredquality': '0',
        }],
        'outtmpl': str(temp_dir / '%(title)s.%(ext)s'),
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
        'retries': 3,
    }

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            ydl.download([url])

        audio_file = next((f for f in temp_dir.iterdir() if f.suffix == ".mp3"), None)
        if not audio_file:
            return JSONResponse({"error": "Audio stream tidak dapat disiapkan"}, status_code=500)
            
        # Jadwalkan pembersihan
        background_tasks.add_task(cleanup, temp_dir, delay=3600)

        # Gunakan fungsi range_requests untuk streaming
        return await range_requests(audio_file, request)

    except Exception as e:
        background_tasks.add_task(cleanup, temp_dir)
        return JSONResponse({"error": str(e)}, status_code=500)


# --- Endpoint Download (Tidak Berubah) ---
# ... (kode untuk /download dan /download-audio tetap sama seperti sebelumnya) ...


# --- FUNGSI PEMBERSIH YANG DIPERBAIKI ---
async def cleanup(directory: Path, delay: int = 600):
    """Membersihkan direktori setelah delay tertentu (dalam detik)."""
    await asyncio.sleep(delay)
    try:
        print(f"🧹 Cleaning up temporary directory: {directory}")
        for f in directory.iterdir():
            f.unlink()
        directory.rmdir()
    except Exception as e:
        print(f"Error during cleanup of {directory}: {e}")

# Saya akan menyertakan kembali endpoint download agar kode Anda lengkap
# --- ENDPOINT DOWNLOAD VIDEO ---
@app.get("/download")
async def download_video(
    url: str = Query(...), 
    quality: str = Query("1080"),
    background_tasks: BackgroundTasks = BackgroundTasks()
):
    temp_dir_path = tempfile.mkdtemp(prefix="yt_video_dl_")
    temp_dir = Path(temp_dir_path)
    print(f"📁 Downloading video to temporary directory: {temp_dir}")

    ydl_opts = {
        'format': f'best[height<={quality}]+bestaudio/best[height<={quality}]/best',
        'merge_output_format': 'mp4',
        'outtmpl': str(temp_dir / '%(title)s.%(ext)s'),
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
        'retries': 3,
    }

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=True)

        video_file = next((f for f in temp_dir.iterdir() if f.suffix in {".mp4", ".webm", ".mkv"}), None)
        if not video_file:
            return JSONResponse({"error": "Video tidak ditemukan setelah download"}, status_code=500)

        title = info.get("title", "video")
        content_header = create_content_disposition_header(f"{title}.mp4")

        background_tasks.add_task(cleanup, temp_dir)

        def stream_file():
            with open(video_file, "rb") as f:
                yield from f

        return StreamingResponse(
            stream_file(),
            media_type="video/mp4",
            headers={"Content-Disposition": content_header}
        )

    except Exception as e:
        background_tasks.add_task(cleanup, temp_dir)
        return JSONResponse({"error": str(e)}, status_code=500)

# --- ENDPOINT DOWNLOAD AUDIO ---
@app.get("/download-audio")
async def download_audio(
    url: str = Query(...), 
    quality: str = Query("best"),
    background_tasks: BackgroundTasks = BackgroundTasks()
):
    temp_dir_path = tempfile.mkdtemp(prefix="yt_audio_dl_")
    temp_dir = Path(temp_dir_path)
    print(f"🎵 Downloading audio to temporary directory: {temp_dir}")

    if quality == "best":
        format_selector = 'bestaudio/best'
    else:
        format_selector = f'bestaudio[abr<={quality}]/bestaudio'

    ydl_opts = {
        'format': format_selector,
        'writethumbnail': True,
        'postprocessors': [
            {
                'key': 'FFmpegExtractAudio',
                'preferredcodec': 'mp3',
                'preferredquality': quality if quality != "best" else '0',
            },
            {
                'key': 'EmbedThumbnail',
            },
        ],
        'outtmpl': str(temp_dir / '%(title)s.%(ext)s'),
        'quiet': True,
        'no_warnings': True,
        'cookiefile': COOKIE_PATH,
        'retries': 3,
    }

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=True)

        audio_file = next((f for f in temp_dir.iterdir() if f.suffix == ".mp3"), None)
        if not audio_file:
            return JSONResponse({"error": "Audio tidak ditemukan setelah konversi"}, status_code=500)

        title = info.get("title", "audio")
        content_header = create_content_disposition_header(f"{title}.mp3")

        background_tasks.add_task(cleanup, temp_dir)

        def stream_file():
            with open(audio_file, "rb") as f:
                yield from f

        return StreamingResponse(
            stream_file(),
            media_type="audio/mpeg",
            headers={"Content-Disposition": content_header}
        )

    except Exception as e:
        background_tasks.add_task(cleanup, temp_dir)
        return JSONResponse({"error": str(e)}, status_code=500)
