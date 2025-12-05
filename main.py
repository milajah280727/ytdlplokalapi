from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse, StreamingResponse
import yt_dlp
import os
import uuid
import asyncio
from pathlib import Path
from dotenv import load_dotenv
import tempfile
import urllib.parse  # <-- MODUL BARU UNTUK ENCODE NAMA FILE

# Memuat variabel lingkungan dari file .env
load_dotenv()

app = FastAPI()

# --- FUNGSI PEMBANTU UNTUK MEMBUAT HEADER YANG AMAN ---
def create_content_disposition_header(filename: str) -> str:
    """
    Membuat header Content-Disposition yang aman untuk semua karakter.
    Menggunakan RFC 5987 encoding untuk mendukung karakter non-ASCII (emoji, aksen, dll.).
    """
    # Encode nama file ke UTF-8, lalu URL-encode agar aman untuk HTTP header
    encoded_filename = urllib.parse.quote(filename.encode('utf-8'))
    return f'attachment; filename*=UTF-8\'\'{encoded_filename}'

# --- PEMROSESAN COOKIE YANG LEBIH BAIK ---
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

# --- ENDPOINT DOWNLOAD VIDEO ---
@app.get("/download")
async def download_video(url: str = Query(...), quality: str = Query("1080")):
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

        # Ambil judul asli untuk nama file
        title = info.get("title", "video")
        # Buat header yang aman menggunakan fungsi pembantu
        content_header = create_content_disposition_header(f"{title}.mp4")

        def stream_file():
            with open(video_file, "rb") as f:
                yield from f
            asyncio.create_task(cleanup(temp_dir))

        return StreamingResponse(
            stream_file(),
            media_type="video/mp4",
            headers={"Content-Disposition": content_header}  # <-- GUNAKAN HEADER YANG SUDAH DIPROSES
        )

    except Exception as e:
        asyncio.create_task(cleanup(temp_dir))
        return JSONResponse({"error": str(e)}, status_code=500)

# --- ENDPOINT DOWNLOAD AUDIO ---
@app.get("/download-audio")
async def download_audio(url: str = Query(...), quality: str = Query("best")):
    temp_dir_path = tempfile.mkdtemp(prefix="yt_audio_dl_")
    temp_dir = Path(temp_dir_path)
    print(f"🎵 Downloading audio to temporary directory: {temp_dir}")

    if quality == "best":
        format_selector = 'bestaudio/best'
    else:
        format_selector = f'bestaudio[abr<={quality}]/bestaudio'

    ydl_opts = {
        'format': format_selector,
        'postprocessors': [{
            'key': 'FFmpegExtractAudio',
            'preferredcodec': 'mp3',
            'preferredquality': quality if quality != "best" else '0',
        }],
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

        # Ambil judul asli untuk nama file
        title = info.get("title", "audio")
        # Buat header yang aman menggunakan fungsi pembantu
        content_header = create_content_disposition_header(f"{title}.mp3")

        def stream_file():
            with open(audio_file, "rb") as f:
                yield from f
            asyncio.create_task(cleanup(temp_dir))

        return StreamingResponse(
            stream_file(),
            media_type="audio/mpeg",
            headers={"Content-Disposition": content_header}  # <-- GUNAKAN HEADER YANG SUDAH DIPROSES
        )

    except Exception as e:
        asyncio.create_task(cleanup(temp_dir))
        return JSONResponse({"error": str(e)}, status_code=500)

# --- FUNGSI PEMBERSIH ---
async def cleanup(directory: Path):
    await asyncio.sleep(600)
    try:
        print(f"🧹 Cleaning up temporary directory: {directory}")
        for f in directory.iterdir():
            f.unlink()
        directory.rmdir()
    except Exception as e:
        print(f"Error during cleanup of {directory}: {e}")