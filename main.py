import json
import mimetypes
import os
import re
import shutil
import socket
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator
from urllib.parse import quote

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel

from blob_storage import (
    browse_folder_blobs,
    build_blob_manifest,
    build_download_disposition,
    create_folder_meta,
    delete_folder_blobs,
    get_folder_meta,
    head_folder_file_blob,
    iter_blob_range,
    list_folders_meta,
    upload_folder_batch,
)
from database import (
    create_folder_record,
    delete_folder_record,
    get_folder,
    increment_folder_stats,
    init_db,
    list_folders,
)

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
STORAGE_DIR = BASE_DIR / "storage" / "folders"
CHUNK_SIZE = 1024 * 1024
FOLDER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{4,64}$")


def storage_mode() -> str:
    """Return active storage backend: 'blob', 'local', or 'unconfigured'."""
    if (os.environ.get("BLOB_READ_WRITE_TOKEN") or "").strip():
        return "blob"
    if (os.environ.get("VERCEL") or "").strip():
        return "unconfigured"
    return "local"


def require_storage() -> str:
    """Ensure storage is configured before handling API requests."""
    mode = storage_mode()
    if mode == "unconfigured":
        raise HTTPException(
            status_code=503,
            detail="BLOB_READ_WRITE_TOKEN is not configured. Connect a Vercel Blob store in your Vercel project Storage tab.",
        )
    return mode


@asynccontextmanager
async def lifespan(app: FastAPI):
    if storage_mode() == "local":
        STORAGE_DIR.mkdir(parents=True, exist_ok=True)
        init_db()
    yield


app = FastAPI(title="Local Folder Share", lifespan=lifespan)


class FolderInitRequest(BaseModel):
    folder_name: str


def get_local_ip() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("10.255.255.255", 1))
            ip = sock.getsockname()[0]
            if ip and not ip.startswith("127."):
                return ip
    except OSError:
        pass

    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith("127.") and not ip.startswith("169.254."):
                return ip
    except OSError:
        pass

    return "127.0.0.1"


def get_server_urls(request: Request) -> tuple[str, int, str]:
    lan_ip = get_local_ip()
    port = request.url.port or 8000
    host_header = (request.headers.get("host") or "").strip()
    host_only = host_header.split(":")[0].lower()
    if host_header and host_only not in ("localhost", "127.0.0.1", "::1", "[::1]", "0.0.0.0"):
        forwarded_proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
        scheme = forwarded_proto or request.url.scheme or "http"
        return host_only, port, f"{scheme}://{host_header}"
    lan_base_url = f"http://{lan_ip}:{port}"
    return lan_ip, port, lan_base_url


def validate_folder_id(folder_id: str) -> str:
    if not FOLDER_ID_PATTERN.fullmatch(folder_id):
        raise HTTPException(status_code=400, detail="Invalid folder ID.")
    return folder_id


def sanitize_folder_name(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name.strip())
    cleaned = cleaned.strip(". ")
    return cleaned or "SharedFolder"


def sanitize_relative_path(raw_path: str) -> Path:
    normalized = raw_path.replace("\\", "/").lstrip("/")
    if not normalized or "\x00" in normalized:
        raise HTTPException(status_code=400, detail="Invalid file path.")
    parts = [part for part in normalized.split("/") if part]
    if not parts:
        raise HTTPException(status_code=400, detail="Empty file path.")
    safe_parts: list[str] = []
    for part in parts:
        if part in (".", "..") or ":" in part or "\x00" in part:
            raise HTTPException(status_code=400, detail="Unsafe path segment.")
        safe_parts.append(part)
    return Path(*safe_parts)


def resolve_within_folder(folder_root: Path, rel_path: Path) -> Path:
    root_resolved = folder_root.resolve()
    target_resolved = (root_resolved / rel_path).resolve()
    if target_resolved != root_resolved and not target_resolved.is_relative_to(root_resolved):
        raise HTTPException(status_code=400, detail="Path escapes folder boundary.")
    return target_resolved


def encode_rel_path(rel_path: str) -> str:
    return "/".join(quote(part, safe="") for part in rel_path.split("/"))


def iter_file_range(file_path: Path, start: int, end: int) -> Iterator[bytes]:
    remaining = end - start + 1
    with file_path.open("rb") as handle:
        handle.seek(start)
        while remaining > 0:
            read_size = min(CHUNK_SIZE, remaining)
            chunk = handle.read(read_size)
            if not chunk:
                break
            remaining -= len(chunk)
            yield chunk


def build_manifest_data(folder: dict, folder_root: Path, base_url: str) -> dict:
    files: list[dict] = []
    dirs: list[str] = []
    root_resolved = folder_root.resolve()

    if root_resolved.exists():
        for current_root, dir_names, file_names in os.walk(root_resolved):
            dir_names.sort(key=str.lower)
            file_names.sort(key=str.lower)
            current_path = Path(current_root)
            for d_name in dir_names:
                d_rel = (current_path / d_name).relative_to(root_resolved).as_posix()
                dirs.append(d_rel)
            for f_name in file_names:
                f_full = current_path / f_name
                f_rel = f_full.relative_to(root_resolved).as_posix()
                f_size = f_full.stat().st_size
                encoded = encode_rel_path(f_rel)
                rel_url = f"/files/{folder['id']}/{encoded}"
                files.append(
                    {
                        "path": f_rel,
                        "size": f_size,
                        "url": rel_url,
                        "full_url": f"{base_url}{rel_url}",
                    }
                )

    return {
        "folder_id": folder["id"],
        "folder_name": folder["name"],
        "base_url": base_url,
        "file_count": len(files),
        "total_size": sum(item["size"] for item in files),
        "dirs": dirs,
        "files": files,
    }


def parse_byte_range(range_header: str | None, file_size: int) -> tuple[int, int] | None:
    """Parse single HTTP byte-range header into inclusive `(start, end)` bounds."""
    if not range_header or not range_header.startswith("bytes="):
        return None
    range_spec = range_header.removeprefix("bytes=").strip()
    if "," in range_spec or "-" not in range_spec:
        return None
    start_str, end_str = range_spec.split("-", 1)
    try:
        if start_str == "":
            suffix_len = int(end_str)
            start = max(0, file_size - suffix_len)
            end = file_size - 1
        else:
            start = int(start_str)
            end = int(end_str) if end_str else file_size - 1
    except ValueError:
        raise HTTPException(status_code=416, detail="Invalid range header.")

    if file_size == 0 or start < 0 or end >= file_size or start > end:
        raise HTTPException(
            status_code=416,
            detail="Requested range not satisfiable.",
            headers={"Content-Range": f"bytes */{file_size}"},
        )
    return start, end


def build_streaming_download(
    file_name: str,
    file_size: int,
    range_header: str | None,
    stream_factory,
) -> Response:
    """Build a full or 206 partial StreamingResponse for both local files and Vercel Blobs."""
    content_type, _ = mimetypes.guess_type(file_name)
    media_type = content_type or "application/octet-stream"
    disposition = build_download_disposition(file_name)

    parsed = parse_byte_range(range_header, file_size)
    if parsed is not None:
        start, end = parsed
        headers = {
            "Content-Range": f"bytes {start}-{end}/{file_size}",
            "Accept-Ranges": "bytes",
            "Content-Length": str(end - start + 1),
            "Content-Disposition": disposition,
            "Cache-Control": "no-store",
        }
        return StreamingResponse(
            stream_factory(start, end),
            status_code=206,
            media_type=media_type,
            headers=headers,
        )

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(file_size),
        "Content-Disposition": disposition,
        "Cache-Control": "no-store",
    }
    if file_size == 0:
        return Response(content=b"", media_type=media_type, headers=headers)

    return StreamingResponse(
        stream_factory(0, file_size - 1),
        media_type=media_type,
        headers=headers,
    )


def resolve_upload_rel_paths(files: list[UploadFile], paths: list[str]) -> list[Path]:
    """Sanitize uploaded file relative paths."""
    resolved: list[Path] = []
    for idx, upload in enumerate(files):
        raw_rel = paths[idx] if idx < len(paths) and paths[idx] else (upload.filename or f"file_{idx}")
        resolved.append(sanitize_relative_path(raw_rel))
    return resolved


@app.get("/")
def serve_home():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/folder/{folder_id}")
def serve_folder_page(folder_id: str):
    validate_folder_id(folder_id)
    return FileResponse(STATIC_DIR / "folder.html")


@app.get("/api/info")
def api_info(request: Request):
    lan_ip, port, lan_base_url = get_server_urls(request)
    return {
        "lan_ip": lan_ip,
        "port": port,
        "base_url": lan_base_url,
        "storage_mode": storage_mode(),
    }


@app.get("/api/folders")
async def api_list_folders(request: Request):
    mode = require_storage()
    _, _, lan_base_url = get_server_urls(request)
    rows = await list_folders_meta() if mode == "blob" else list_folders()
    for row in rows:
        row["share_url"] = f"{lan_base_url}/folder/{row['id']}"
    return {"folders": rows, "base_url": lan_base_url}


@app.post("/api/folders/init")
async def api_init_folder(payload: FolderInitRequest, request: Request):
    mode = require_storage()
    folder_id = uuid.uuid4().hex[:12]
    folder_name = sanitize_folder_name(payload.folder_name)
    created_at = datetime.now(timezone.utc).isoformat()
    _, _, lan_base_url = get_server_urls(request)

    if mode == "blob":
        record = {
            "id": folder_id,
            "name": folder_name,
            "file_count": 0,
            "total_size": 0,
            "created_at": created_at,
            "local_path": f"blob://files/{folder_id}",
        }
        await create_folder_meta(record)
        return {**record, "share_url": f"{lan_base_url}/folder/{folder_id}"}

    folder_dir = STORAGE_DIR / folder_id
    folder_dir.mkdir(parents=True, exist_ok=True)
    create_folder_record(
        folder_id=folder_id,
        name=folder_name,
        file_count=0,
        total_size=0,
        created_at=created_at,
        local_path=str(folder_dir),
    )
    return {
        "id": folder_id,
        "name": folder_name,
        "file_count": 0,
        "total_size": 0,
        "created_at": created_at,
        "local_path": str(folder_dir),
        "share_url": f"{lan_base_url}/folder/{folder_id}",
    }


async def save_uploaded_batch(
    folder_id: str,
    files: list[UploadFile],
    paths: list[str],
) -> tuple[int, int, dict | None]:
    mode = require_storage()
    rel_paths = resolve_upload_rel_paths(files, paths)

    if mode == "blob":
        return await upload_folder_batch(folder_id, files, [p.as_posix() for p in rel_paths])

    folder = get_folder(folder_id)
    if not folder:
        raise HTTPException(status_code=404, detail="Folder not found.")

    folder_root = Path(folder["local_path"])
    folder_root.mkdir(parents=True, exist_ok=True)

    saved_count = 0
    saved_bytes = 0

    for upload, rel_path in zip(files, rel_paths):
        target_path = resolve_within_folder(folder_root, rel_path)
        target_path.parent.mkdir(parents=True, exist_ok=True)

        file_bytes = 0
        with target_path.open("wb") as out_file:
            while True:
                chunk = await upload.read(CHUNK_SIZE)
                if not chunk:
                    break
                out_file.write(chunk)
                file_bytes += len(chunk)
        await upload.close()

        saved_count += 1
        saved_bytes += file_bytes

    increment_folder_stats(folder_id, saved_count, saved_bytes)
    return saved_count, saved_bytes, get_folder(folder_id)


@app.post("/api/folders/{folder_id}/files")
async def api_upload_folder_files(
    folder_id: str,
    files: list[UploadFile] = File(...),
    paths: list[str] = Form(default=[]),
):
    validate_folder_id(folder_id)
    saved_count, saved_bytes, folder = await save_uploaded_batch(folder_id, files, paths)
    return {
        "folder_id": folder_id,
        "batch_files": saved_count,
        "batch_bytes": saved_bytes,
        "folder": folder,
    }


@app.post("/api/upload")
async def api_single_upload(
    request: Request,
    files: list[UploadFile] = File(...),
    paths: list[str] = Form(default=[]),
    folder_name: str = Form(default=""),
):
    if not files:
        raise HTTPException(status_code=400, detail="No files provided.")

    inferred_name = folder_name.strip()
    if not inferred_name:
        first_raw = paths[0] if paths else (files[0].filename or "SharedFolder")
        first_norm = first_raw.replace("\\", "/").lstrip("/")
        inferred_name = first_norm.split("/")[0] if "/" in first_norm else "SharedFolder"

    init_result = await api_init_folder(FolderInitRequest(folder_name=inferred_name), request)
    folder_id = init_result["id"]
    _, _, folder = await save_uploaded_batch(folder_id, files, paths)
    _, _, lan_base_url = get_server_urls(request)
    if folder:
        folder["share_url"] = f"{lan_base_url}/folder/{folder_id}"
    return {"folder": folder}


async def _load_folder_or_404(folder_id: str) -> tuple[str, dict]:
    mode = require_storage()
    folder = await get_folder_meta(folder_id) if mode == "blob" else get_folder(folder_id)
    if not folder:
        raise HTTPException(status_code=404, detail="Folder not found.")
    return mode, folder


@app.get("/api/folders/{folder_id}")
async def api_get_folder(folder_id: str, request: Request):
    validate_folder_id(folder_id)
    _, folder = await _load_folder_or_404(folder_id)
    _, _, lan_base_url = get_server_urls(request)
    folder["share_url"] = f"{lan_base_url}/folder/{folder_id}"
    folder["base_url"] = lan_base_url
    return folder


@app.get("/api/folders/{folder_id}/browse")
async def api_browse_folder(folder_id: str, path: str = ""):
    validate_folder_id(folder_id)
    mode, folder = await _load_folder_or_404(folder_id)

    clean_subpath = ""
    if path.strip():
        rel_sub = sanitize_relative_path(path)
        clean_subpath = rel_sub.as_posix()

    if mode == "blob":
        directories, files = await browse_folder_blobs(folder_id, clean_subpath, encode_rel_path)
        return {
            "folder": folder,
            "current_path": clean_subpath,
            "directories": directories,
            "files": files,
        }

    folder_root = Path(folder["local_path"])
    if not folder_root.exists():
        raise HTTPException(status_code=404, detail="Folder directory missing on disk.")

    target_dir = resolve_within_folder(folder_root, Path(clean_subpath)) if clean_subpath else folder_root.resolve()
    if not target_dir.exists() or not target_dir.is_dir():
        raise HTTPException(status_code=404, detail="Subfolder not found.")

    directories: list[dict] = []
    files: list[dict] = []

    for entry in target_dir.iterdir():
        rel_entry = f"{clean_subpath}/{entry.name}" if clean_subpath else entry.name
        if entry.is_dir():
            directories.append({"name": entry.name, "path": rel_entry})
        elif entry.is_file():
            files.append(
                {
                    "name": entry.name,
                    "path": rel_entry,
                    "size": entry.stat().st_size,
                    "download_url": f"/files/{folder_id}/{encode_rel_path(rel_entry)}",
                }
            )

    directories.sort(key=lambda item: item["name"].lower())
    files.sort(key=lambda item: item["name"].lower())

    return {
        "folder": folder,
        "current_path": clean_subpath,
        "directories": directories,
        "files": files,
    }


@app.get("/api/folders/{folder_id}/manifest")
async def api_folder_manifest(folder_id: str, request: Request, download: int = 0):
    validate_folder_id(folder_id)
    mode, folder = await _load_folder_or_404(folder_id)
    _, _, lan_base_url = get_server_urls(request)

    if mode == "blob":
        manifest = await build_blob_manifest(folder, lan_base_url, encode_rel_path)
    else:
        manifest = build_manifest_data(folder, Path(folder["local_path"]), lan_base_url)

    if download == 1:
        safe_name = sanitize_folder_name(folder["name"])
        content = json.dumps(manifest, indent=2)
        return Response(
            content=content,
            media_type="application/json",
            headers={
                "Content-Disposition": f'attachment; filename="{safe_name}-manifest.json"',
                "Cache-Control": "no-store",
            },
        )
    return JSONResponse(manifest)


@app.get("/api/folders/{folder_id}/mirror-script")
async def api_mirror_script(folder_id: str, request: Request, format: str = "ps1"):
    validate_folder_id(folder_id)
    _, folder = await _load_folder_or_404(folder_id)

    _, _, lan_base_url = get_server_urls(request)
    manifest_url = f"{lan_base_url}/api/folders/{folder_id}/manifest"
    safe_name = sanitize_folder_name(folder["name"]).replace("'", "_")
    ps_safe_name = safe_name.replace("'", "''")

    if format == "ps1":
        script = (
            f"$BaseUrl = '{lan_base_url}'\n"
            f"$ManifestUrl = '{manifest_url}'\n"
            f"$TargetRoot = Join-Path (Get-Location).Path '{ps_safe_name}'\n"
            "$ErrorActionPreference = 'Stop'\n"
            "Write-Host ('Fetching manifest from ' + $ManifestUrl)\n"
            "$manifest = Invoke-RestMethod -Uri $ManifestUrl -Method Get\n"
            "New-Item -ItemType Directory -Path $TargetRoot -Force | Out-Null\n"
            "foreach ($dir in $manifest.dirs) {\n"
            "    $dirPath = Join-Path $TargetRoot ($dir -replace '/', '\\')\n"
            "    New-Item -ItemType Directory -Path $dirPath -Force | Out-Null\n"
            "}\n"
            "$total = $manifest.files.Count\n"
            "$index = 0\n"
            "Add-Type -AssemblyName System.Net.Http\n"
            "$client = [System.Net.Http.HttpClient]::new()\n"
            "$client.Timeout = [System.Threading.Timeout]::InfiniteTimeSpan\n"
            "try {\n"
            "    foreach ($file in $manifest.files) {\n"
            "        $index++\n"
            "        $destPath = Join-Path $TargetRoot ($file.path -replace '/', '\\')\n"
            "        $destDir = Split-Path -Path $destPath -Parent\n"
            "        if (-not (Test-Path $destDir)) {\n"
            "            New-Item -ItemType Directory -Path $destDir -Force | Out-Null\n"
            "        }\n"
            "        $fileUrl = $BaseUrl + $file.url\n"
            "        Write-Host ('[{0}/{1}] Downloading {2}' -f $index, $total, $file.path)\n"
            "        $response = $client.GetAsync($fileUrl, [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).GetAwaiter().GetResult()\n"
            "        $response.EnsureSuccessStatusCode() | Out-Null\n"
            "        $inStream = $response.Content.ReadAsStreamAsync().GetAwaiter().GetResult()\n"
            "        $outStream = [System.IO.File]::Create($destPath)\n"
            "        try {\n"
            "            $inStream.CopyTo($outStream, 1048576)\n"
            "        } finally {\n"
            "            $outStream.Dispose()\n"
            "            $inStream.Dispose()\n"
            "            $response.Dispose()\n"
            "        }\n"
            "    }\n"
            "} finally {\n"
            "    $client.Dispose()\n"
            "}\n"
            "Write-Host ('Completed. Folder saved to: ' + $TargetRoot)\n"
        )
        return Response(
            content=script,
            media_type="text/plain; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="mirror-{safe_name}.ps1"',
                "Cache-Control": "no-store",
            },
        )

    if format == "bat":
        ps_inline = (
            f"$ErrorActionPreference='Stop';"
            f"$u='{manifest_url}';$b='{lan_base_url}';$r=Join-Path (Get-Location).Path '{ps_safe_name}';"
            "$m=Invoke-RestMethod -Uri $u -Method Get;"
            "New-Item -ItemType Directory -Path $r -Force|Out-Null;"
            "foreach($d in $m.dirs){New-Item -ItemType Directory -Path (Join-Path $r ($d -replace '/','\\')) -Force|Out-Null};"
            "Add-Type -AssemblyName System.Net.Http;$c=[System.Net.Http.HttpClient]::new();"
            "$c.Timeout=[System.Threading.Timeout]::InfiniteTimeSpan;$i=0;$t=$m.files.Count;"
            "foreach($f in $m.files){$i++;$p=Join-Path $r ($f.path -replace '/','\\');"
            "$pd=Split-Path $p -Parent;if(!(Test-Path $pd)){New-Item -ItemType Directory -Path $pd -Force|Out-Null};"
            "Write-Host ('[{0}/{1}] {2}' -f $i,$t,$f.path);"
            "$resp=$c.GetAsync(($b + $f.url),[System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).GetAwaiter().GetResult();"
            "$resp.EnsureSuccessStatusCode()|Out-Null;"
            "$in=$resp.Content.ReadAsStreamAsync().GetAwaiter().GetResult();"
            "$out=[System.IO.File]::Create($p);$in.CopyTo($out,1048576);$out.Dispose();$in.Dispose();$resp.Dispose()};"
            "$c.Dispose();Write-Host ('Done: ' + $r)"
        )
        bat_content = (
            "@echo off\r\n"
            "cd /d \"%~dp0\"\r\n"
            f'powershell -NoProfile -ExecutionPolicy Bypass -Command "{ps_inline}"\r\n'
            "pause\r\n"
        )
        return Response(
            content=bat_content,
            media_type="text/plain; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="mirror-{safe_name}.bat"',
                "Cache-Control": "no-store",
            },
        )

    if format == "py":
        py_script = (
            "import json\n"
            "import urllib.request\n"
            "from pathlib import Path\n\n"
            f'BASE_URL = "{lan_base_url}"\n'
            f'MANIFEST_URL = "{manifest_url}"\n'
            f'TARGET_ROOT = Path.cwd() / "{safe_name}"\n'
            "CHUNK_SIZE = 1024 * 1024\n\n"
            "def main():\n"
            "    with urllib.request.urlopen(MANIFEST_URL) as resp:\n"
            "        manifest = json.loads(resp.read().decode('utf-8'))\n"
            "    TARGET_ROOT.mkdir(parents=True, exist_ok=True)\n"
            "    for rel_dir in manifest.get('dirs', []):\n"
            "        (TARGET_ROOT / Path(rel_dir)).mkdir(parents=True, exist_ok=True)\n"
            "    files = manifest.get('files', [])\n"
            "    total = len(files)\n"
            "    for idx, item in enumerate(files, start=1):\n"
            "        dest = TARGET_ROOT / Path(item['path'])\n"
            "        dest.parent.mkdir(parents=True, exist_ok=True)\n"
            "        url = BASE_URL + item['url']\n"
            "        print(f'[{idx}/{total}] {item[\"path\"]}')\n"
            "        with urllib.request.urlopen(url) as r, dest.open('wb') as out:\n"
            "            while True:\n"
            "                chunk = r.read(CHUNK_SIZE)\n"
            "                if not chunk:\n"
            "                    break\n"
            "                out.write(chunk)\n"
            "    print(f'Completed. Folder saved to: {TARGET_ROOT}')\n\n"
            "if __name__ == '__main__':\n"
            "    main()\n"
        )
        return Response(
            content=py_script,
            media_type="text/x-python; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="mirror-{safe_name}.py"',
                "Cache-Control": "no-store",
            },
        )

    raise HTTPException(status_code=400, detail="Unsupported script format. Use ps1, bat, or py.")


@app.get("/files/{folder_id}/{file_path:path}")
async def download_file(folder_id: str, file_path: str, request: Request):
    validate_folder_id(folder_id)
    mode, folder = await _load_folder_or_404(folder_id)
    rel_path = sanitize_relative_path(file_path)
    range_header = request.headers.get("range")

    if mode == "blob":
        blob_path, head_meta = await head_folder_file_blob(folder_id, rel_path.as_posix())
        file_size = int(getattr(head_meta, "size", 0) or 0)
        return build_streaming_download(
            rel_path.name,
            file_size,
            range_header,
            lambda start, end: iter_blob_range(blob_path, start, end),
        )

    folder_root = Path(folder["local_path"])
    target_file = resolve_within_folder(folder_root, rel_path)
    if not target_file.exists() or not target_file.is_file():
        raise HTTPException(status_code=404, detail="File not found.")

    file_size = target_file.stat().st_size
    return build_streaming_download(
        target_file.name,
        file_size,
        range_header,
        lambda start, end: iter_file_range(target_file, start, end),
    )


@app.delete("/api/folders/{folder_id}")
async def api_delete_folder(folder_id: str):
    validate_folder_id(folder_id)
    mode, folder = await _load_folder_or_404(folder_id)

    if mode == "blob":
        await delete_folder_blobs(folder_id)
        return {"deleted": True, "folder_id": folder_id}

    folder_root = Path(folder["local_path"])
    if folder_root.exists():
        shutil.rmtree(folder_root)

    delete_folder_record(folder_id)
    return {"deleted": True, "folder_id": folder_id}
