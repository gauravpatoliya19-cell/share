import asyncio
import json
import mimetypes
import os
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import quote

from fastapi import HTTPException, UploadFile

META_PREFIX = "_meta/"
FILES_PREFIX = "files/"
_UPLOAD_CONCURRENCY = 6
_READ_CONCURRENCY = 10
_DELETE_BATCH_SIZE = 1000

_detected_access: str | None = None


def _get_blob_module():
    """Import vercel.blob lazily so local Python 3.10 setups without vercel still run."""
    from vercel import blob

    return blob


def _get_access() -> str:
    """Return configured or previously detected Blob store access mode."""
    env_access = (os.environ.get("BLOB_ACCESS") or "").strip().lower()
    if env_access in ("public", "private"):
        return env_access
    if _detected_access in ("public", "private"):
        return _detected_access
    return "public"


async def _with_access(operation):
    """Execute an async callable accepting `access`, auto-detecting public vs private stores."""
    global _detected_access
    blob = _get_blob_module()
    access = _get_access()
    try:
        result = await operation(access)
        if not (os.environ.get("BLOB_ACCESS") or "").strip():
            _detected_access = access
        return result
    except blob.BlobError as exc:
        if (os.environ.get("BLOB_ACCESS") or "").strip():
            raise
        err_text = str(exc).lower()
        is_access_mismatch = isinstance(exc, blob.BlobAccessError) or any(
            word in err_text for word in ("private", "public", "access")
        )
        if not is_access_mismatch:
            raise
        alt_access = "private" if access == "public" else "public"
        result = await operation(alt_access)
        _detected_access = alt_access
        return result


def _meta_path(folder_id: str) -> str:
    return f"{META_PREFIX}{folder_id}.json"


def _file_prefix(folder_id: str, subpath: str = "") -> str:
    base = f"{FILES_PREFIX}{folder_id}/"
    if subpath:
        return f"{base}{subpath.strip('/')}/"
    return base


async def create_folder_meta(folder: dict[str, Any]) -> None:
    """Persist folder metadata JSON in Vercel Blob."""
    payload = json.dumps(folder).encode("utf-8")
    path = _meta_path(folder["id"])
    await _with_access(
        lambda access: _get_blob_module().put_blob(
            path,
            payload,
            access=access,
            content_type="application/json",
            add_random_suffix=False,
            allow_overwrite=True,
        )
    )


async def get_folder_meta(folder_id: str) -> dict[str, Any] | None:
    """Load folder metadata JSON from Vercel Blob, returning None if missing."""
    blob = _get_blob_module()
    path = _meta_path(folder_id)
    try:
        res = await _with_access(lambda access: blob.get_blob(path, access=access))
    except blob.BlobNotFoundError:
        return None
    return json.loads(res.body.decode("utf-8"))


async def list_folders_meta() -> list[dict[str, Any]]:
    """List all folders from `_meta/` blobs, sorted newest first."""
    blob = _get_blob_module()
    meta_paths: list[str] = []
    async for item in blob.query_blobs(prefix=META_PREFIX):
        if item.pathname.endswith(".json"):
            meta_paths.append(item.pathname)

    if not meta_paths:
        return []

    sem = asyncio.Semaphore(_READ_CONCURRENCY)

    async def _fetch_one(pathname: str) -> dict[str, Any] | None:
        async with sem:
            try:
                res = await _with_access(lambda access: blob.get_blob(pathname, access=access))
                return json.loads(res.body.decode("utf-8"))
            except blob.BlobNotFoundError:
                return None

    records = await asyncio.gather(*(_fetch_one(p) for p in meta_paths))
    folders = [r for r in records if r is not None]
    folders.sort(key=lambda item: item.get("created_at", ""), reverse=True)
    return folders


async def upload_folder_batch(
    folder_id: str,
    files: list[UploadFile],
    resolved_rel_paths: list[str],
) -> tuple[int, int, dict[str, Any]]:
    """Upload a batch of files to Vercel Blob and update folder metadata totals."""
    folder = await get_folder_meta(folder_id)
    if not folder:
        raise HTTPException(status_code=404, detail="Folder not found.")

    blob = _get_blob_module()
    sem = asyncio.Semaphore(_UPLOAD_CONCURRENCY)
    prefix = _file_prefix(folder_id)

    async def _upload_one(upload: UploadFile, rel_posix: str) -> int:
        try:
            data = await upload.read()
        finally:
            await upload.close()
        content_type, _ = mimetypes.guess_type(rel_posix)
        media_type = content_type or "application/octet-stream"
        blob_path = f"{prefix}{rel_posix}"
        async with sem:
            await _with_access(
                lambda access: blob.put_blob(
                    blob_path,
                    data,
                    access=access,
                    content_type=media_type,
                    add_random_suffix=False,
                    allow_overwrite=True,
                )
            )
        return len(data)

    sizes = await asyncio.gather(
        *(_upload_one(upload, rel_posix) for upload, rel_posix in zip(files, resolved_rel_paths))
    )
    saved_count = len(sizes)
    saved_bytes = sum(sizes)

    folder["file_count"] = int(folder.get("file_count", 0)) + saved_count
    folder["total_size"] = int(folder.get("total_size", 0)) + saved_bytes
    await create_folder_meta(folder)
    return saved_count, saved_bytes, folder


async def browse_folder_blobs(
    folder_id: str,
    clean_subpath: str,
    encode_rel_path_fn,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """List immediate subdirectories and files for a folder path in Vercel Blob."""
    blob = _get_blob_module()
    prefix = _file_prefix(folder_id, clean_subpath)
    directories: list[dict[str, Any]] = []
    files: list[dict[str, Any]] = []

    async for entry in blob.query_blob_entries(prefix=prefix):
        if isinstance(entry, blob.BlobPrefix):
            dir_name = entry.prefix.removeprefix(prefix).rstrip("/")
            if dir_name:
                rel_dir = f"{clean_subpath}/{dir_name}" if clean_subpath else dir_name
                directories.append({"name": dir_name, "path": rel_dir})
        elif isinstance(entry, blob.ListBlob):
            file_name = entry.pathname.removeprefix(prefix)
            if file_name and "/" not in file_name:
                rel_file = f"{clean_subpath}/{file_name}" if clean_subpath else file_name
                files.append(
                    {
                        "name": file_name,
                        "path": rel_file,
                        "size": entry.size,
                        "download_url": f"/files/{folder_id}/{encode_rel_path_fn(rel_file)}",
                    }
                )

    directories.sort(key=lambda item: item["name"].lower())
    files.sort(key=lambda item: item["name"].lower())
    return directories, files


async def build_blob_manifest(
    folder: dict[str, Any],
    base_url: str,
    encode_rel_path_fn,
) -> dict[str, Any]:
    """Build full directory and file manifest for a folder stored in Vercel Blob."""
    blob = _get_blob_module()
    prefix = _file_prefix(folder["id"])
    files: list[dict[str, Any]] = []
    dir_set: set[str] = set()

    async for item in blob.query_blobs(prefix=prefix):
        rel_path = item.pathname.removeprefix(prefix)
        if not rel_path:
            continue
        parts = rel_path.split("/")
        for depth in range(1, len(parts)):
            dir_set.add("/".join(parts[:depth]))
        encoded = encode_rel_path_fn(rel_path)
        rel_url = f"/files/{folder['id']}/{encoded}"
        files.append(
            {
                "path": rel_path,
                "size": item.size,
                "url": rel_url,
                "full_url": f"{base_url}{rel_url}",
            }
        )

    files.sort(key=lambda item: item["path"].lower())
    dirs = sorted(dir_set, key=str.lower)
    return {
        "folder_id": folder["id"],
        "folder_name": folder["name"],
        "base_url": base_url,
        "file_count": len(files),
        "total_size": sum(item["size"] for item in files),
        "dirs": dirs,
        "files": files,
    }


async def head_folder_file_blob(folder_id: str, rel_posix: str):
    """Return blob metadata for a file or raise 404 if absent."""
    blob = _get_blob_module()
    blob_path = f"{_file_prefix(folder_id)}{rel_posix}"
    try:
        return blob_path, await blob.head_blob(blob_path)
    except blob.BlobNotFoundError:
        raise HTTPException(status_code=404, detail="File not found.")


async def iter_blob_range(blob_path: str, start: int, end: int) -> AsyncIterator[bytes]:
    """Stream `[start, end]` inclusive byte range from a Vercel Blob."""
    blob = _get_blob_module()
    access = _get_access()
    offset = 0
    async with blob.stream_blob(blob_path, access=access) as download:
        async for chunk in download:
            chunk_len = len(chunk)
            chunk_start = offset
            chunk_end = offset + chunk_len - 1
            offset += chunk_len

            if chunk_end < start:
                continue
            if chunk_start > end:
                break

            slice_start = max(0, start - chunk_start)
            slice_end = min(chunk_len, end - chunk_start + 1)
            if slice_start < slice_end:
                yield chunk[slice_start:slice_end]


async def delete_folder_blobs(folder_id: str) -> None:
    """Delete all file blobs and metadata blob for a folder."""
    blob = _get_blob_module()
    targets: list[str] = [_meta_path(folder_id)]
    async for item in blob.query_blobs(prefix=_file_prefix(folder_id)):
        targets.append(item.pathname)

    for idx in range(0, len(targets), _DELETE_BATCH_SIZE):
        batch = targets[idx : idx + _DELETE_BATCH_SIZE]
        await blob.delete_blob(batch)


def build_download_disposition(filename: str) -> str:
    """Build RFC 5987 Content-Disposition header for attachment downloads."""
    encoded_name = quote(filename, safe="")
    ascii_fallback = filename.encode("ascii", "ignore").decode("ascii") or "download"
    return f"attachment; filename=\"{ascii_fallback}\"; filename*=UTF-8''{encoded_name}"
