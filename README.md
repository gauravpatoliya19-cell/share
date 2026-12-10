# Local Folder Share

An offline-first local folder storage and direct folder transfer web application built with **Python (FastAPI)**, **SQLite**, **Vercel Blob** (optional cloud deployment), and plain **HTML5 + Vanilla JavaScript**.

Live App: https://gp-gp.vercel.app/

## Key Features

- **Permanent Storage (No Timers or Expiry):** Uploaded folders stay stored permanently on disk (`storage/folders/<folder_id>/` with metadata in `storage/metadata.db`) or in Vercel Blob until manually deleted.
- **No ZIP Compression:** Preserves exact folder and subfolder hierarchies directly without creating `.zip` archives.
- **Direct Folder & File Downloads:**
  - Browse every subfolder directly in the UI with breadcrumb navigation.
  - Download individual files via chunked `StreamingResponse` (1 MiB chunks) with HTTP `Range` support.
  - Download all files directly in the browser, save into a chosen folder via File System Access API (`Save to Folder...` on HTTPS/localhost), or mirror the full folder structure using generated `.bat`, `.ps1`, `.py` scripts or `.json` manifest.
- **Offline LAN & Cloud Ready:**
  - Runs completely offline over local LAN on `0.0.0.0:8000` with automatic local IPv4 detection.
  - Automatically switches to Vercel Blob storage when `BLOB_READ_WRITE_TOKEN` is configured.

## Project Structure

- `main.py` — FastAPI application, streaming file downloads, mirror script generator, and local/blob routing
- `database.py` — SQLite metadata management (`storage/metadata.db`)
- `blob_storage.py` — Vercel Blob storage adapter for cloud deployments
- `static/index.html` — Home UI for folder upload (`webkitdirectory`), LAN URL copy, folder actions, and deletion
- `static/folder.html` — Folder browser UI for navigating subfolders, downloading files, and mirroring folders
- `requirements.txt` — Python dependencies
- `vercel.json` — Vercel serverless function configuration

## Local Setup (Windows / Offline LAN)

1. Install dependencies:
   ```powershell
   pip install -r requirements.txt
   ```

2. Start the server on `0.0.0.0:8000`:
   ```powershell
   python -m uvicorn main:app --host 0.0.0.0 --port 8000
   ```

3. Open the displayed Local Network URL (e.g. `http://<your-lan-ip>:8000`) from this PC or any device on the same network.

## Vercel Deployment

1. Connect a Vercel Blob store in your Vercel project **Storage** tab so `BLOB_READ_WRITE_TOKEN` is set.
2. Deploy the repository to Vercel (`vercel.json` configures `main.py` with `maxDuration: 60`).
3. Note: Individual file uploads through Vercel serverless functions are subject to Vercel's request payload limit (4 MB per batch/file in the UI).

## API Endpoints

- `GET /api/info` — Server LAN IP, port, base URL, and active `storage_mode` (`local` or `blob`)
- `GET /api/folders` — List stored folders
- `POST /api/folders/init` — Initialize a new folder record
- `POST /api/folders/{folder_id}/files` — Upload a batch of files with relative paths
- `GET /api/folders/{folder_id}/browse?path=...` — Browse directories and files in a subfolder
- `GET /api/folders/{folder_id}/manifest` — JSON manifest of all directories and files
- `GET /api/folders/{folder_id}/mirror-script?format=bat|ps1|py` — Download folder mirror script
- `GET /files/{folder_id}/{file_path}` — Stream individual file download with `Range` support
- `DELETE /api/folders/{folder_id}` — Permanently delete a folder and its contents
