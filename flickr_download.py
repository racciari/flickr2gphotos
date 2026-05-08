#!/usr/bin/env python3
"""Phase 1 — index Flickr photos/albums and download originals locally."""
from __future__ import annotations

import argparse
import json
import random
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import flickrapi
import requests
from tqdm import tqdm

from db import open_db


PHOTO_EXTRAS = "date_taken,description,geo,url_o,original_format"


def authenticate(api_key: str, api_secret: str) -> flickrapi.FlickrAPI:
    flickr = flickrapi.FlickrAPI(api_key, api_secret, format="parsed-json")
    if not flickr.token_valid(perms="read"):
        flickr.get_request_token(oauth_callback="oob")
        url = flickr.auth_url(perms="read")
        print(f"\nOpen this URL in your browser to authorize:\n  {url}\n")
        verifier = input("Paste the verifier code from Flickr: ").strip()
        flickr.get_access_token(verifier)
    return flickr


def list_photosets(flickr, user_id: str) -> list[dict]:
    res = flickr.photosets.getList(user_id=user_id)
    return res["photosets"]["photoset"]


def iter_photoset_photos(flickr, photoset_id: str, user_id: str):
    page = 1
    while True:
        res = flickr.photosets.getPhotos(
            photoset_id=photoset_id,
            user_id=user_id,
            extras=PHOTO_EXTRAS,
            per_page=500,
            page=page,
        )
        photoset = res["photoset"]
        for p in photoset["photo"]:
            yield p
        if page >= int(photoset["pages"]):
            break
        page += 1


def iter_orphan_photos(flickr):
    page = 1
    while True:
        res = flickr.photos.getNotInSet(
            extras=PHOTO_EXTRAS,
            per_page=500,
            page=page,
        )
        photos = res["photos"]
        for p in photos["photo"]:
            yield p
        if page >= int(photos["pages"]):
            break
        page += 1


def _desc(value) -> str:
    if isinstance(value, dict):
        return value.get("_content", "") or ""
    return value or ""


def upsert_album(conn, photoset: dict) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO albums (id, title, description) VALUES (?, ?, ?)",
        (
            photoset["id"],
            _desc(photoset.get("title")),
            _desc(photoset.get("description")),
        ),
    )


def upsert_photo(conn, photo: dict) -> None:
    lat = photo.get("latitude")
    lon = photo.get("longitude")
    try:
        lat = float(lat) if lat not in (None, "", 0, "0") else None
        lon = float(lon) if lon not in (None, "", 0, "0") else None
    except (TypeError, ValueError):
        lat, lon = None, None

    conn.execute(
        """INSERT INTO photos
               (id, title, description, date_taken, latitude, longitude,
                original_url, original_format)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(id) DO UPDATE SET
               title = excluded.title,
               description = excluded.description,
               date_taken = excluded.date_taken,
               latitude = excluded.latitude,
               longitude = excluded.longitude,
               original_url = COALESCE(excluded.original_url, photos.original_url),
               original_format = COALESCE(excluded.original_format, photos.original_format)
        """,
        (
            photo["id"],
            photo.get("title", "") or "",
            _desc(photo.get("description")),
            photo.get("datetaken"),
            lat,
            lon,
            photo.get("url_o"),
            photo.get("originalformat"),
        ),
    )


def link_album_photo(conn, album_id: str, photo_id: str) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO album_photos (album_id, photo_id) VALUES (?, ?)",
        (album_id, photo_id),
    )


def fetch_original_url(flickr, photo_id: str) -> tuple[str | None, str | None]:
    """Fallback when url_o was not in the listing — query sizes directly."""
    try:
        res = flickr.photos.getSizes(photo_id=photo_id)
        sizes = res["sizes"]["size"]
    except Exception:
        return None, None
    for s in sizes:
        if s.get("label") == "Original":
            url = s.get("source")
            ext = url.rsplit(".", 1)[-1] if url else None
            return url, ext
    if sizes:
        url = sizes[-1].get("source")
        ext = url.rsplit(".", 1)[-1] if url else None
        return url, ext
    return None, None


def _download_one_task(
    row: dict,
    flickr,
    flickr_lock: threading.Lock,
    photos_dir: Path,
    db_path: Path,
    base_throttle: float,
) -> tuple[str, str, int]:
    """Worker: ensure a photo's bytes are on disk and the DB row is updated.
    Sleeps `base_throttle + jitter` BEFORE each download to stay under Flickr
    CDN's burst-aware throttle. Returns (status, info, bytes_written)."""
    if base_throttle > 0:
        time.sleep(base_throttle + random.uniform(0, base_throttle / 2))
    photo_id = row["id"]
    url = row["original_url"]
    fmt = row["original_format"]

    if not url:
        with flickr_lock:
            url, fmt = fetch_original_url(flickr, photo_id)
        if url:
            wc = sqlite3.connect(db_path, timeout=30)
            try:
                wc.execute(
                    "UPDATE photos SET original_url = ?, original_format = ? WHERE id = ?",
                    (url, fmt, photo_id),
                )
                wc.commit()
            finally:
                wc.close()

    if not url:
        return ("no_url", photo_id, 0)

    ext = fmt or "jpg"
    path = photos_dir / f"{photo_id}.{ext}"

    if path.exists():
        wc = sqlite3.connect(db_path, timeout=30)
        try:
            wc.execute(
                "UPDATE photos SET local_path = ?, downloaded_at = ? WHERE id = ?",
                (str(path), datetime.now(timezone.utc).isoformat(), photo_id),
            )
            wc.commit()
        finally:
            wc.close()
        return ("already", photo_id, 0)

    try:
        download_photo(url, fmt, path)
        size = path.stat().st_size
        wc = sqlite3.connect(db_path, timeout=30)
        try:
            wc.execute(
                "UPDATE photos SET local_path = ?, downloaded_at = ? WHERE id = ?",
                (str(path), datetime.now(timezone.utc).isoformat(), photo_id),
            )
            wc.commit()
        finally:
            wc.close()
        return ("ok", photo_id, size)
    except Exception as e:
        return ("err", f"{photo_id}: {e}", 0)


def download_photo(
    url: str,
    fmt: str | None,
    dest: Path,
    max_retries: int = 4,
    base_backoff: float = 30.0,
) -> None:
    """Stream to a sibling .tmp file then atomic rename, so partial files never
    appear at the final path. Retries on:
      - network errors (RequestException at GET or during streaming)
      - 429 (exponential backoff + jitter, honors Retry-After)
      - 5xx (exponential backoff + jitter)
    """
    tmp = dest.with_suffix(dest.suffix + ".tmp")

    for attempt in range(max_retries):
        try:
            # (connect_timeout, read_timeout). read_timeout is "max delay between
            # chunks", NOT total time, so 20s only triggers on a complete stall —
            # even a slow-but-flowing stream resets the timer per chunk.
            r = requests.get(url, stream=True, timeout=(10, 20))
        except requests.RequestException as e:
            if attempt == max_retries - 1:
                raise
            wait = base_backoff * (2 ** attempt) + random.uniform(0, 1)
            tqdm.write(f"  network error on {dest.name} ({e}), retrying in {wait:.1f}s...")
            time.sleep(wait)
            continue

        if r.status_code == 429:
            wait = base_backoff * (2 ** attempt) + random.uniform(0, 1)
            ra = r.headers.get("Retry-After")
            if ra:
                try:
                    wait = max(wait, float(ra))
                except ValueError:
                    pass
            tqdm.write(f"  429 on {dest.name}, retrying in {wait:.0f}s...")
            time.sleep(wait)
            continue

        if 500 <= r.status_code < 600:
            wait = base_backoff * (2 ** attempt) + random.uniform(0, 1)
            tqdm.write(
                f"  HTTP {r.status_code} on {dest.name}, retrying in {wait:.1f}s..."
            )
            time.sleep(wait)
            continue

        r.raise_for_status()

        try:
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(chunk_size=64 * 1024):
                    f.write(chunk)
            tmp.replace(dest)
            return
        except requests.RequestException as e:
            tmp.unlink(missing_ok=True)
            if attempt == max_retries - 1:
                raise
            wait = base_backoff * (2 ** attempt) + random.uniform(0, 1)
            tqdm.write(
                f"  download interrupted on {dest.name} ({e}), retrying in {wait:.1f}s..."
            )
            time.sleep(wait)
            continue
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise

    raise RuntimeError(f"max retries exceeded for {url}")


def download_pending(conn, flickr, photos_dir: Path, db_path: Path, args) -> None:
    """Download every photo with local_path IS NULL using a worker pool."""
    rows = conn.execute(
        "SELECT id, original_url, original_format FROM photos WHERE local_path IS NULL"
    ).fetchall()
    if not rows:
        print("Nothing to download.")
        return

    payloads = [dict(r) for r in rows]
    flickr_lock = threading.Lock()
    total_bytes = 0
    start = time.monotonic()

    print(
        f"Downloading {len(payloads)} photos with {args.workers} workers "
        f"({args.throttle}s+jitter per request)..."
    )
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futures = [
            ex.submit(
                _download_one_task,
                p,
                flickr,
                flickr_lock,
                photos_dir,
                db_path,
                args.throttle,
            )
            for p in payloads
        ]
        with tqdm(total=len(futures), unit="photo", desc="Downloading") as pbar:
            for fut in as_completed(futures):
                try:
                    status, info, size = fut.result()
                    if status in ("ok", "already"):
                        total_bytes += size
                        elapsed = time.monotonic() - start
                        if elapsed > 0 and total_bytes > 0:
                            pbar.set_postfix_str(
                                f"{total_bytes / elapsed / 1_048_576:.1f} MB/s"
                            )
                    else:
                        tqdm.write(f"  [{status}] {info}")
                except Exception as e:
                    tqdm.write(f"  unexpected: {e}")
                pbar.update(1)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--limit", type=int, help="Stop after N photos (for testing)")
    ap.add_argument(
        "--metadata-only",
        action="store_true",
        help="Index metadata into SQLite but skip the file download step",
    )
    ap.add_argument(
        "--skip-indexing",
        action="store_true",
        help="Skip the photoset/photo indexing API calls and go straight to "
        "downloading. Use when you know the DB is already up-to-date.",
    )
    ap.add_argument(
        "--workers",
        type=int,
        default=2,
        help="Parallel download workers (default 2; drop to 1 if hitting "
        "persistent 429s from Flickr CDN)",
    )
    ap.add_argument(
        "--throttle",
        type=float,
        default=1.0,
        help="Per-worker sleep + jitter before each download (default 1.0s; "
        "Flickr CDN burst-aware throttle requires this)",
    )
    args = ap.parse_args()

    config = json.loads(Path(args.config).read_text())
    data_dir = Path(args.data_dir)
    photos_dir = data_dir / "photos"
    photos_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "state.db"

    conn = open_db(db_path)
    flickr = authenticate(config["flickr_api_key"], config["flickr_api_secret"])

    me = flickr.test.login()
    user_id = me["user"]["id"]
    print(f"Authenticated as {me['user']['username']['_content']} ({user_id})")

    if args.skip_indexing:
        total_indexed = conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0]
        print(f"Skipping indexing. {total_indexed} photos already in DB.")
        if args.metadata_only:
            return
        download_pending(conn, flickr, photos_dir, db_path, args)
        return

    print("Fetching photosets...")
    photosets = list_photosets(flickr, user_id)
    for ps in photosets:
        upsert_album(conn, ps)
    conn.commit()
    print(f"  {len(photosets)} photosets")

    total_in_sets = sum(int(ps.get("photos", 0)) for ps in photosets)
    if args.limit:
        total_in_sets = min(total_in_sets, args.limit)

    count = 0
    stop = False
    with tqdm(total=total_in_sets, unit="photo", desc="Indexing albums") as pbar:
        for ps in photosets:
            pbar.set_postfix_str(_desc(ps.get("title"))[:40])
            for photo in iter_photoset_photos(flickr, ps["id"], user_id):
                upsert_photo(conn, photo)
                link_album_photo(conn, ps["id"], photo["id"])
                count += 1
                pbar.update(1)
                if args.limit and count >= args.limit:
                    stop = True
                    break
            conn.commit()
            if stop:
                break

    if not stop:
        with tqdm(unit="photo", desc="Indexing orphans") as pbar:
            for photo in iter_orphan_photos(flickr):
                upsert_photo(conn, photo)
                count += 1
                pbar.update(1)
                if args.limit and count >= args.limit:
                    break
        conn.commit()

    total_indexed = conn.execute("SELECT COUNT(*) FROM photos").fetchone()[0]
    print(f"Indexed {total_indexed} unique photos.")

    if args.metadata_only:
        return

    download_pending(conn, flickr, photos_dir, db_path, args)


if __name__ == "__main__":
    main()
