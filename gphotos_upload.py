#!/usr/bin/env python3
"""Phase 2 — upload locally-staged photos to Google Photos, recreating albums."""
from __future__ import annotations

import argparse
import json
import random
import sqlite3
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import piexif
import requests
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from tqdm import tqdm

from db import open_db


SCOPES = [
    "https://www.googleapis.com/auth/photoslibrary.appendonly",
    "https://www.googleapis.com/auth/photoslibrary.readonly.appcreateddata",
]
API_BASE = "https://photoslibrary.googleapis.com/v1"
ADD_TO_ALBUM_BATCH = 50  # API max

_creds_lock = threading.Lock()


def authenticate(credentials_file: Path, token_file: Path) -> Credentials:
    creds: Credentials | None = None
    if token_file.exists():
        creds = Credentials.from_authorized_user_file(str(token_file), SCOPES)

    # If the saved token doesn't cover all currently required scopes,
    # force a fresh OAuth flow.
    if creds and creds.scopes and not all(s in creds.scopes for s in SCOPES):
        print("Token scopes outdated (new scope required) — re-authenticating...")
        creds = None

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            try:
                creds.refresh(Request())
            except Exception:
                creds = None
        if not creds or not creds.valid:
            flow = InstalledAppFlow.from_client_secrets_file(str(credentials_file), SCOPES)
            creds = flow.run_local_server(port=0)
        token_file.write_text(creds.to_json())
    return creds


def gp_request(
    method: str,
    url: str,
    creds: Credentials,
    *,
    max_retries: int = 5,
    rate_limit_backoff: float = 30.0,
    server_error_backoff: float = 1.0,
    **kwargs,
) -> requests.Response:
    """Authenticated request with retry on:
      - network errors (1s backoff)
      - 429 (30s backoff, honors Retry-After)
      - 5xx (1s backoff)
      - 401/403 (one-shot token refresh)
    """
    headers = kwargs.pop("headers", {})
    refreshed_once = False

    for attempt in range(max_retries):
        if not creds.valid:
            with _creds_lock:
                if not creds.valid:
                    creds.refresh(Request())
        headers["Authorization"] = f"Bearer {creds.token}"

        try:
            r = requests.request(method, url, headers=headers, **kwargs)
        except requests.RequestException as e:
            wait = server_error_backoff * (2 ** attempt) + random.uniform(0, 1)
            tqdm.write(f"  network error ({e}), retrying in {wait:.1f}s...")
            time.sleep(wait)
            continue

        if r.status_code == 429:
            wait = rate_limit_backoff * (2 ** attempt) + random.uniform(0, 5)
            ra = r.headers.get("Retry-After")
            if ra:
                try:
                    wait = max(wait, float(ra))
                except ValueError:
                    pass
            tqdm.write(f"  429 rate limit, retrying in {wait:.0f}s...")
            time.sleep(wait)
            continue

        if 500 <= r.status_code < 600:
            wait = server_error_backoff * (2 ** attempt) + random.uniform(0, 1)
            tqdm.write(
                f"  HTTP {r.status_code} (transient), retrying in {wait:.1f}s..."
            )
            time.sleep(wait)
            continue

        if r.status_code in (401, 403) and not refreshed_once:
            refreshed_once = True
            try:
                with _creds_lock:
                    creds.refresh(Request())
                continue
            except Exception:
                return r

        return r
    return r


def _ensure_exif_date(data: bytes, file_path: Path, fallback_date: str | None) -> bytes:
    """If `data` is JPEG/TIFF with no EXIF DateTimeOriginal, inject the Flickr
    `date_taken` (format "YYYY-MM-DD HH:MM:SS"). Returns possibly-modified bytes.
    No-op if EXIF already has a date, if the file isn't JPEG/TIFF, or if no
    fallback date is available. Failures are silently swallowed (we'd rather
    upload as-is than lose a photo)."""
    if not fallback_date:
        return data
    suffix = file_path.suffix.lower()
    if suffix not in (".jpg", ".jpeg", ".tif", ".tiff"):
        return data

    try:
        exif_dict = piexif.load(data)
    except Exception:
        return data

    exif_ifd = exif_dict.setdefault("Exif", {})
    if piexif.ExifIFD.DateTimeOriginal in exif_ifd:
        return data  # EXIF already has the canonical date — keep it

    try:
        # Flickr "YYYY-MM-DD HH:MM:SS" -> EXIF "YYYY:MM:DD HH:MM:SS"
        dt_obj = datetime.strptime(fallback_date, "%Y-%m-%d %H:%M:%S")
    except (ValueError, TypeError):
        return data

    exif_str = dt_obj.strftime("%Y:%m:%d %H:%M:%S").encode("ascii")
    exif_ifd[piexif.ExifIFD.DateTimeOriginal] = exif_str
    exif_ifd[piexif.ExifIFD.DateTimeDigitized] = exif_str
    exif_dict.setdefault("0th", {})[piexif.ImageIFD.DateTime] = exif_str

    try:
        new_exif_bytes = piexif.dump(exif_dict)
        return piexif.insert(new_exif_bytes, data)
    except Exception:
        return data


def upload_bytes(
    creds: Credentials, file_path: Path, fallback_date: str | None = None
) -> str:
    with open(file_path, "rb") as f:
        data = f.read()
    data = _ensure_exif_date(data, file_path, fallback_date)
    headers = {
        "Content-Type": "application/octet-stream",
        "X-Goog-Upload-Content-Type": "application/octet-stream",
        "X-Goog-Upload-Protocol": "raw",
        "X-Goog-Upload-File-Name": file_path.name,
    }
    r = gp_request("POST", f"{API_BASE}/uploads", creds, headers=headers, data=data, timeout=300)
    r.raise_for_status()
    return r.text


def create_media_items_batch(
    creds: Credentials,
    items: list[dict],
    album_id: str | None,
) -> list[dict]:
    """Call mediaItems:batchCreate with up to 50 items in one request.

    Each `items` entry is `{"description", "fileName", "uploadToken"}`.
    Per Google's docs this endpoint must NOT be parallelized for the same user —
    callers should serialize and sleep between calls.
    """
    new_items = [
        {
            "description": it.get("description") or "",
            "simpleMediaItem": {
                "fileName": it["fileName"],
                "uploadToken": it["uploadToken"],
            },
        }
        for it in items
    ]
    body: dict = {"newMediaItems": new_items}
    if album_id:
        body["albumId"] = album_id
    r = gp_request(
        "POST", f"{API_BASE}/mediaItems:batchCreate", creds, json=body, timeout=120
    )
    if r.status_code == 400:
        # Bubble up with body so caller can decide whether to retry one-by-one.
        raise requests.HTTPError(
            f"400 Bad Request: {r.text[:500]}", response=r
        )
    r.raise_for_status()
    return r.json().get("newMediaItemResults", [])


def create_album(creds: Credentials, title: str) -> str:
    r = gp_request(
        "POST", f"{API_BASE}/albums", creds, json={"album": {"title": title}}, timeout=30
    )
    r.raise_for_status()
    return r.json()["id"]


def add_to_album(creds: Credentials, album_id: str, media_item_ids: list[str]) -> None:
    r = gp_request(
        "POST",
        f"{API_BASE}/albums/{album_id}:batchAddMediaItems",
        creds,
        json={"mediaItemIds": media_item_ids},
        timeout=60,
    )
    r.raise_for_status()


def _upload_token_task(
    row: dict, creds: Credentials
) -> tuple[dict, str | None, str | None]:
    """Worker: upload bytes only. Injects EXIF DateTimeOriginal from Flickr
    `date_taken` if the file lacks it. Returns (row, upload_token, error_info)."""
    path = Path(row["local_path"])
    if not path.exists():
        return (row, None, f"missing file: {path}")
    try:
        token = upload_bytes(creds, path, fallback_date=row.get("date_taken"))
        return (row, token, None)
    except Exception as e:
        return (row, None, f"upload_bytes failed: {e}")


def _chunked(seq: list, n: int):
    for i in range(0, len(seq), n):
        yield seq[i : i + n]


def upload_photos(conn, creds, args, db_path: Path) -> None:
    """Two-phase upload pipeline:

      1. Parallel `POST /uploads` (workers) to get upload tokens.
      2. Serial `mediaItems:batchCreate` (50 items per call), grouped by album,
         with throttle between calls — Google requires this endpoint to be
         serialized per user.

    Photos are processed in chunks of 50 and ORDER BY album so consecutive
    chunks tend to land in the same Google Photos album, minimizing the number
    of batchCreate calls.
    """
    rows = conn.execute(
        """
        SELECT
            p.id, p.description, p.local_path, p.date_taken,
            (SELECT MIN(album_id)
             FROM album_photos
             WHERE photo_id = p.id) AS primary_album_id,
            (SELECT a.gphotos_album_id
             FROM album_photos ap
             JOIN albums a ON a.id = ap.album_id
             WHERE ap.photo_id = p.id
             ORDER BY ap.album_id ASC
             LIMIT 1) AS primary_gp_album
        FROM photos p
        WHERE p.uploaded_at IS NULL AND p.local_path IS NOT NULL
        ORDER BY primary_gp_album NULLS LAST, p.id
        """
    ).fetchall()

    if not rows:
        print("No photos pending upload.")
        return

    if args.limit:
        rows = rows[: args.limit]

    payloads = [dict(r) for r in rows]
    print(
        f"Uploading {len(payloads)} photos: {args.workers} parallel byte uploads, "
        f"serial batchCreate (50/batch, {args.batch_throttle}s between calls)..."
    )

    success = 0
    with tqdm(total=len(payloads), unit="photo", desc="Uploading") as pbar:
        for chunk in _chunked(payloads, 50):
            # --- Phase A: parallel byte uploads ---
            uploaded: list[tuple[dict, str]] = []
            with ThreadPoolExecutor(max_workers=args.workers) as ex:
                futures = [ex.submit(_upload_token_task, r, creds) for r in chunk]
                for fut in as_completed(futures):
                    row, token, err = fut.result()
                    if err:
                        tqdm.write(f"  [upload] {row['id']}: {err}")
                        pbar.update(1)
                    elif token:
                        uploaded.append((row, token))

            # --- Phase B: group by primary album, serial batchCreate ---
            by_album: dict[str | None, list[tuple[dict, str]]] = defaultdict(list)
            for row, token in uploaded:
                by_album[row["primary_gp_album"]].append((row, token))

            for gp_album_id, group in by_album.items():
                # batchCreate hard cap is 50; chunk_size already enforces this
                # but we re-chunk defensively.
                for sub in _chunked(group, 50):
                    items = [
                        {
                            "description": r["description"],
                            "fileName": Path(r["local_path"]).name,
                            "uploadToken": tk,
                        }
                        for r, tk in sub
                    ]
                    try:
                        results = create_media_items_batch(
                            creds, items, album_id=gp_album_id
                        )
                    except requests.HTTPError as e:
                        code = e.response.status_code if e.response is not None else None
                        if code == 400 and len(sub) > 1:
                            # One bad item is poisoning the batch — retry individually
                            # so we save the good ones and only lose the offender(s).
                            tqdm.write(
                                f"  batchCreate 400 on batch of {len(sub)} — "
                                f"retrying one-by-one to isolate bad item(s)"
                            )
                            results = []
                            for single_item, (single_row, _) in zip(items, sub):
                                try:
                                    single_results = create_media_items_batch(
                                        creds, [single_item], album_id=gp_album_id
                                    )
                                    results.extend(single_results)
                                    time.sleep(args.batch_throttle)
                                except Exception as se:
                                    tqdm.write(
                                        f"    [bad-item] {single_row['id']} "
                                        f"({Path(single_row['local_path']).name}): {se}"
                                    )
                                    results.append({"status": {"message": "ITEM_REJECTED"}})
                        else:
                            tqdm.write(
                                f"  batchCreate failed (album={gp_album_id}, "
                                f"n={len(sub)}): HTTP {code} {e}"
                            )
                            pbar.update(len(sub))
                            time.sleep(args.batch_throttle)
                            continue
                    except Exception as e:
                        tqdm.write(
                            f"  batchCreate failed (album={gp_album_id}, n={len(sub)}): {e}"
                        )
                        pbar.update(len(sub))
                        time.sleep(args.batch_throttle)
                        continue

                    if len(results) != len(sub):
                        tqdm.write(
                            f"  batchCreate length mismatch: got {len(results)} "
                            f"results for {len(sub)} items — items beyond will be retried"
                        )
                    now = datetime.now(timezone.utc).isoformat()
                    wc = sqlite3.connect(db_path, timeout=30)
                    try:
                        for (r, _), result in zip(sub, results):
                            status = result.get("status", {})
                            msg = status.get("message", "") or ""
                            media_id = result.get("mediaItem", {}).get("id")
                            if media_id and msg in ("Success", "OK", ""):
                                wc.execute(
                                    "UPDATE photos SET uploaded_at = ?, "
                                    "gphotos_media_id = ? WHERE id = ?",
                                    (now, media_id, r["id"]),
                                )
                                if r["primary_album_id"] and gp_album_id:
                                    wc.execute(
                                        "UPDATE album_photos SET gp_added_at = ? "
                                        "WHERE album_id = ? AND photo_id = ?",
                                        (now, r["primary_album_id"], r["id"]),
                                    )
                                success += 1
                            else:
                                tqdm.write(f"  [batch] {r['id']}: {status}")
                        wc.commit()
                    finally:
                        wc.close()

                    pbar.update(len(sub))
                    time.sleep(args.batch_throttle)

    print(f"Uploaded {success}/{len(payloads)} photos.")


def list_all_media_items(creds: Credentials):
    """Yield every mediaItem the app can see (i.e. that it has uploaded).
    Paginated, 100 items per page. Bails after 3 consecutive empty pages —
    `mediaItems.list` is known to return empty pages with a nextPageToken
    after the March 2025 API restrictions, which would otherwise loop forever.
    """
    page_token: str | None = None
    page_num = 0
    empty_streak = 0
    while True:
        params: dict = {"pageSize": 100}
        if page_token:
            params["pageToken"] = page_token
        r = gp_request(
            "GET", f"{API_BASE}/mediaItems", creds, params=params, timeout=60
        )
        r.raise_for_status()
        data = r.json()
        page_num += 1
        items = data.get("mediaItems", [])
        if page_num == 1:
            tqdm.write(
                f"  first page: status={r.status_code}, "
                f"keys={list(data.keys())}, items={len(items)}"
            )
        if not items:
            empty_streak += 1
            if empty_streak >= 3:
                tqdm.write(
                    "  list returned 3 consecutive empty pages — "
                    "API quirk, abandoning orphan scan (batchGet result is authoritative)"
                )
                return
        else:
            empty_streak = 0
        for item in items:
            yield item
        page_token = data.get("nextPageToken")
        if not page_token:
            break


def batch_get_media_items(
    creds: Credentials, media_ids: list[str]
) -> dict[str, dict]:
    """Verify-by-ID: returns {media_id: result} where result has 'mediaItem' if
    found, or 'status' on error. Up to 50 IDs per call."""
    out: dict[str, dict] = {}
    for chunk_start in range(0, len(media_ids), 50):
        chunk = media_ids[chunk_start : chunk_start + 50]
        params = [("mediaItemIds", mid) for mid in chunk]
        r = gp_request(
            "GET", f"{API_BASE}/mediaItems:batchGet", creds, params=params, timeout=60
        )
        if r.status_code != 200:
            tqdm.write(f"  batchGet failed: HTTP {r.status_code} {r.text[:200]}")
            continue
        data = r.json()
        for mid, result in zip(chunk, data.get("mediaItemResults", [])):
            out[mid] = result
    return out


def verify(conn, creds) -> None:
    """Two-step verification:

    1. Authoritative — `mediaItems:batchGet` for every gphotos_media_id in the
       DB. Tells us if each upload we recorded still exists on Google. Robust
       to API list-endpoint quirks.
    2. Orphan scan — `mediaItems.list` to enumerate everything the app sees.
       May be empty due to API behaviour even when items exist; treated as
       informational.
    """
    db_rows = conn.execute(
        "SELECT id, title, gphotos_media_id, uploaded_at, local_path FROM photos"
    ).fetchall()
    db_uploaded = {r["gphotos_media_id"] for r in db_rows if r["gphotos_media_id"]}

    # Step 1 — verify each recorded ID exists on Google.
    print(f"Step 1/2: verifying {len(db_uploaded)} recorded media IDs via batchGet...")
    confirmed: set[str] = set()
    missing_on_google: set[str] = set()
    if db_uploaded:
        ids_list = sorted(db_uploaded)
        with tqdm(total=len(ids_list), unit="item", desc="batchGet") as pbar:
            for i in range(0, len(ids_list), 50):
                chunk = ids_list[i : i + 50]
                results = batch_get_media_items(creds, chunk)
                for mid in chunk:
                    res = results.get(mid, {})
                    if res.get("mediaItem"):
                        confirmed.add(mid)
                    else:
                        missing_on_google.add(mid)
                pbar.update(len(chunk))

    # Step 2 — enumerate (best-effort, may be empty per API behaviour).
    print("\nStep 2/2: listing all app-created mediaItems (orphan scan)...")
    google_ids: set[str] = set()
    with tqdm(unit="item", desc="list") as pbar:
        try:
            for item in list_all_media_items(creds):
                google_ids.add(item["id"])
                pbar.update(1)
        except Exception as e:
            tqdm.write(f"  list failed: {e}")
    in_google_not_db = google_ids - db_uploaded

    pending_upload = sum(
        1 for r in db_rows if r["uploaded_at"] is None and r["local_path"]
    )
    not_downloaded = sum(1 for r in db_rows if r["local_path"] is None)

    bar = "=" * 60
    print()
    print(bar)
    print("VERIFICATION REPORT")
    print(bar)
    print(f"  Total photos indexed:           {len(db_rows)}")
    print(f"  Photos not yet downloaded:      {not_downloaded}")
    print(f"  Photos pending upload:          {pending_upload}")
    print(f"  Marked uploaded in DB:          {len(db_uploaded)}")
    print(f"  Confirmed on Google (batchGet): {len(confirmed)}")
    print(f"  Missing on Google (in DB only): {len(missing_on_google)}")
    print(f"  Listed via mediaItems.list:     {len(google_ids)}  (best-effort)")
    print(f"  Orphans (Google but not in DB): {len(in_google_not_db)}")
    print(bar)

    if missing_on_google:
        print(
            "\nIDs marked uploaded in DB but batchGet says they don't exist "
            "(deleted by user, or upload silently lost):"
        )
        sample = list(missing_on_google)[:20]
        for media_id in sample:
            row = conn.execute(
                "SELECT id, title FROM photos WHERE gphotos_media_id = ?",
                (media_id,),
            ).fetchone()
            if row:
                print(
                    f"  flickr_id={row['id']:>15}  "
                    f"title={(row['title'] or '')[:40]:<40}  "
                    f"gphotos_id={media_id[:20]}..."
                )
        if len(missing_on_google) > 20:
            print(f"  ... and {len(missing_on_google) - 20} more")
        print(
            "\nTo re-upload these, clear their uploaded_at:\n"
            "  sqlite3 data/state.db \"UPDATE photos SET uploaded_at=NULL, "
            "gphotos_media_id=NULL WHERE gphotos_media_id IN (...);\""
        )

    if in_google_not_db:
        print("\nOrphans (on Google but not in DB):")
        for mid in list(in_google_not_db)[:20]:
            print(f"  gphotos_id={mid}")
        if len(in_google_not_db) > 20:
            print(f"  ... and {len(in_google_not_db) - 20} more")

    fully_done = (
        not missing_on_google
        and pending_upload == 0
        and not_downloaded == 0
    )
    if fully_done:
        print("\n✓ Migration consistent — every recorded upload is present on Google.")
    else:
        print("\n⚠ See discrepancies above.")


def fan_out_to_other_albums(conn, creds, args) -> None:
    """For photos in multiple Flickr photosets, attach them to the additional
    Google Photos albums they belong to (the primary album was set at upload).

    Batches up to 50 media items per album per request.
    """
    rows = conn.execute(
        """
        SELECT ap.album_id, ap.photo_id, p.gphotos_media_id, a.gphotos_album_id
        FROM album_photos ap
        JOIN photos p ON p.id = ap.photo_id
        JOIN albums a ON a.id = ap.album_id
        WHERE ap.gp_added_at IS NULL
          AND p.gphotos_media_id IS NOT NULL
          AND a.gphotos_album_id IS NOT NULL
        """
    ).fetchall()

    if not rows:
        return

    by_album: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
    for r in rows:
        by_album[r["gphotos_album_id"]].append(
            (r["album_id"], r["photo_id"], r["gphotos_media_id"])
        )

    total_pairs = sum(len(v) for v in by_album.values())
    print(
        f"Adding {total_pairs} extra (photo, album) memberships across "
        f"{len(by_album)} albums..."
    )

    pbar = tqdm(total=total_pairs)
    for gp_album_id, items in by_album.items():
        for i in range(0, len(items), ADD_TO_ALBUM_BATCH):
            chunk = items[i : i + ADD_TO_ALBUM_BATCH]
            media_ids = [c[2] for c in chunk]
            try:
                add_to_album(creds, gp_album_id, media_ids)
                now = datetime.now(timezone.utc).isoformat()
                conn.executemany(
                    """UPDATE album_photos
                       SET gp_added_at = ?
                       WHERE album_id = ? AND photo_id = ?""",
                    [(now, c[0], c[1]) for c in chunk],
                )
                conn.commit()
                pbar.update(len(chunk))
                time.sleep(args.batch_throttle)
            except requests.HTTPError as e:
                code = e.response.status_code if e.response is not None else None
                if code == 400 and len(chunk) > 1:
                    tqdm.write(
                        f"  add-to-album 400 on chunk of {len(chunk)} — "
                        f"retrying one-by-one to skip orphan IDs"
                    )
                    now = datetime.now(timezone.utc).isoformat()
                    for c in chunk:
                        try:
                            add_to_album(creds, gp_album_id, [c[2]])
                            conn.execute(
                                """UPDATE album_photos SET gp_added_at = ?
                                   WHERE album_id = ? AND photo_id = ?""",
                                (now, c[0], c[1]),
                            )
                            conn.commit()
                            time.sleep(args.batch_throttle)
                        except Exception as se:
                            tqdm.write(
                                f"    [skip] photo={c[1]} not added "
                                f"(media_id likely orphan/lost): {se}"
                            )
                    pbar.update(len(chunk))
                else:
                    tqdm.write(
                        f"  HTTP {code} adding to album {gp_album_id}: "
                        f"{(e.response.text[:200] if e.response is not None else e)}"
                    )
            except Exception as e:
                tqdm.write(f"  failed adding chunk to album {gp_album_id}: {e}")
    pbar.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--limit", type=int, help="Stop after N photos (testing)")
    ap.add_argument(
        "--throttle",
        type=float,
        default=0.0,
        help="Per-worker sleep after byte upload (rarely needed; default 0)",
    )
    ap.add_argument(
        "--batch-throttle",
        type=float,
        default=1.5,
        help="Seconds between mediaItems:batchCreate calls (Google requires "
        "serialization; raise if you still hit 429)",
    )
    ap.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Parallel byte-upload workers (default 4)",
    )
    ap.add_argument(
        "--skip-upload", action="store_true", help="Only run the multi-album fan-out step"
    )
    ap.add_argument(
        "--skip-fanout", action="store_true", help="Only upload, skip multi-album step"
    )
    ap.add_argument(
        "--verify-only",
        action="store_true",
        help="Skip everything; cross-check DB vs Google Photos and exit",
    )
    args = ap.parse_args()

    config = json.loads(Path(args.config).read_text())
    data_dir = Path(args.data_dir)
    db_path = data_dir / "state.db"
    conn = open_db(db_path)

    creds_file = Path(config["google_credentials_file"])
    token_file = data_dir / "gphotos_token.json"
    creds = authenticate(creds_file, token_file)

    if args.verify_only:
        verify(conn, creds)
        return

    pending_albums = conn.execute(
        "SELECT id, title FROM albums WHERE gphotos_album_id IS NULL"
    ).fetchall()
    if pending_albums:
        with tqdm(pending_albums, unit="album", desc="Creating albums") as pbar:
            for a in pbar:
                try:
                    gp_id = create_album(creds, a["title"] or f"Album {a['id']}")
                    conn.execute(
                        "UPDATE albums SET gphotos_album_id = ? WHERE id = ?",
                        (gp_id, a["id"]),
                    )
                    conn.commit()
                    time.sleep(args.batch_throttle)
                except Exception as e:
                    tqdm.write(f"  failed to create album '{a['title']}': {e}")

    if not args.skip_upload:
        upload_photos(conn, creds, args, db_path)

    if not args.skip_fanout:
        fan_out_to_other_albums(conn, creds, args)


if __name__ == "__main__":
    main()
