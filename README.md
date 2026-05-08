# flickr2gphotos

Personal one-shot backup/sync tool that downloads your own Flickr library
(photos, photosets, descriptions, dates, geolocation) and re-uploads it to
Google Photos, recreating each photoset as a Google Photos album.

Features:

- **Resumable**: state is kept in SQLite, every step is idempotent. Ctrl+C
  any time, re-run, it picks up where it left off.
- **Throttle-aware**: handles Flickr CDN burst throttling and Google Photos
  per-minute write limits with exponential backoff + jitter, retries on 429,
  5xx, and network errors.
- **Parallelized**: configurable worker pool for byte uploads/downloads.
- **EXIF-aware**: when a JPEG/TIFF lacks `DateTimeOriginal`, the Flickr
  `date_taken` is injected before upload so Google Photos sorts it on the
  correct date.
- **Multi-album**: photos that belong to several Flickr photosets are
  attached to all matching Google albums.
- **Verification**: built-in cross-check between local DB and Google Photos
  state via `mediaItems:batchGet`.

This tool is **append-only** with respect to Google Photos: it can create
albums and upload photos, but it cannot read, modify, or delete anything
that wasn't created by itself. Your existing Google Photos library is never
touched.

---

## Prerequisites

### Flickr Pro account (required)

The Flickr API is **not available for free Flickr accounts**. To create an
API key you need an active **Flickr Pro** subscription. If your account is
free, the API key request flow on
<https://www.flickr.com/services/apps/create/apply/noncommercial/> will
fail.

### Python

Python 3.10 or later. The project uses [uv](https://docs.astral.sh/uv/) for
dependency management.

```sh
# Install uv (macOS / Linux)
curl -LsSf https://astral.sh/uv/install.sh | sh
```

### Disk space

Roughly the size of your full Flickr library in originals — for ~5,000
photos expect 25–40 GB.

---

## Setup

### 1. Clone and install

```sh
git clone https://github.com/<you>/flickr2gphotos.git
cd flickr2gphotos
uv sync
```

This creates `.venv/` and installs all dependencies pinned in `uv.lock`.

### 2. Get a Flickr API key

1. Go to <https://www.flickr.com/services/apps/create/apply/noncommercial/>
   (you must be signed in to a **Flickr Pro** account).
2. Fill in:
   - **Application name**: e.g. `personal-flickr-backup`
   - **Description**: e.g. *"Personal tool to back up my own Flickr library
     to local storage and another personal cloud service. Read-only access
     to my own photos and photosets. Runs locally, single-user."*
   - Tick both checkboxes (rights agreement, API ToS).
3. Submit. You're immediately given an **API Key** and an **API Secret**.

### 3. Get Google Cloud OAuth credentials

You'll create a Google Cloud project, enable the Photos Library API, and
generate an OAuth client.

#### 3a. Create a project

Go to <https://console.cloud.google.com> and create a new project (e.g.
`flickr-migration`). Select it in the top-left project picker.

#### 3b. Enable the Photos Library API

Navigate to **APIs & Services → Library**, search for
`Photos Library API`, click it, then **Enable**.

> ⚠️ Do **not** enable *Google Photos Picker API* — that's a different API
> for letting users pick photos via a widget. We don't need it.

#### 3c. Configure the OAuth consent screen

Navigate to **APIs & Services → OAuth consent screen** (now called
**Google Auth Platform** in newer console UIs).

- **Get started** / **Create**
- **App name**: `flickr-migration` (or any name)
- **User support email**: your Gmail address
- **Audience**: **External** (the *Internal* option is only available if
  your project belongs to a Google Workspace organization)
- **Contact email**: your Gmail address
- Accept the terms and finish

Then go to **Audience → Test users** and add the Gmail address that owns
the Google Photos library you'll back up to. Without this step the OAuth
flow will refuse to grant access ("app not verified").

#### 3d. Add the required scopes (newer console UI only)

If your console shows a **Scopes** page in the consent screen, add:

- `https://www.googleapis.com/auth/photoslibrary.appendonly`
- `https://www.googleapis.com/auth/photoslibrary.readonly.appcreateddata`

(Some older consoles skip this — the script will request these scopes at
OAuth time regardless.)

#### 3e. Create the OAuth client

Navigate to **APIs & Services → Credentials → Create credentials → OAuth
client ID**.

- **Application type**: **Desktop app**
- **Name**: `flickr-migration-cli` (or any name)
- **Create**

A modal pops up with the client ID. Click **Download JSON** and save the
file as `credentials.json` at the root of this repository.

### 4. Create `config.json`

```sh
cp config.example.json config.json
```

Edit `config.json` and fill in your Flickr key/secret:

```json
{
  "flickr_api_key": "...your key...",
  "flickr_api_secret": "...your secret...",
  "google_credentials_file": "credentials.json"
}
```

Both `config.json` and `credentials.json` are gitignored.

---

## Usage

The tool runs in two phases plus an optional verification.

### Phase 1 — Download from Flickr

Indexes your photosets and photos into a local SQLite DB, then downloads
the originals to `data/photos/`.

```sh
uv run flickr_download.py
```

First run opens a Flickr OAuth URL in your terminal; copy/paste the URL
into a browser, authorize the app, and paste the verifier code back into
the terminal. The token is cached in `~/.flickr/oauth-tokens.sqlite` for
all future runs.

Useful flags:

| Flag | Default | Meaning |
|------|---------|---------|
| `--workers N` | 2 | Parallel download workers |
| `--throttle S` | 1.0 | Per-worker sleep before each download (seconds + jitter) |
| `--limit N` | none | Stop after N photos (testing) |
| `--metadata-only` | off | Index metadata only, skip file downloads |
| `--skip-indexing` | off | Skip the API-heavy indexing pass and use what's already in the DB |

If Flickr's CDN starts throttling (HTTP 429), drop to `--workers 1
--throttle 3.0` and try again later. The IP-level throttle can take 30
minutes or more to clear.

### Phase 2 — Upload to Google Photos

Creates one Google Photos album per Flickr photoset, then uploads each
photo and attaches it to its primary album. Photos that belong to multiple
photosets are then fanned out to their additional albums.

```sh
uv run gphotos_upload.py
```

First run opens a browser tab for Google OAuth. You will see an
"unverified app" warning — that's expected since the app is in test mode.
Click **Advanced → Go to flickr-migration**. The token is cached in
`data/gphotos_token.json`.

Useful flags:

| Flag | Default | Meaning |
|------|---------|---------|
| `--workers N` | 4 | Parallel byte-upload workers |
| `--batch-throttle S` | 1.5 | Seconds between `mediaItems:batchCreate` calls |
| `--throttle S` | 0.0 | Per-worker sleep after byte upload |
| `--limit N` | none | Stop after N photos (testing) |
| `--skip-upload` | off | Skip the upload step, only run the multi-album fan-out |
| `--skip-fanout` | off | Skip the multi-album fan-out, only upload |
| `--verify-only` | off | Skip everything, only cross-check DB vs Google Photos |

### Phase 3 — Verification

Cross-checks each `gphotos_media_id` recorded in the DB against Google's
`mediaItems:batchGet` endpoint. Reports any photo marked as uploaded
locally that no longer exists on Google (deleted by user, or upload
silently lost during async processing).

```sh
uv run gphotos_upload.py --verify-only
```

If discrepancies are reported, you can clear the affected rows and re-run
the upload:

```sh
sqlite3 data/state.db "
  UPDATE photos
  SET uploaded_at = NULL, gphotos_media_id = NULL
  WHERE id IN ('flickr_id_1', 'flickr_id_2', ...);
"
uv run gphotos_upload.py
```

### Recommended end-to-end run

```sh
caffeinate -i bash -c "
  uv run flickr_download.py --workers 2 --throttle 1.5 \
  && uv run gphotos_upload.py --workers 4 \
  && uv run gphotos_upload.py --verify-only
"
```

`caffeinate -i` (macOS) keeps the system from sleeping during the run.

---

## Quotas

### Flickr

| Quota | Limit | Notes |
|-------|-------|-------|
| API requests (`api.flickr.com`) | 3,600 / hour / API key | Indexing uses ~200 calls total — never hits this |
| CDN downloads (`live.staticflickr.com`) | Undocumented, burst-aware | This is what triggers 429s; mitigated by per-request throttle and exponential backoff |

### Google Photos Library API

| Quota | Default | Configurable |
|-------|---------|--------------|
| Daily writes | 10,000 / day / project | Yes, via console quota request — usually accepted within 24-48h |
| Daily reads | 10,000 / day / project | Yes |
| Per-minute server-side throttle on `batchCreate` | Undocumented (~30/min) | No — handled with backoff |

The architecture batches up to 50 photos per `batchCreate` call (Google's
hard limit), so 5,800 photos cost ~120 `batchCreate` calls plus 5,800 byte
uploads. The byte-upload endpoint is not subject to the same throttle, so
parallelizing those helps; `batchCreate` must be serial per Google's docs.

---

## How it stays consistent

All state is in `data/state.db` (SQLite, WAL mode):

- `photos`: one row per Flickr photo, with `local_path`, `downloaded_at`,
  `uploaded_at`, `gphotos_media_id`.
- `albums`: one row per Flickr photoset, with `gphotos_album_id`.
- `album_photos`: many-to-many membership, with `gp_added_at` once the
  pair has been pushed to Google.

Each phase only acts on rows where the relevant column is `NULL`, so
re-running is always safe.

Files are downloaded to `<id>.<ext>.tmp` and atomically renamed only on
complete success — partial files never appear at the canonical path.

Google Photos performs content-based deduplication on uploaded bytes, so
even in the rare race window where the script crashes between Google's
`batchCreate` response and our local DB commit, the user sees a single
photo in their library.

---

## Limitations

- **Tags**: Flickr tags are not transferred (Google Photos has no direct
  equivalent). They remain on Flickr.
- **Videos**: support is limited — Flickr stores videos differently and
  the original-resolution URL is not always returned by the standard
  `extras=url_o` listing. Improvements welcome.
- **Photos with no EXIF and no `date_taken` from Flickr**: Google Photos
  will use the upload time. There's no way around this via the API.
- **The 7-day test-mode limit**: while your OAuth app is in test mode,
  refresh tokens expire after 7 days. If your migration takes longer than
  a week (it shouldn't), re-authentication will be required.
- **Existing Google Photos library is never read**: by design (and per
  Google's API restrictions since March 2025). The verification step uses
  `batchGet` on IDs the script itself recorded.

---

## License

Apache License 2.0 — see [LICENSE](LICENSE).
