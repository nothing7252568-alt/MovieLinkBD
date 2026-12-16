# MovieLinkBD — Stremio Addon

A stream-only Stremio addon for **MovieLinkBD** (`movieslinkbd.com`).
It loads streams on its own. It scrapes the site directly, finds the mirror host
that the official MovieLinkBD homepage declares, and resolves playable links on
demand. It does not call any other addon or a hosted base URL.

## Deploy

The addon is one Python file (`addon.py`) with one dependency (`requests`).
It works on Render, BeamUp, Railway, or any Python 3.10+ host.

- Build command: `pip install -r requirements.txt`
- Start command: `python addon.py`
- Health check: `/health`
- Manifest: `/manifest.json`
- Stream route: `/stream/{movie|series}/{imdb_id}.json`

Set `PORT` if your host needs a fixed port (default is `7000`).
No public base URL is stored in the code; links are built from the request's
`Host` header.

### Optional proxy fallback

The addon tries direct connections first. If the mirror host blocks the server
IP, it can retry through the free proxy pool or your own proxy list:

| Env | Purpose |
|---|---|
| `MOVIELINKBD_PROXY` | one HTTP proxy URL |
| `MOVIELINKBD_PROXY_LIST` | comma-separated proxy URLs |
| `MOVIELINKBD_BUDGET` | total resolve time budget in seconds (default `15`) |
| `MOVIELINKBD_TOKENS` | max download tokens resolved in parallel (default `8`) |
| `MOVIELINKBD_CONC` | max parallel requests to the mirror site (default `8`) |

## How it resolves

1. Reads the official MovieLinkBD homepage and uses the mirror host it declares.
2. Searches the mirror for the movie or series title and checks title/year/season.
3. Decodes the site's encrypted download tokens from the title page.
4. Opens each file page and follows FSL, HubCloud, XCloud, One Click, and nested
   server buttons.
5. Verifies a real byte-range response (HTTP 206) before returning a stream card.

Streams are direct CDN URLs. Media bytes do not pass through this server.

## Run locally

```bash
pip install -r requirements.txt
python addon.py
# open http://127.0.0.1:7000/manifest.json
```

Run unit tests:

```bash
python test_movielinkbd.py
```

## Notes

- Series episode selection uses the page's `data-ep` groups and file names.
- Specials (season 0) are not supported.
- Links are short-lived, so stream results are cached for only 5 minutes.
- Title paths are cached in `mlbd_paths.json` so later requests skip search.
