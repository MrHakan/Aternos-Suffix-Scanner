# Aternos Suffix Scanner

A multi-threaded Python command-line tool that checks which `<name>-<suffix>` Aternos server addresses exist for a given base name, trying every 4-character suffix.

![Python](https://img.shields.io/badge/python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
[![License: GPL-3.0](https://img.shields.io/badge/license-GPL--3.0-blue?style=for-the-badge)](LICENSE)

## What it does

You enter a base name (for example `Engn46`). The scanner then requests
`https://add.aternos.org/<base>-<suffix>` for every suffix from `aaaa` to `9999`
(lowercase letters and digits, 36^4 = 1,679,616 combinations). A `302` redirect
means the server exists: the name and the redirect target are printed and the
name is appended to `found.txt`.

## Features

- Worker threads (count chosen at start-up) fed by a bounded queue of 10,000 items, so memory use stays flat
- One `cloudscraper` session per thread, reused between requests
- Optional proxy list with round-robin rotation; a proxy is dropped after 3 consecutive failures
- Per-thread backoff when the site answers `429 Too Many Requests` (up to 30 s)
- Up to 3 retries with exponential backoff on network errors
- `tqdm` progress bar with the found count and the number of live proxies
- Clean stop with `Ctrl+C`, followed by a summary (checked, found, elapsed time, requests/s, proxy stats)
- `--dry-run` mode that simulates requests without contacting Aternos

## Requirements

- Python 3.10 or newer
- `cloudscraper` and `tqdm` (see `requirements.txt`)

## Quick start

```bash
git clone https://github.com/MrHakan/Aternos-Suffix-Scanner.git
cd Aternos-Suffix-Scanner
pip install -r requirements.txt
python scan.py
```

The script asks for:

1. the base name to scan,
2. whether to continue if `proxies.txt` is missing or empty,
3. the number of threads (the prompt suggests 10-50 without proxies, 100+ with proxies).

To test the threading and queue logic without any real requests:

```bash
python scan.py --dry-run
```

## Proxies (optional)

Create `proxies.txt` next to `scan.py`, one proxy per line. Empty lines and lines
starting with `#` are ignored. Each line is passed to `requests` as both the HTTP
and the HTTPS proxy, so a full URL such as `http://ip:port` is the safest format.

```text
# proxies.txt
http://203.0.113.10:8080
http://203.0.113.11:3128
```

`proxies.txt` and `found.txt` are git-ignored.

## Output

- Console: `[+] FOUND: <name>-<suffix> -> <redirect location>`
- `found.txt`: one found server name per line (appended, never overwritten)

## Use responsibly

A full scan sends well over a million requests to Aternos. Keep the thread count
low, respect Aternos' terms of service and rate limits, and only use the tool for
legitimate lookups.

## License

GPL-3.0. See [LICENSE](LICENSE).
