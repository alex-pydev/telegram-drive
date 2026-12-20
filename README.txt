Telegram channel cloud backup (Telethon)
========================================

The uploader uses a Telegram USER account through Telethon/MTProto. It does not
use BOT_TOKEN, the Telegram Bot API server, Docker, or docker compose.

Required values in /srv/telegram-backup/.env:
  TELEGRAM_API_ID=...       Telegram application API ID
  TELEGRAM_API_HASH=...     Telegram application API hash
  CHANNEL_ID=-100...        Target channel ID (or @username)
  SOURCE_DIR=/path/to/aws-backup

Optional values:
  PART_SIZE_BYTES=1800000000   Each Telegram document part; max 1900000000
  ALLOW_ANYTIME=0              Set to 1 to ignore the night window
  NIGHT_START=00:00
  NIGHT_END=06:00              Server local time
  CHECK_INTERVAL_SECONDS=3600  Delay between full channel/source catalog scans

Initial setup on the server:
  cd /srv/telegram-backup
  sudo apt-get install -y python3-venv
  sudo python3 -m venv .venv
  sudo .venv/bin/pip install -r requirements.txt
  sudo .venv/bin/python upload.py login

The login command asks for the phone number, Telegram login code and, if
configured, the two-step verification password. It creates a private Telethon
session under state/. Run it in a terminal once as root, because systemd needs
to use the same session. Never copy or publish state/telethon.session.

The logged-in account must be able to post in the target channel and must have
permission to pin/edit the progress message.

At startup and once per CHECK_INTERVAL_SECONDS, the program reads channel
message text/captions and refreshes the on-disk channel catalog. It does not
download media. It also walks SOURCE_DIR and saves file paths, sizes and file
metadata to state/backup.sqlite3. Both catalogs are stored in SQLite, not kept
as complete Python lists in memory.

The comparison uses each file's path relative to SOURCE_DIR, original size,
and the channel part markers. Large files have separate Telegram documents
named like name.zip.part0001-of-0003; each caption records the original relative
path, original size, SHA-256, part number and part size. Files are always sent
as documents, including photos, to preserve original bytes.

A SHA-256 is calculated one file at a time when the file is new, its filesystem
metadata changed, or the channel has no matching complete file. Existing file
hashes and channel part records are reused from the local database. A changed
file with the same path and size is detected when its mtime/ctime/inode changes.
If a file is changed while preserving all those metadata values, this scheme
will not detect it until a separate full-hash audit is added or requested.

When a part uploads successfully, its message ID and metadata are immediately
written to the SQLite channel catalog. If the process stops partway through a
large file, the next scan finds the existing parts and uploads only the missing
ones. The pinned progress message shows the current phase and is updated while the
channel/source catalogs are being read, before uploads, and after each file is
complete. During a file upload it shows a 20-character progress bar and updates
about every ten seconds.
Messages for files removed from SOURCE_DIR are left in the channel.

The service runs continuously:
  sudo systemctl daemon-reload
  sudo systemctl enable --now telegram-backup.service
  sudo journalctl -u telegram-backup.service -f

Run one sync cycle manually:
  sudo .venv/bin/python upload.py check
