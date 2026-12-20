#!/usr/bin/env python3
"""Sync a local backup folder with a Telegram channel using Telethon."""
import argparse
import asyncio
import hashlib
import logging
import math
import os
import re
import sqlite3
import tempfile
import time
import uuid
from datetime import datetime
from pathlib import Path

from telethon import TelegramClient
from telethon.errors import FloodWaitError

BASE = Path(__file__).resolve().parent
CONF = BASE / ".env"
STATE_DIR = BASE / "state"
DB_PATH = STATE_DIR / "backup.sqlite3"
SESSION_PATH = STATE_DIR / "telethon"
CHUNKS_DIR = STATE_DIR / "chunks"
MAX_PART_LIMIT = 1_900_000_000
MARKER_RE = re.compile(r"\[TBK1:([0-9a-f]{24}):([0-9]+):([0-9]+)\]")
FILE_LINE_RE = re.compile(r"^Файл: ([0-9]+) байт \| SHA-256: ([0-9a-f]{64})$")
PART_SIZE_RE = re.compile(r"размер части: ([0-9]+) байт$")
PROGRESS_MARKER = "[TBK1:PROGRESS]"
LOG = logging.getLogger("telegram_backup")


def load_config():
    cfg = {}
    if CONF.exists():
        for raw in CONF.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                cfg[key.strip()] = value.strip().strip('"').strip("'")
    allowed = {
        "TELEGRAM_API_ID", "TELEGRAM_API_HASH", "CHANNEL_ID", "SOURCE_DIR",
        "PART_SIZE_BYTES", "ALLOW_ANYTIME", "NIGHT_START", "NIGHT_END",
        "CHECK_INTERVAL_SECONDS",
    }
    cfg.update({k: v for k, v in os.environ.items() if k in allowed})
    for key in ("TELEGRAM_API_ID", "TELEGRAM_API_HASH", "CHANNEL_ID", "SOURCE_DIR"):
        if not cfg.get(key):
            raise SystemExit(f"Missing {key} in {CONF}")
    return cfg


CFG = load_config()
API_ID = int(CFG["TELEGRAM_API_ID"])
API_HASH = CFG["TELEGRAM_API_HASH"]
CHANNEL = int(CFG["CHANNEL_ID"]) if CFG["CHANNEL_ID"].lstrip("-").isdigit() else CFG["CHANNEL_ID"]
SOURCE = Path(CFG["SOURCE_DIR"]).expanduser()
PART_SIZE = int(CFG.get("PART_SIZE_BYTES", "1800000000"))
ALLOW_ANYTIME = CFG.get("ALLOW_ANYTIME", "0").lower() in ("1", "true", "yes")
NIGHT_START = CFG.get("NIGHT_START", "00:00")
NIGHT_END = CFG.get("NIGHT_END", "06:00")
CHECK_INTERVAL = max(60, int(CFG.get("CHECK_INTERVAL_SECONDS", "3600")))

if PART_SIZE < 1 or PART_SIZE > MAX_PART_LIMIT:
    raise SystemExit(f"PART_SIZE_BYTES must be between 1 and {MAX_PART_LIMIT}")
if not SOURCE.is_dir():
    raise SystemExit(f"Source directory not found: {SOURCE}")


def database():
    STATE_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    CHUNKS_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(STATE_DIR, 0o700)
    db = sqlite3.connect(DB_PATH)
    os.chmod(DB_PATH, 0o600)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS source_files (
            relative_path TEXT PRIMARY KEY,
            size INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            ctime_ns INTEGER NOT NULL,
            inode INTEGER NOT NULL,
            sha256 TEXT,
            file_id TEXT,
            part_size INTEGER,
            parts INTEGER,
            needs_hash INTEGER NOT NULL DEFAULT 0,
            seen_run TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS source_dirs (
            relative_path TEXT PRIMARY KEY,
            seen_run TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS channel_parts (
            message_id INTEGER PRIMARY KEY,
            file_id TEXT NOT NULL,
            relative_path TEXT NOT NULL,
            original_size INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            part_no INTEGER NOT NULL,
            total_parts INTEGER NOT NULL,
            part_size INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS channel_by_file ON channel_parts(file_id, part_no);
        CREATE INDEX IF NOT EXISTS channel_by_path_size
            ON channel_parts(relative_path, original_size, file_id);
    """)
    db.commit()
    return db


def iter_source_files():
    """Walk in stable order while keeping only one directory listing in memory."""
    for root, dirs, names in os.walk(SOURCE):
        dirs.sort(key=str.casefold)
        names.sort(key=str.casefold)
        root_path = Path(root)
        for name in names:
            path = root_path / name
            try:
                if path.is_file():
                    yield path
            except OSError:
                LOG.exception("Cannot inspect source path: %s", path)


async def refresh_source_catalog(db, report=None):
    run_id = uuid.uuid4().hex
    count = 0
    total_bytes = 0
    db.execute("BEGIN IMMEDIATE")
    try:
        db.execute("INSERT OR REPLACE INTO source_dirs(relative_path,seen_run) VALUES('',?)", (run_id,))
        for path in iter_source_files():
            if count and count % 10000 == 0:
                LOG.info("Indexed %d source files so far", count)
                if report:
                    await report(f"Индексирую SOURCE_DIR: {count} файлов")
            try:
                stat = path.stat()
            except OSError:
                LOG.exception("Cannot stat source file: %s", path)
                continue
            relative = path.relative_to(SOURCE).as_posix()
            old = db.execute(
                "SELECT size,mtime_ns,ctime_ns,inode,needs_hash FROM source_files WHERE relative_path=?",
                (relative,),
            ).fetchone()
            stat_key = (stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_ino)
            if old is None:
                db.execute("""INSERT INTO source_files(
                    relative_path,size,mtime_ns,ctime_ns,inode,sha256,file_id,part_size,parts,needs_hash,seen_run
                    ) VALUES(?,?,?,?,?,NULL,NULL,NULL,NULL,0,?)""", (relative, *stat_key, run_id))
            else:
                old_key = tuple(old[:4])
                changed = old_key != stat_key
                if changed:
                    db.execute("""UPDATE source_files SET size=?,mtime_ns=?,ctime_ns=?,inode=?,
                        sha256=NULL,file_id=NULL,part_size=NULL,parts=NULL,needs_hash=1,seen_run=?
                        WHERE relative_path=?""", (*stat_key, run_id, relative))
                else:
                    db.execute("UPDATE source_files SET seen_run=? WHERE relative_path=?", (run_id, relative))
            count += 1
            total_bytes += stat.st_size
            parent = Path(relative).parent
            while str(parent) not in (".", ""):
                db.execute("INSERT OR REPLACE INTO source_dirs(relative_path,seen_run) VALUES(?,?)",
                           (parent.as_posix(), run_id))
                parent = parent.parent
        db.execute("DELETE FROM source_files WHERE seen_run<>?", (run_id,))
        db.execute("DELETE FROM source_dirs WHERE seen_run<>?", (run_id,))
        db.commit()
    except Exception:
        db.rollback()
        raise
    LOG.info("Source catalog ready: %d files, %d bytes", count, total_bytes)
    return count, total_bytes


async def refresh_channel_catalog(client, entity, db, report=None):
    """Replace the on-disk channel index using message text/captions only."""
    progress = None
    count = 0
    processed = 0
    db.execute("BEGIN IMMEDIATE")
    try:
        db.execute("DELETE FROM channel_parts")
        async def scan():
            nonlocal progress, count, processed
            async for message in client.iter_messages(entity):
                processed += 1
                if processed % 10000 == 0:
                    LOG.info("Read %d channel messages", processed)
                    if report:
                        await report(f"Читаю историю канала: {processed} сообщений")
                text = message.raw_text or ""
                if PROGRESS_MARKER in text and progress is None:
                    progress = message
                marker = MARKER_RE.search(text)
                if not marker:
                    continue
                lines = text.splitlines()
                if len(lines) < 3:
                    continue
                file_line = FILE_LINE_RE.match(lines[1].strip())
                part_size_match = PART_SIZE_RE.search(lines[2].strip())
                if not file_line or not part_size_match:
                    continue
                file_id, part_no_text, total_text = marker.groups()
                part_no, total_parts = int(part_no_text), int(total_text)
                original_size = int(file_line.group(1))
                sha256 = file_line.group(2)
                part_size = int(part_size_match.group(1))
                if total_parts < 1 or part_no < 1 or part_no > total_parts:
                    continue
                db.execute("""INSERT OR REPLACE INTO channel_parts(
                    message_id,file_id,relative_path,original_size,sha256,part_no,total_parts,part_size
                    ) VALUES(?,?,?,?,?,?,?,?)""",
                    (message.id, file_id, lines[0].strip(), original_size, sha256,
                     part_no, total_parts, part_size))
                count += 1
                if count % 10000 == 0:
                    LOG.info("Indexed %d channel messages so far", count)
        await scan()
        db.commit()
    except Exception:
        db.rollback()
        raise
    LOG.info("Channel catalog refreshed: %d file-part messages", count)
    return progress


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def compute_file_id(relative, size, digest):
    raw = f"{relative}\0{size}\0{digest}\0{PART_SIZE}"
    return hashlib.sha256(raw.encode("utf-8", "surrogateescape")).hexdigest()[:24]


def expected_parts(size):
    return max(1, math.ceil(size / PART_SIZE))


def get_channel_parts(db, file_id):
    rows = db.execute(
        "SELECT part_no,total_parts FROM channel_parts WHERE file_id=? ORDER BY part_no",
        (file_id,),
    ).fetchall()
    if not rows:
        return set(), None
    total = rows[0][1]
    return {row[0] - 1 for row in rows if row[1] == total}, total


def complete_channel_match(db, relative, size):
    groups = db.execute("""SELECT file_id,sha256,total_parts,COUNT(DISTINCT part_no),MAX(message_id)
        FROM channel_parts WHERE relative_path=? AND original_size=?
        GROUP BY file_id,sha256,total_parts ORDER BY MAX(message_id) DESC""", (relative, size))
    for file_id, digest, total, found, _ in groups:
        if found == total:
            return file_id, digest, total
    return None


def store_identity(db, relative, digest, file_id, part_count):
    db.execute("""UPDATE source_files SET sha256=?,file_id=?,part_size=?,parts=?,needs_hash=0
        WHERE relative_path=?""", (digest, file_id, PART_SIZE, part_count, relative))


def hash_and_store(db, path, relative, size):
    before = path.stat()
    digest = sha256_file(path)
    after = path.stat()
    if (before.st_size, before.st_mtime_ns, before.st_ctime_ns, before.st_ino) != (
        after.st_size, after.st_mtime_ns, after.st_ctime_ns, after.st_ino
    ) or after.st_size != size:
        LOG.warning("File changed while hashing; will retry next cycle: %s", relative)
        return None
    file_id = compute_file_id(relative, size, digest)
    parts = expected_parts(size)
    store_identity(db, relative, digest, file_id, parts)
    return digest, file_id, parts


async def prepare_identities(db, report=None):
    """Resolve existing files from captions; hash only changed/new/missing files later."""
    cursor = db.execute("""SELECT relative_path,size,mtime_ns,ctime_ns,inode,sha256,file_id,
        part_size,parts,needs_hash FROM source_files ORDER BY relative_path""")
    processed = 0
    for row in cursor:
        processed += 1
        if processed % 10000 == 0 and report:
            await report(f"Сверяю локальные файлы: {processed} обработано")
        relative, size, _, _, _, digest, file_id, part_size, parts, needs_hash = row
        if needs_hash:
            if report:
                await report(f"Хеширую изменившийся файл: {relative}")
            path = SOURCE / relative
            identity = hash_and_store(db, path, relative, size)
            if identity is None:
                continue
        elif file_id and digest and part_size == PART_SIZE:
            continue
        else:
            match = complete_channel_match(db, relative, size)
            if match:
                channel_id, channel_hash, channel_parts_count = match
                store_identity(db, relative, channel_hash, channel_id, channel_parts_count)
    db.commit()


def initial_progress(db):
    done_files = 0
    done_bytes = 0
    cursor = db.execute("SELECT relative_path,size,file_id,parts FROM source_files ORDER BY relative_path")
    for relative, size, file_id, parts in cursor:
        if file_id:
            found, total = get_channel_parts(db, file_id)
            if total is not None and len(found) == total:
                done_files += 1
                done_bytes += size
    return done_files, done_bytes


def progress_text(total_files, total_bytes, done_files, done_bytes, checked_at, status):
    status = status[:300]
    remaining_files = max(0, total_files - done_files)
    remaining_bytes = max(0, total_bytes - done_bytes)
    return ("☁️ AWS backup\n"
            f"Файлы: {done_files}/{total_files} загружено, {remaining_files} осталось\n"
            f"Данные: {done_bytes / 1e9:.2f}/{total_bytes / 1e9:.2f} GB; "
            f"осталось {remaining_bytes / 1e9:.2f} GB\n"
            f"Последняя проверка: {checked_at}\n"
            f"Сейчас: {status}\n{PROGRESS_MARKER}")


async def update_progress(client, entity, progress, total_files, total_bytes,
                          done_files, done_bytes, checked_at, status):
    text = progress_text(total_files, total_bytes, done_files, done_bytes, checked_at, status)
    if progress is None:
        progress = await client.send_message(entity, text, link_preview=False)
        try:
            await client.pin_message(entity, progress, notify=False)
        except Exception:
            LOG.exception("Could not pin progress; check channel admin permissions")
        return progress
    await client.edit_message(entity, progress, text, link_preview=False)
    return progress


async def ensure_progress(client, entity, db, checked_at):
    row = db.execute("SELECT value FROM metadata WHERE key='progress_message_id'").fetchone()
    if row:
        try:
            message = await client.get_messages(entity, ids=int(row[0]))
        except Exception:
            message = None
        if message is not None:
            await update_progress(client, entity, message, 0, 0, 0, 0,
                                  checked_at, "Подготовка сверки")
            return message
    progress = await update_progress(client, entity, None, 0, 0, 0, 0,
                                     checked_at, "Подготовка сверки")
    db.execute("INSERT OR REPLACE INTO metadata(key,value) VALUES('progress_message_id',?)",
               (str(progress.id),))
    db.commit()
    return progress


def create_part(path, offset, length, filename):
    fd, temp_name = tempfile.mkstemp(prefix="upload-", suffix="-" + filename, dir=CHUNKS_DIR)
    try:
        with os.fdopen(fd, "wb") as out, path.open("rb") as src:
            src.seek(offset)
            remaining = length
            while remaining:
                block = src.read(min(8 * 1024 * 1024, remaining))
                if not block:
                    raise IOError(f"Unexpected EOF while reading {path}")
                out.write(block)
                remaining -= len(block)
        return Path(temp_name)
    except Exception:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
        raise


def part_caption(relative, size, digest, file_id, index, parts, part_bytes):
    path_text = relative
    fixed = (f"\nФайл: {size} байт | SHA-256: {digest}\n"
             f"Часть: {index + 1}/{parts} | размер части: {part_bytes} байт\n"
             f"[TBK1:{file_id}:{index + 1}:{parts}]")
    max_path = max(1, 1024 - len(fixed))
    if len(path_text) > max_path:
        path_text = "…" + path_text[-max(1, max_path - 1):]
    return path_text + fixed


def upload_bar(current, total, width=20):
    total = max(int(total or 0), 1)
    ratio = max(0.0, min(1.0, float(current) / total))
    filled = int(width * ratio)
    return f"{'█' * filled}{'░' * (width - filled)} {ratio * 100:.0f}%"


async def send_part(client, entity, path, relative, size, digest, file_id, index, parts,
                    progress_report=None):
    while True:
        if not in_window():
            raise RuntimeError("Backup window ended")
        part_bytes = min(PART_SIZE, max(0, size - index * PART_SIZE))
        label = f"{path.name}.part{index + 1:04d}-of-{parts:04d}"
        temp_path = create_part(path, index * PART_SIZE, part_bytes, path.name)
        state = {"current": 0, "total": part_bytes}
        finished = asyncio.Event()
        progress_task = None

        def on_upload_progress(current, total):
            state["current"] = current
            state["total"] = total or part_bytes

        async def publish_upload_progress():
            while True:
                try:
                    await asyncio.wait_for(finished.wait(), timeout=10)
                    return
                except asyncio.TimeoutError:
                    if progress_report:
                        status = (f"Загружаю {relative} — часть {index + 1}/{parts}: "
                                  f"{upload_bar(state['current'], state['total'])}")
                        try:
                            await progress_report(status)
                        except Exception:
                            LOG.exception("Could not update upload progress message")

        try:
            if progress_report:
                progress_task = asyncio.create_task(publish_upload_progress())
            message = await client.send_file(
                entity, str(temp_path),
                caption=part_caption(relative, size, digest, file_id, index, parts, part_bytes),
                force_document=True, file_name=label,
                progress_callback=on_upload_progress,
            )
            await asyncio.sleep(1)
            return message
        except FloodWaitError as exc:
            LOG.warning("Telegram flood wait: sleeping %s seconds", exc.seconds)
            await asyncio.sleep(exc.seconds + 1)
        finally:
            finished.set()
            if progress_task:
                await progress_task
            try:
                temp_path.unlink()
            except FileNotFoundError:
                pass


def record_uploaded_part(db, message, relative, size, digest, file_id, index, parts, part_size):
    db.execute("""INSERT OR REPLACE INTO channel_parts(
        message_id,file_id,relative_path,original_size,sha256,part_no,total_parts,part_size
        ) VALUES(?,?,?,?,?,?,?,?)""",
        (message.id, file_id, relative, size, digest, index + 1, parts, part_size))
    db.commit()


def in_window():
    if ALLOW_ANYTIME:
        return True
    now = datetime.now().time()
    start = datetime.strptime(NIGHT_START, "%H:%M").time()
    end = datetime.strptime(NIGHT_END, "%H:%M").time()
    return start <= now < end if start < end else (now >= start or now < end)


async def reconcile(client, entity, db):
    checked_at = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    old_totals = db.execute("SELECT COUNT(*),COALESCE(SUM(size),0) FROM source_files").fetchone()
    old_done_files, old_done_bytes = initial_progress(db)
    stats = {"total_files": old_totals[0], "total_bytes": old_totals[1],
             "done_files": old_done_files, "done_bytes": old_done_bytes}
    progress = await ensure_progress(client, entity, db, checked_at)

    async def report(status):
        nonlocal progress
        progress = await update_progress(
            client, entity, progress, stats["total_files"], stats["total_bytes"],
            stats["done_files"], stats["done_bytes"], checked_at, status,
        )

    await report("Читаю историю канала")
    scanned_progress = await refresh_channel_catalog(client, entity, db, report)
    if scanned_progress is not None and scanned_progress.id != progress.id:
        progress = scanned_progress
        db.execute("INSERT OR REPLACE INTO metadata(key,value) VALUES('progress_message_id',?)",
                   (str(progress.id),))
        db.commit()

    await report("Строю каталог SOURCE_DIR")
    stats["total_files"], stats["total_bytes"] = await refresh_source_catalog(db, report)
    await report("Сверяю локальные файлы с каталогом канала")
    await prepare_identities(db, report)
    stats["done_files"], stats["done_bytes"] = initial_progress(db)
    await report("Каталоги сверены; проверяю недостающие части")

    cursor = db.execute("""SELECT relative_path,size,sha256,file_id,part_size,parts,needs_hash
        FROM source_files ORDER BY relative_path""")
    uploaded_files = 0
    for row in cursor:
        relative, size, digest, file_id, cached_part_size, parts, needs_hash = row
        if not in_window():
            await report("Ночное окно завершилось; продолжу в следующий цикл")
            LOG.info("Outside backup window %s-%s; pausing upload", NIGHT_START, NIGHT_END)
            break
        path = SOURCE / relative
        if not path.is_file():
            continue
        if needs_hash or not digest or not file_id or cached_part_size != PART_SIZE:
            await report(f"Хеширую файл: {relative}")
            identity = hash_and_store(db, path, relative, size)
            if identity is None:
                continue
            digest, file_id, parts = identity
        else:
            parts = expected_parts(size)
        found, remote_parts = get_channel_parts(db, file_id)
        if remote_parts is not None:
            found = {i for i in found if i < parts}
        missing = [i for i in range(parts) if i not in found]
        if not missing:
            db.commit()
            continue
        for index in missing:
            await report(f"Загружаю {relative} — часть {index + 1}/{parts}")
            LOG.info("Uploading %s part %d/%d", relative, index + 1, parts)
            message = await send_part(client, entity, path, relative, size,
                                      digest, file_id, index, parts, report)
            record_uploaded_part(db, message, relative, size, digest, file_id,
                                 index, parts, min(PART_SIZE, max(0, size - index * PART_SIZE)))
            found.add(index)
        if len(found) == parts:
            stats["done_files"] += 1
            stats["done_bytes"] += size
            uploaded_files += 1
            progress = await update_progress(
                client, entity, progress, stats["total_files"], stats["total_bytes"],
                stats["done_files"], stats["done_bytes"], checked_at,
                f"Загрузил файл: {relative}",
            )
            LOG.info("Uploaded and indexed %s", relative)
    if uploaded_files == 0:
        await report("Сверка завершена; новых файлов для отправки нет")
    else:
        await report(f"Сверка завершена; загружено файлов: {uploaded_files}")
    LOG.info("Sync cycle complete")


async def connect(interactive=False):
    SESSION_PATH.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(SESSION_PATH.parent, 0o700)
    client = TelegramClient(str(SESSION_PATH), API_ID, API_HASH,
                            request_retries=5, connection_retries=5,
                            auto_reconnect=True, flood_sleep_threshold=60)
    client.parse_mode = None
    await client.connect()
    if not await client.is_user_authorized():
        if not interactive:
            await client.disconnect()
            raise RuntimeError("Telethon session is not authorized; run 'python upload.py login' in a terminal first")
        await client.start()
    return client


async def run_login():
    client = await connect(interactive=True)
    try:
        entity = await client.get_entity(CHANNEL)
        me = await client.get_me()
        LOG.info("Authorized as %s; channel resolved: %s",
                 getattr(me, "username", None) or me.id,
                 getattr(entity, "title", None) or CHANNEL)
    finally:
        await client.disconnect()


async def run_service(once=False):
    client = await connect()
    try:
        entity = await client.get_entity(CHANNEL)
        db = database()
        try:
            while True:
                try:
                    if in_window():
                        await reconcile(client, entity, db)
                    else:
                        LOG.info("Outside backup window %s-%s", NIGHT_START, NIGHT_END)
                except Exception:
                    LOG.exception("Backup sync failed; will retry")
                    if once:
                        raise
                if once:
                    return
                await asyncio.sleep(CHECK_INTERVAL)
        finally:
            db.close()
    finally:
        await client.disconnect()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs="?", choices=("login", "run", "check"), default="run")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.command == "login":
        asyncio.run(run_login())
    else:
        asyncio.run(run_service(once=args.command == "check"))


if __name__ == "__main__":
    main()
