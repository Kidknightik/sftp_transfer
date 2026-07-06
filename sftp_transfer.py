# -*- coding: utf-8 -*-
"""
SFTP -> SFTP parallel transfer.

Each worker owns its own pair of SFTP connections (source + destination).
Directory scanning is parallel, so there is no slow single-threaded "checking" phase.
Already-transferred files (same size on destination) are skipped, so re-runs are cheap.

Two transfer modes:
  stream (default) - file is piped source -> destination through memory, no disk I/O at all
  temp             - file is downloaded to a local temp folder first, then uploaded

Settings live in .env next to this script; any of them can be overridden with CLI flags.
Run  python sftp_transfer.py --help  for the full list.
"""

import os
import stat
import sys
import time
import queue
import shutil
import string
import random
import fnmatch
import logging
import argparse
import threading

import paramiko

# ---------------------------------------------------------------- tunables

WINDOW = 2 ** 26            # 64 MB SSH window - key speed setting for paramiko
MAX_PACKET = 2 ** 22
PREFETCH_LIMIT = 128 * 2 ** 20   # prefetch whole file into RAM only below this size
INMEM_LIMIT = 2 ** 20            # files below 1 MB are moved with a single read/write

log = logging.getLogger("sftp")

# ---------------------------------------------------------------- config

def load_env(path):
    env = {}
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, _, value = line.partition("=")
                    env[key.strip()] = value.strip()
    return env


def parse_args():
    here = os.path.dirname(os.path.abspath(__file__))
    p = argparse.ArgumentParser(
        description="Parallel SFTP -> SFTP transfer (settings from .env, overridable here).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    p.add_argument("--env", default=os.path.join(here, ".env"),
                   help="path to the .env file with credentials")
    p.add_argument("-w", "--workers", type=int, default=None,
                   help="parallel connections (default: WORKERS from .env, or 50)")
    p.add_argument("--mode", choices=("stream", "temp"), default="stream",
                   help="stream = pipe through memory (fastest), temp = via local temp folder")
    p.add_argument("--src-root", default=None, help="override SRC_ROOT from .env")
    p.add_argument("--dst-root", default=None, help="override DST_ROOT from .env")
    p.add_argument("--exclude", action="append", default=[],
                   metavar="GLOB", help="skip files/dirs matching this glob "
                   "(matched against name and relative path; can be repeated)")
    p.add_argument("--overwrite", action="store_true",
                   help="copy everything, ignore same-size files on destination")
    p.add_argument("--dry-run", action="store_true",
                   help="scan and show what would be copied, transfer nothing")
    p.add_argument("--retries", type=int, default=3, help="attempts per file")
    p.add_argument("--debug", action="store_true",
                   help="per-file logging + paramiko internals")
    p.add_argument("-v", "--verbose", action="store_true",
                   help="per-file logging (COPY/SKIP lines)")
    p.add_argument("--log-file", default=None, metavar="FILE",
                   help="also write the log to a file")
    p.add_argument("-q", "--quiet", action="store_true",
                   help="no progress line, only the final summary")
    return p.parse_args()


ARGS = None
SRC = DST = None
SRC_ROOT = DST_ROOT = "/"
TMP_DIR = None
EXCLUDES = []

# ---------------------------------------------------------------- state

tls = threading.local()
work = queue.Queue()
stop = threading.Event()
lock = threading.Lock()
stats = {"files": 0, "bytes": 0, "skipped": 0, "dirs": 0, "would": 0}
failed = []

# ---------------------------------------------------------------- connections

def connect(cfg):
    t = paramiko.Transport((cfg["host"], cfg["port"]))
    t.default_window_size = WINDOW
    t.default_max_packet_size = MAX_PACKET
    # disable rekeying during bulk transfer
    t.packetizer.REKEY_BYTES = 2 ** 40
    t.packetizer.REKEY_PACKETS = 2 ** 40
    t.banner_timeout = 30
    t.connect(username=cfg["user"], password=cfg["password"])
    t.use_compression(False)      # game files barely compress, CPU is better spent elsewhere
    return t, paramiko.SFTPClient.from_transport(t)


def get_conns(reset=False):
    """One (src, dst) connection pair per worker thread, created lazily."""
    if reset:
        for attr in ("src_t", "dst_t"):
            t = getattr(tls, attr, None)
            if t is not None:
                try:
                    t.close()
                except Exception:
                    pass
        tls.src_t = tls.dst_t = tls.src = tls.dst = None
    if getattr(tls, "src", None) is None:
        log.debug("opening connection pair in %s", threading.current_thread().name)
        tls.src_t, tls.src = connect(SRC)
        tls.dst_t, tls.dst = connect(DST)
    return tls.src, tls.dst

# ---------------------------------------------------------------- helpers

def excluded(name, rel):
    for pattern in EXCLUDES:
        if fnmatch.fnmatch(name, pattern) or fnmatch.fnmatch(rel, pattern):
            return True
    return False


def join_root(root, rel):
    return (root.rstrip("/") + "/" + rel) if rel else root


def human(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"

# ---------------------------------------------------------------- tasks

def scan_dir(rel):
    """List one source directory, mirror it on destination, enqueue children."""
    src, dst = get_conns()
    if not ARGS.dry_run:
        try:
            dst.mkdir(join_root(DST_ROOT, rel))
        except IOError:
            pass  # already exists
    for entry in src.listdir_attr(join_root(SRC_ROOT, rel)):
        child = (rel + "/" + entry.filename) if rel else entry.filename
        if excluded(entry.filename, child):
            log.info("EXCL %s", child)
            continue
        if stat.S_ISDIR(entry.st_mode):
            work.put(("dir", child, 0))
        elif stat.S_ISREG(entry.st_mode):
            work.put(("file", child, entry.st_size))
    with lock:
        stats["dirs"] += 1


def stream_copy(src, dst, src_path, dst_path, size):
    """Pipe the file source -> destination through memory, no disk involved."""
    with src.open(src_path, "rb") as fsrc:
        if size <= INMEM_LIMIT:
            data = fsrc.read()
            with dst.open(dst_path, "wb") as fdst:
                fdst.set_pipelined(True)
                fdst.write(data)
        else:
            if size <= PREFETCH_LIMIT:
                fsrc.prefetch(size)
            dst.putfo(fsrc, dst_path, file_size=size, confirm=False)


def temp_copy(src, dst, src_path, dst_path):
    tmp = os.path.join(TMP_DIR, "".join(random.choices(string.ascii_lowercase, k=16)))
    try:
        src.get(src_path, tmp)
        dst.put(tmp, dst_path)
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def copy_file(rel, size):
    src, dst = get_conns()
    src_path = join_root(SRC_ROOT, rel)
    dst_path = join_root(DST_ROOT, rel)

    if not ARGS.overwrite:
        try:
            if dst.stat(dst_path).st_size == size:
                with lock:
                    stats["skipped"] += 1
                log.info("SKIP %s", rel)
                return
        except IOError:
            pass

    if ARGS.dry_run:
        with lock:
            stats["would"] += 1
            stats["bytes"] += size
        log.info("WOULD COPY %s (%s)", rel, human(size))
        return

    started = time.time()
    if ARGS.mode == "stream":
        stream_copy(src, dst, src_path, dst_path, size)
    else:
        temp_copy(src, dst, src_path, dst_path)
    with lock:
        stats["files"] += 1
        stats["bytes"] += size
    log.info("COPY %s (%s, %.1fs)", rel, human(size), time.time() - started)


def worker():
    while not stop.is_set():
        try:
            kind, rel, size = work.get(timeout=1)
        except queue.Empty:
            continue
        try:
            for attempt in range(1, ARGS.retries + 1):
                try:
                    if kind == "dir":
                        scan_dir(rel)
                    else:
                        copy_file(rel, size)
                    break
                except Exception as e:
                    log.warning("attempt %d/%d failed for %s: %r",
                                attempt, ARGS.retries, rel, e)
                    if attempt == ARGS.retries:
                        with lock:
                            failed.append((rel, repr(e)))
                    else:
                        time.sleep(attempt)          # small backoff
                        try:
                            get_conns(reset=True)    # fresh connections after an error
                        except Exception as ce:
                            log.warning("reconnect failed: %r", ce)
        finally:
            work.task_done()

# ---------------------------------------------------------------- main

def setup_logging():
    level = logging.DEBUG if ARGS.debug else \
            logging.INFO if (ARGS.verbose or ARGS.dry_run) else logging.WARNING
    handlers = [logging.StreamHandler()]
    if ARGS.log_file:
        handlers.append(logging.FileHandler(ARGS.log_file, encoding="utf-8"))
    logging.basicConfig(level=level, handlers=handlers,
                        format="%(asctime)s %(levelname).1s %(message)s",
                        datefmt="%H:%M:%S")
    if not ARGS.debug:
        logging.getLogger("paramiko").setLevel(logging.CRITICAL)


def main():
    global ARGS, SRC, DST, SRC_ROOT, DST_ROOT, TMP_DIR, EXCLUDES
    ARGS = parse_args()
    setup_logging()

    env = load_env(ARGS.env)
    missing = [k for k in ("SRC_HOST", "SRC_PORT", "SRC_USER", "SRC_PASSWORD",
                           "DST_HOST", "DST_PORT", "DST_USER", "DST_PASSWORD")
               if k not in env]
    if missing:
        sys.exit(f"Missing keys in {ARGS.env}: {', '.join(missing)} "
                 f"(copy .env.example to .env and fill it in)")

    SRC = {"host": env["SRC_HOST"], "port": int(env["SRC_PORT"]),
           "user": env["SRC_USER"], "password": env["SRC_PASSWORD"]}
    DST = {"host": env["DST_HOST"], "port": int(env["DST_PORT"]),
           "user": env["DST_USER"], "password": env["DST_PASSWORD"]}
    SRC_ROOT = ARGS.src_root or env.get("SRC_ROOT", "/")
    DST_ROOT = ARGS.dst_root or env.get("DST_ROOT", "/")
    workers = ARGS.workers or int(env.get("WORKERS", 50))
    EXCLUDES = [e for e in env.get("EXCLUDE", "").split(",") if e] + ARGS.exclude

    TMP_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_tmp")
    if ARGS.mode == "temp":
        shutil.rmtree(TMP_DIR, ignore_errors=True)
        os.makedirs(TMP_DIR, exist_ok=True)

    print(f"Source     : {SRC['host']}:{SRC['port']}{SRC_ROOT}")
    print(f"Destination: {DST['host']}:{DST['port']}{DST_ROOT}")
    print(f"Workers    : {workers} | mode: {ARGS.mode}"
          f"{' | DRY RUN' if ARGS.dry_run else ''}"
          f"{' | overwrite' if ARGS.overwrite else ''}")
    if EXCLUDES:
        print(f"Excludes   : {', '.join(EXCLUDES)}")
    print("Connecting and scanning (parallel)...\n")

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
    for t in threads:
        t.start()

    work.put(("dir", "", 0))
    started = time.time()

    try:
        while work.unfinished_tasks:
            time.sleep(1)
            if ARGS.quiet or ARGS.verbose or ARGS.debug:
                continue
            el = time.time() - started
            with lock:
                line = (f"dirs {stats['dirs']} | copied {stats['files']}"
                        f" ({human(stats['bytes'])}) | skipped {stats['skipped']}"
                        f" | failed {len(failed)} | {human(stats['bytes'] / el)}/s")
            print("\r" + line + " " * 10, end="", flush=True)
    except KeyboardInterrupt:
        print("\nInterrupted - re-run the script to resume, finished files will be skipped.")
        stop.set()
        sys.exit(1)

    stop.set()
    if ARGS.mode == "temp":
        shutil.rmtree(TMP_DIR, ignore_errors=True)

    el = time.time() - started
    if ARGS.dry_run:
        print(f"\n\nDRY RUN in {el:.0f}s: would copy {stats['would']} files"
              f" ({human(stats['bytes'])}), skipped {stats['skipped']},"
              f" dirs {stats['dirs']}")
    else:
        print(f"\n\nDONE in {el:.0f}s: copied {stats['files']} files"
              f" ({human(stats['bytes'])}), skipped {stats['skipped']},"
              f" dirs {stats['dirs']}, failed {len(failed)},"
              f" avg {human(stats['bytes'] / el)}/s")
    if failed:
        print("\nFailed items (re-run the script to retry them):")
        for rel, err in failed[:30]:
            print(f"  {rel}: {err}")
        sys.exit(2)


if __name__ == "__main__":
    main()
