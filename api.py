"""
SIGNALdb — Waveform Ingest + Query API
Supports CAN bus (Ch1=CAN-H, Ch2=CAN-L) and AUX analog streams at 1.5625 MS/s.
Samples stored as LZ4-compressed int16 little-endian bytes in TimescaleDB.
"""
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
import logging
import logging.handlers
import os

import asyncpg
import base64
import lz4.frame
import numpy as np
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, field_validator
import time

# ── Logging setup ─────────────────────────────────────────────────────────
LOG_DIR = os.path.expanduser("~/signaldb/logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "signaldb")

handler = logging.handlers.RotatingFileHandler(
    LOG_FILE, maxBytes=10 * 1024 * 1024, backupCount=3, encoding="utf-8"
)
handler.setFormatter(logging.Formatter(
    "%(asctime)s.%(msecs)03d [%(levelname)-8s] [API] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
))
log = logging.getLogger("signaldb.api")
log.setLevel(logging.DEBUG)
log.addHandler(handler)

console = logging.StreamHandler()
console.setFormatter(logging.Formatter("%(asctime)s [%(levelname)-8s] %(message)s"))
log.addHandler(console)

for lib in ("uvicorn", "uvicorn.error", "uvicorn.access", "asyncpg"):
    lib_logger = logging.getLogger(lib)
    lib_logger.setLevel(logging.DEBUG)
    lib_logger.addHandler(handler)
# ──────────────────────────────────────────────────────────────────────────

DB_URL = "postgresql://canops:canopsadmin@127.0.0.1:5433/signalwaves"
pool: asyncpg.Pool | None = None


@asynccontextmanager
async def lifespan(application: FastAPI):
    global pool
    log.info("=== signaldb-api starting up ===")
    try:
        pool = await asyncpg.create_pool(DB_URL, min_size=5, max_size=20)
        log.info("DB connection pool created (min=5, max=20)")
    except Exception as exc:
        log.critical("FAILED to create DB pool: %s", exc, exc_info=True)
        raise
    yield
    log.info("=== signaldb-api shutting down ===")
    await pool.close()


app = FastAPI(title="SIGNALdb Waveform API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type"],
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    t0 = time.perf_counter()
    qstr = ("?" + str(request.query_params)) if request.query_params else ""
    log.debug("→ %s %s%s  client=%s", request.method, request.url.path, qstr, request.client)
    try:
        response = await call_next(request)
    except Exception as exc:
        log.error("UNHANDLED EXCEPTION on %s %s: %s", request.method, request.url.path, exc, exc_info=True)
        raise
    elapsed = (time.perf_counter() - t0) * 1000
    log.debug("← %s %s  status=%s  %.1fms", request.method, request.url.path, response.status_code, elapsed)
    if response.status_code >= 400:
        log.warning("HTTP %s on %s %s (%.1fms)", response.status_code, request.method, request.url.path, elapsed)
    return response


# ---------------------------------------------------------------------------
# Ingest
# ---------------------------------------------------------------------------

_WIRE_SAMPLE_RATE = 1_562_500


class SignalChunk(BaseModel):
    """One combined window from one PicoScope: both channels packed as base64(lz4(int16))."""
    time_utc:         str
    stream_id:        int    # 1–5
    stream_name:      str    # user-assigned name, e.g. "Engine CAN"
    signal_type:      str    # "CAN" or "AUX"
    n_samples:        int
    samples_ch1_b64:  str    # Ch1 (CAN-H for CAN, Ch A for AUX). Empty string if absent.
    samples_ch2_b64:  str    # Ch2 (CAN-L for CAN, Ch B for AUX). Empty string if absent.

    @field_validator("stream_id")
    @classmethod
    def validate_stream_id(cls, v: int) -> int:
        if not 1 <= v <= 5:
            raise ValueError("stream_id must be 1–5")
        return v

    @field_validator("signal_type")
    @classmethod
    def validate_signal_type(cls, v: str) -> str:
        if v not in ("CAN", "AUX"):
            raise ValueError("signal_type must be CAN or AUX")
        return v

    @field_validator("n_samples")
    @classmethod
    def validate_n_samples(cls, v: int) -> int:
        if v <= 0 or v > 10_000_000:
            raise ValueError("n_samples out of range")
        return v


@app.post("/ingest", status_code=200)
async def ingest(chunks: list[SignalChunk]):
    if not chunks:
        raise HTTPException(status_code=400, detail="No chunks provided")
    if len(chunks) > 10_000:
        raise HTTPException(status_code=400, detail="Batch too large (max 10 000 chunks)")

    rows = []
    stream_upserts: dict[int, tuple[str, str]] = {}  # stream_id → (name, type)

    for c in chunks:
        try:
            t = datetime.fromisoformat(c.time_utc)
            if t.tzinfo is None:
                t = t.replace(tzinfo=timezone.utc)
        except Exception as exc:
            raise HTTPException(status_code=422, detail=f"Invalid time_utc: {exc}")

        stream_upserts[c.stream_id] = (c.stream_name, c.signal_type)

        for ch_label, b64 in (("Ch1", c.samples_ch1_b64), ("Ch2", c.samples_ch2_b64)):
            if not b64:
                continue
            try:
                raw = base64.b64decode(b64, validate=True)
            except Exception as exc:
                raise HTTPException(status_code=422, detail=f"Invalid base64 for {ch_label}: {exc}")
            rows.append((t, c.stream_id, ch_label, _WIRE_SAMPLE_RATE, c.n_samples, raw))

    if not rows:
        return {"inserted": 0}

    try:
        async with pool.acquire() as conn:
            # Upsert stream registry entries
            for sid, (sname, stype) in stream_upserts.items():
                await conn.execute(
                    """INSERT INTO streams (stream_id, stream_name, signal_type)
                       VALUES ($1, $2, $3)
                       ON CONFLICT (stream_id) DO UPDATE
                         SET stream_name = EXCLUDED.stream_name,
                             signal_type = EXCLUDED.signal_type""",
                    sid, sname, stype,
                )
            # Insert waveform chunks
            await conn.executemany(
                """INSERT INTO waveform_chunks
                   (time, stream_id, channel, sample_rate, n_samples, samples)
                   VALUES ($1, $2, $3, $4, $5, $6)""",
                rows,
            )
        log.info("Ingested %d rows from %d chunks", len(rows), len(chunks))
    except Exception as exc:
        log.error("DB insert failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail="Database insert failed")
    return {"inserted": len(rows)}


# ---------------------------------------------------------------------------
# Streams listing  (replaces /buses)
# ---------------------------------------------------------------------------

@app.get("/streams")
async def list_streams():
    """Return all configured streams with name, type, and last data timestamp."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT s.stream_id, s.stream_name, s.signal_type,
                      MAX(w.time) AS last_seen
               FROM streams s
               LEFT JOIN waveform_chunks w ON w.stream_id = s.stream_id
               GROUP BY s.stream_id, s.stream_name, s.signal_type
               ORDER BY s.stream_id"""
        )
    return [
        {
            "stream_id":   r["stream_id"],
            "stream_name": r["stream_name"],
            "signal_type": r["signal_type"],
            "last_seen":   r["last_seen"].isoformat() if r["last_seen"] else None,
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Query
# ---------------------------------------------------------------------------

MAX_DISPLAY_POINTS = 8_000


@app.get("/query")
async def query(
    stream_id:  int = Query(..., ge=1, le=5),
    channel:    str = Query(..., pattern="^(Ch1|Ch2)$"),
    start:      str = Query(...),
    end:        str = Query(...),
    max_points: int = Query(default=MAX_DISPLAY_POINTS, ge=100, le=MAX_DISPLAY_POINTS),
):
    try:
        t_start = datetime.fromisoformat(start)
        t_end   = datetime.fromisoformat(end)
        if t_start.tzinfo is None: t_start = t_start.replace(tzinfo=timezone.utc)
        if t_end.tzinfo   is None: t_end   = t_end.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"Invalid datetime: {exc}")
    if t_start >= t_end:
        raise HTTPException(status_code=422, detail="start must be before end")

    log.debug("Query stream=%s ch=%s  %s → %s", stream_id, channel, t_start, t_end)

    t_fetch_start = t_start - timedelta(milliseconds=2)
    t_fetch_end   = t_end   + timedelta(milliseconds=2)

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT time, sample_rate, n_samples, samples
               FROM waveform_chunks
               WHERE stream_id = $1 AND channel = $2
                 AND time >= $3 AND time < $4
               ORDER BY time""",
            stream_id, channel, t_fetch_start, t_fetch_end,
        )

    if not rows:
        return {"times": [], "samples_raw": [], "total_samples": 0, "displayed_samples": 0}

    all_times, all_samples = [], []
    t_start_unix = t_start.timestamp()
    t_end_unix   = t_end.timestamp()
    try:
        for r in rows:
            raw   = lz4.frame.decompress(bytes(r["samples"]))
            s_arr = np.frombuffer(raw, dtype="<i2").astype(np.float32) * (5.0 / 32767)
            t0    = r["time"].timestamp()
            dt    = 1.0 / r["sample_rate"]
            n     = min(r["n_samples"], len(s_arr))  # clip to actual decompressed size
            s_arr = s_arr[:n]
            t_arr = t0 + np.arange(n, dtype=np.float64) * dt
            mask  = (t_arr >= t_start_unix) & (t_arr < t_end_unix)
            all_times.extend(t_arr[mask].tolist())
            all_samples.extend(s_arr[mask].tolist())
    except Exception as exc:
        log.error("Decompression error stream=%s ch=%s: %s", stream_id, channel, exc, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to decompress waveform data")

    total = len(all_samples)

    if total > max_points:
        t_arr = np.array(all_times,   dtype=np.float64)
        s_arr = np.array(all_samples, dtype=np.float32)
        n_buckets  = max_points // 2
        bucket_idx = np.array_split(np.arange(total), n_buckets)
        out_t, out_s = [], []
        for idx in bucket_idx:
            if len(idx) == 0:
                continue
            lo = int(idx[np.argmin(s_arr[idx])])
            hi = int(idx[np.argmax(s_arr[idx])])
            if lo <= hi:
                out_t.extend([t_arr[lo], t_arr[hi]])
                out_s.extend([s_arr[lo], s_arr[hi]])
            else:
                out_t.extend([t_arr[hi], t_arr[lo]])
                out_s.extend([s_arr[hi], s_arr[lo]])
        all_times   = out_t
        all_samples = [float(v) for v in out_s]
        log.debug("Downsampled %d → %d points (stream=%s ch=%s)", total, len(all_samples), stream_id, channel)

    return {
        "times":             all_times,
        "samples_raw":       all_samples,
        "total_samples":     total,
        "displayed_samples": len(all_samples),
    }


# ---------------------------------------------------------------------------
# Export (full-resolution CSV)
# ---------------------------------------------------------------------------

@app.get("/export")
async def export_csv(
    stream_id: int = Query(..., ge=1, le=5),
    channel:   str = Query(..., pattern="^(Ch1|Ch2)$"),
    start:     str = Query(...),
    end:       str = Query(...),
):
    try:
        t_start = datetime.fromisoformat(start)
        t_end   = datetime.fromisoformat(end)
        if t_start.tzinfo is None: t_start = t_start.replace(tzinfo=timezone.utc)
        if t_end.tzinfo   is None: t_end   = t_end.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"Invalid datetime: {exc}")
    if t_start >= t_end:
        raise HTTPException(status_code=422, detail="start must be before end")
    span_s = (t_end - t_start).total_seconds()
    if span_s > 60:
        raise HTTPException(status_code=422, detail="Export window too large (max 60 s)")

    t_fetch_start = t_start - timedelta(milliseconds=2)
    t_fetch_end   = t_end   + timedelta(milliseconds=2)

    # Get stream name for the filename
    async with pool.acquire() as conn:
        stream_row = await conn.fetchrow(
            "SELECT stream_name FROM streams WHERE stream_id = $1", stream_id
        )
        rows = await conn.fetch(
            """SELECT time, sample_rate, n_samples, samples
               FROM waveform_chunks
               WHERE stream_id = $1 AND channel = $2
                 AND time >= $3 AND time < $4
               ORDER BY time""",
            stream_id, channel, t_fetch_start, t_fetch_end,
        )

    stream_name = stream_row["stream_name"].replace(" ", "_") if stream_row else f"stream{stream_id}"
    t_start_unix = t_start.timestamp()
    t_end_unix   = t_end.timestamp()

    def generate():
        yield "time_unix_s,time_utc,voltage_v\n"
        for r in rows:
            try:
                raw   = lz4.frame.decompress(bytes(r["samples"]))
                s_arr = np.frombuffer(raw, dtype="<i2").astype(np.float64) * (5.0 / 32767)
                t0    = r["time"].timestamp()
                dt    = 1.0 / r["sample_rate"]
                n     = min(r["n_samples"], len(s_arr))  # clip to actual decompressed size
                s_arr = s_arr[:n]
                t_arr = t0 + np.arange(n, dtype=np.float64) * dt
                mask  = (t_arr >= t_start_unix) & (t_arr < t_end_unix)
                for t_val, v_val in zip(t_arr[mask], s_arr[mask]):
                    utc = datetime.utcfromtimestamp(float(t_val)).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"
                    yield f"{t_val:.9f},{utc},{v_val:.6f}\n"
            except Exception as exc:
                log.error("Export decomp error stream=%s ch=%s: %s", stream_id, channel, exc)

    fname = f"{stream_name}_{channel}_{t_start.strftime('%Y%m%dT%H%M%S')}.csv"
    return StreamingResponse(
        generate(),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={fname}"},
    )


# ---------------------------------------------------------------------------
# Health / Storage
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as exc:
        log.error("Health check FAILED: %s", exc, exc_info=True)
        raise HTTPException(status_code=503, detail="Database unreachable")
    return {"status": "ok"}


@app.get("/storage")
async def storage_info():
    import shutil
    async with pool.acquire() as conn:
        db_bytes = await conn.fetchval(
            "SELECT pg_total_relation_size('waveform_chunks')"
        )
        oldest = await conn.fetchval("SELECT MIN(time) FROM waveform_chunks")
        newest = await conn.fetchval("SELECT MAX(time) FROM waveform_chunks")
        row_est = await conn.fetchval(
            "SELECT reltuples::bigint FROM pg_class WHERE relname='waveform_chunks'"
        )

    disk = shutil.disk_usage(os.path.expanduser("~/signaldb"))
    span_hours = None
    if oldest and newest:
        span_hours = round((newest - oldest).total_seconds() / 3600, 2)

    return {
        "db_table_bytes":   int(db_bytes or 0),
        "db_table_mb":      round((db_bytes or 0) / 1_048_576, 1),
        "disk_total_gb":    round(disk.total / 1_073_741_824, 1),
        "disk_used_gb":     round(disk.used  / 1_073_741_824, 1),
        "disk_free_gb":     round(disk.free  / 1_073_741_824, 1),
        "disk_used_pct":    round(disk.used  / disk.total * 100, 1),
        "chunk_rows_est":   int(row_est or 0),
        "oldest_chunk_utc": oldest.isoformat() if oldest else None,
        "newest_chunk_utc": newest.isoformat() if newest else None,
        "span_hours":       span_hours,
    }


# ---------------------------------------------------------------------------
# Find edge  (CAN streams only — looks at Ch1 = CAN-H)
# ---------------------------------------------------------------------------

_EDGE_SEARCH_S = 1.0
_EDGE_THRESH_V = 3.3
_MIN_REC_SAMP  = 3


@app.get("/find_edge")
async def find_edge(
    stream_id: int = Query(..., ge=1, le=5),
    ref:       str = Query(...),
    direction: str = Query(..., pattern="^(next|prev)$"),
):
    try:
        t_ref = datetime.fromisoformat(ref)
        if t_ref.tzinfo is None:
            t_ref = t_ref.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"Invalid ref: {exc}")

    if direction == "next":
        t_start = t_ref
        t_end   = t_ref + timedelta(seconds=_EDGE_SEARCH_S)
    else:
        t_start = t_ref - timedelta(seconds=_EDGE_SEARCH_S)
        t_end   = t_ref

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT time, sample_rate, n_samples, samples
               FROM waveform_chunks
               WHERE stream_id = $1 AND channel = 'Ch1'
                 AND time >= $2 AND time < $3
               ORDER BY time""",
            stream_id, t_start, t_end,
        )

    if not rows:
        raise HTTPException(status_code=404, detail="No waveform data in search window")

    all_times, all_samples = [], []
    try:
        for r in rows:
            raw = lz4.frame.decompress(bytes(r["samples"]))
            arr = np.frombuffer(raw, dtype="<i2").astype(np.float32) * (5.0 / 32767)
            t0  = r["time"].timestamp()
            dt  = 1.0 / r["sample_rate"]
            n   = min(r["n_samples"], len(arr))  # clip to actual decompressed size
            all_times.extend(t0 + i * dt for i in range(n))
            all_samples.extend(arr[:n].tolist())
    except Exception as exc:
        log.error("find_edge decompression error: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to decompress waveform data")

    t_arr = np.array(all_times,   dtype=np.float64)
    s_arr = np.array(all_samples, dtype=np.float32)
    above = s_arr > _EDGE_THRESH_V

    raw_edges = np.where(~above[:-1] & above[1:])[0] + 1
    valid_edges = [i for i in raw_edges if not np.any(above[max(0, i - _MIN_REC_SAMP):i])]

    t_ref_unix = t_ref.timestamp()
    if direction == "next":
        candidates = [i for i in valid_edges if t_arr[i] > t_ref_unix + 1e-6]
        if not candidates:
            raise HTTPException(status_code=404, detail="No rising edge found in next 1 s")
        edge_idx = candidates[0]
    else:
        candidates = [i for i in valid_edges if t_arr[i] < t_ref_unix - 1e-6]
        if not candidates:
            raise HTTPException(status_code=404, detail="No rising edge found in prev 1 s")
        edge_idx = candidates[-1]

    edge_unix = float(t_arr[edge_idx])
    edge_utc  = datetime.fromtimestamp(edge_unix, tz=timezone.utc).isoformat()
    return {"time_unix": edge_unix, "time_utc": edge_utc}


# ---------------------------------------------------------------------------
# CAN Frame Decoder  (CAN streams only)
# ---------------------------------------------------------------------------

_BAUD_RATE = 125_000
_SPB       = _WIRE_SAMPLE_RATE / _BAUD_RATE
_DOM_HI    = 0.9
_REC_LO    = 0.5
_CRC_POLY  = 0x4599


def _crc15(bits: list) -> int:
    crc = 0
    for b in bits:
        inv = b ^ ((crc >> 14) & 1)
        crc = ((crc << 1) & 0x7FFF)
        if inv:
            crc ^= _CRC_POLY
    return crc


def _bits_to_int(bits: list) -> int:
    v = 0
    for b in bits:
        v = (v << 1) | b
    return v


def _destuff(raw: list):
    if not raw:
        return [], 0
    out = [raw[0]]
    run, last, errors = 1, raw[0], 0
    i = 1
    while i < len(raw):
        b = raw[i]
        if b == last:
            run += 1
            if run == 6:
                errors += 1
                run = 1
            out.append(b)
        else:
            if run >= 5:
                last = b
                run = 1
                i += 1
                continue
            out.append(b)
            run = 1
        last = b
        i += 1
    return out, errors


def _extract_bits(diff_v: np.ndarray, spb: float = _SPB):
    n = len(diff_v)
    if n < spb * 20:
        return [], []

    dom = np.zeros(n, dtype=bool)
    cur = diff_v[0] > _DOM_HI
    for i in range(n):
        v = float(diff_v[i])
        if v > _DOM_HI:
            cur = True
        elif v < _REC_LO:
            cur = False
        dom[i] = cur

    min_rec = int(3 * spb)
    sof = -1
    for i in range(min_rec, n - int(spb)):
        if dom[i] and not dom[i - 1]:
            if not np.any(dom[max(0, i - min_rec): i]):
                sof = i
                break
    if sof < 0:
        return [], []

    bits, offsets = [], []
    phase = 0.0
    pos   = float(sof)
    half_window = spb * 0.45

    while int(pos) + int(spb) <= n:
        mid = int(pos + spb * 0.5)
        if mid >= n:
            break
        lo  = max(0, int(pos + spb * 0.25))
        hi  = min(n, int(pos + spb * 0.75))
        is_dom = bool(np.sum(dom[lo:hi]) > (hi - lo) // 2)
        bits.append(0 if is_dom else 1)
        offsets.append(mid)

        next_pos = pos + spb
        edge_search_start = int(next_pos - half_window)
        edge_search_end   = int(next_pos + half_window)
        edge_search_start = max(int(pos + spb * 0.6), edge_search_start)
        edge_search_end   = min(n - 1, edge_search_end)
        if edge_search_start < edge_search_end:
            seg = dom[edge_search_start:edge_search_end]
            rises = np.where(~seg[:-1] & seg[1:])[0]
            if len(rises) > 0:
                edge_idx = edge_search_start + int(rises[0]) + 1
                next_pos = float(edge_idx)
        pos = next_pos

    return bits, offsets


def _parse_can_frames(bits: list, offsets: list, t0: float, sample_rate: float) -> tuple:
    frames = []
    bit_annotations = []
    n = len(bits)
    dt = 1.0 / sample_rate
    i = 0

    while i < n - 44:
        if bits[i] != 0:
            i += 1
            continue
        if i >= 3 and any(b == 0 for b in bits[max(0, i - 3): i]):
            i += 1
            continue

        frame_time = t0 + offsets[i] * dt
        raw = bits[i: i + 160]
        raw_offsets = offsets[i: i + 160]
        destuffed, stuff_errors = _destuff(raw)

        if len(destuffed) < 44:
            i += 1
            continue

        def _destuff_offsets(raw_bits, raw_offs):
            if not raw_bits:
                return []
            result = [raw_offs[0]]
            run, last = 1, raw_bits[0]
            j = 1
            while j < len(raw_bits):
                b = raw_bits[j]
                if b == last:
                    run += 1
                    if run == 6:
                        run = 1
                    result.append(raw_offs[j])
                else:
                    if run >= 5:
                        last = b
                        run = 1
                        j += 1
                        continue
                    result.append(raw_offs[j])
                    run = 1
                last = b
                j += 1
            return result

        dest_offs = _destuff_offsets(raw, raw_offsets)

        def _annot(bit_val, label, dest_idx):
            if dest_idx < len(dest_offs):
                t_unix = round(t0 + dest_offs[dest_idx] * dt, 9)
                bit_annotations.append({"time_unix": t_unix, "bit": bit_val, "label": label})

        try:
            d = destuffed
            p = 0

            if d[p] != 0:
                i += 1; continue
            _annot(d[p], "SOF", p); p += 1

            id_bits = d[p:p+11]; [_annot(b, "ID", p+k) for k, b in enumerate(id_bits)]; p += 11
            arb_id = _bits_to_int(id_bits)

            rtr = d[p]; _annot(rtr, "RTR", p); p += 1
            ide = d[p]; _annot(ide, "IDE", p); p += 1
            r0  = d[p]; _annot(r0,  "r0",  p); p += 1

            dlc_bits = d[p:p+4]; [_annot(b, "DLC", p+k) for k, b in enumerate(dlc_bits)]; p += 4
            dlc = _bits_to_int(dlc_bits)
            if dlc > 8:
                i += 1; continue

            data_bytes = []
            for byte_i in range(dlc):
                byte_bits = d[p:p+8]
                if len(byte_bits) < 8:
                    break
                [_annot(b, "DATA", p+k) for k, b in enumerate(byte_bits)]
                data_bytes.append(_bits_to_int(byte_bits))
                p += 8

            if len(data_bytes) < dlc:
                i += 1; continue

            crc_bits = d[p:p+15]; [_annot(b, "CRC", p+k) for k, b in enumerate(crc_bits)]; p += 15
            crc_delim = d[p]; _annot(crc_delim, "CRCDELIM", p); p += 1
            ack = d[p]; _annot(ack, "ACK", p); p += 1
            ack_delim = d[p]; _annot(ack_delim, "ACKDELIM", p); p += 1

            eof_bits = d[p:p+7]
            if len(eof_bits) < 7 or any(b == 0 for b in eof_bits):
                i += 1; continue
            [_annot(b, "EOF", p+k) for k, b in enumerate(eof_bits)]; p += 7

            calc_crc = _crc15(d[1:p - 7 - 2 - 1 - 15])
            recv_crc = _bits_to_int(crc_bits)
            data_hex = " ".join(f"{b:02X}" for b in data_bytes)

            frames.append({
                "time_unix":   round(frame_time, 9),
                "arb_id":      f"{arb_id:03X}",
                "dlc":         dlc,
                "data_hex":    data_hex,
                "crc_ok":      calc_crc == recv_crc,
                "rtr":         bool(rtr),
                "stuff_errors": stuff_errors,
            })
            i += p
        except Exception:
            i += 1
            continue

    return frames, bit_annotations


@app.get("/decode")
async def decode_can(
    stream_id:  int = Query(..., ge=1, le=5),
    start:      str = Query(...),
    end:        str = Query(...),
    max_frames: int = Query(default=2000, ge=1, le=5000),
):
    try:
        t_start = datetime.fromisoformat(start)
        t_end   = datetime.fromisoformat(end)
        if t_start.tzinfo is None: t_start = t_start.replace(tzinfo=timezone.utc)
        if t_end.tzinfo   is None: t_end   = t_end.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"Invalid datetime: {exc}")
    if t_start >= t_end:
        raise HTTPException(status_code=422, detail="start must be before end")

    _PAD = timedelta(milliseconds=2)
    t_fetch_start = t_start - _PAD
    t_fetch_end   = t_end   + _PAD

    async with pool.acquire() as conn:
        # Verify this is a CAN stream
        stype = await conn.fetchval(
            "SELECT signal_type FROM streams WHERE stream_id = $1", stream_id
        )
        if stype and stype != "CAN":
            raise HTTPException(status_code=422, detail="CAN decode is only available for CAN-type streams")

        rows_h = await conn.fetch(
            "SELECT time, sample_rate, n_samples, samples FROM waveform_chunks "
            "WHERE stream_id=$1 AND channel='Ch1' AND time >= $2 AND time < $3 ORDER BY time",
            stream_id, t_fetch_start, t_fetch_end,
        )
        rows_l = await conn.fetch(
            "SELECT time, sample_rate, n_samples, samples FROM waveform_chunks "
            "WHERE stream_id=$1 AND channel='Ch2' AND time >= $2 AND time < $3 ORDER BY time",
            stream_id, t_fetch_start, t_fetch_end,
        )

    if not rows_h or not rows_l:
        return {"frames": [], "frame_count": 0, "bit_rate_hz": 0,
                "total_bits": 0, "error": "No data in range"}

    h_map = {r["time"]: r for r in rows_h}
    l_map = {r["time"]: r for r in rows_l}
    common = sorted(set(h_map) & set(l_map))
    if not common:
        return {"frames": [], "frame_count": 0, "bit_rate_hz": 0,
                "total_bits": 0, "error": "Ch1 and Ch2 chunk timestamps do not match"}

    sample_rate = rows_h[0]["sample_rate"]
    diff_chunks, chunk_t0 = [], []

    for t in common:
        try:
            ah = np.frombuffer(lz4.frame.decompress(bytes(h_map[t]["samples"])), dtype="<i2").astype(np.float32) * (5.0 / 32767)
            al = np.frombuffer(lz4.frame.decompress(bytes(l_map[t]["samples"])), dtype="<i2").astype(np.float32) * (5.0 / 32767)
            nn = min(len(ah), len(al))
            diff_chunks.append(ah[:nn] - al[:nn])
            chunk_t0.append(t.timestamp())
        except Exception as exc:
            log.warning("Decode: decompression failed at %s: %s", t, exc)

    if not diff_chunks:
        raise HTTPException(status_code=500, detail="Failed to decompress any chunks")

    diff_all = np.concatenate(diff_chunks)
    bits, offsets = _extract_bits(diff_all, _SPB)

    if not bits:
        return {"frames": [], "frame_count": 0, "bit_rate_hz": round(_BAUD_RATE),
                "total_bits": 0, "error": "No SOF detected — bus may be idle in this window"}

    frames, bit_annotations = _parse_can_frames(bits, offsets, chunk_t0[0], sample_rate)

    t_start_unix = t_start.timestamp()
    t_end_unix   = t_end.timestamp()
    frames         = [f for f in frames if t_start_unix <= f["time_unix"] < t_end_unix]
    bit_annotations = [a for a in bit_annotations if t_start_unix <= a["time_unix"] < t_end_unix]
    frames          = frames[:max_frames]
    bit_annotations = bit_annotations[:max_frames * 160]

    return {
        "frames":          frames,
        "frame_count":     len(frames),
        "total_bits":      len(bits),
        "bit_rate_hz":     round(_BAUD_RATE),
        "samples_per_bit": _SPB,
        "bit_annotations": bit_annotations,
    }
