-- SIGNALdb — TimescaleDB schema
-- Supports CAN and AUX (general analog) signal streams.

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- ── Streams registry ──────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS streams (
    stream_id   SMALLINT    PRIMARY KEY,
    stream_name TEXT        NOT NULL,
    signal_type TEXT        NOT NULL CHECK (signal_type IN ('CAN', 'AUX')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── Waveform chunk table ──────────────────────────────────────────────────────
-- channel: 'Ch1' (CAN-H or AUX Ch1) or 'Ch2' (CAN-L or AUX Ch2)
-- samples: LZ4-compressed little-endian int16 array (ADC counts, 5 V full-scale)
CREATE TABLE IF NOT EXISTS waveform_chunks (
    time        TIMESTAMPTZ NOT NULL,
    stream_id   SMALLINT    NOT NULL,
    channel     TEXT        NOT NULL,
    sample_rate INTEGER     NOT NULL,
    n_samples   INTEGER     NOT NULL,
    samples     BYTEA       NOT NULL
);

SELECT create_hypertable(
    'waveform_chunks',
    'time',
    chunk_time_interval => INTERVAL '1 minute',
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS waveform_chunks_stream_ch_time_idx
    ON waveform_chunks (stream_id, channel, time DESC);

ALTER TABLE waveform_chunks SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'stream_id, channel',
    timescaledb.compress_orderby   = 'time DESC'
);

SELECT add_compression_policy('waveform_chunks', INTERVAL '2 minutes');
SELECT add_retention_policy('waveform_chunks', INTERVAL '24 hours');
