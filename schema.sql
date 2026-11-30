CREATE TABLE sensor_summary (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    location VARCHAR(30) NOT NULL,
    reading_count BIGINT NOT NULL CHECK (reading_count > 0),
    avg_temperature_c DOUBLE PRECISION NOT NULL,
    max_temperature_c DOUBLE PRECISION NOT NULL,
    avg_humidity_pct DOUBLE PRECISION NOT NULL
        CHECK (avg_humidity_pct BETWEEN 0 AND 100),
    warm_readings BIGINT NOT NULL
        CHECK (warm_readings BETWEEN 0 AND reading_count),
    PRIMARY KEY (window_start, window_end, location),
    CHECK (window_end > window_start)
);

CREATE TABLE sensor_summary_stage
    (LIKE sensor_summary INCLUDING ALL);
