SELECT window_start, location, reading_count,
       avg_temperature_c, max_temperature_c,
       avg_humidity_pct, warm_readings
FROM sensor_summary
ORDER BY window_start, location;
