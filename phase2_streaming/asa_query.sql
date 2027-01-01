SELECT
    category,
    System.Timestamp() AS WindowEndUtc,
    COUNT(*) AS EventVolume,
    AVG(CAST(metric_value AS FLOAT)) AS AvgMetricValue,
    MAX(CAST(latency_ms AS FLOAT)) AS MaxLatencyMs
INTO
    [streaming-sink]
FROM
    [warehouse-iot-input] TIMESTAMP BY event_timestamp
GROUP BY
    category,
    TUMBLINGWINDOW(second, 10)
