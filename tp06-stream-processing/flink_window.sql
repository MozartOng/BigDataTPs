
CREATE TABLE campus_events (
    eventId    INT,
    studentId  STRING,
    eventType  STRING,
    department STRING,
    eventTime  STRING,
    event_ts AS TO_TIMESTAMP(SUBSTR(REPLACE(eventTime, 'T', ' '), 1, 19)),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'campus-events',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'tp06-flink',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

-- Check-ins per department in one-minute tumbling event-time windows.
SELECT
    window_start,
    window_end,
    department,
    COUNT(*) AS checkins
FROM TABLE(
    TUMBLE(
        TABLE campus_events,
        DESCRIPTOR(event_ts),
        INTERVAL '1' MINUTE
    )
)
WHERE eventType = 'check-in'
GROUP BY window_start, window_end, department;

