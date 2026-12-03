SELECT *
FROM messages_t
WHERE user_id = ?
AND receipient_id = ?
ORDER BY timestamp DESC
LIMIT 1