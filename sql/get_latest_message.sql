SELECT *
FROM messages_t
WHERE user_id = ?
ORDER BY timestamp DESC
LIMIT 1