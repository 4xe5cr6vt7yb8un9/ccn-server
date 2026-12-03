SELECT *
FROM messages_t
WHERE user_id = ?
AND recipient_id = ?
ORDER BY timestamp DESC
LIMIT 1