SELECT *
FROM messages_t
WHERE sender_id = ?
OR recipient_id = ?
ORDER BY timestamp DESC
LIMIT 1