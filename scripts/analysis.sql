-- Check Record Count
SELECT count(*) FROM icehouse.bronze.github_events;

-- "The Money Shot": Analyzing Nested Data
SELECT 
    actor.login AS user_name,
    repo.name AS repo_name,
    payload.ref AS branch,
    payload.head AS commit_hash,
    payload.size AS commit_count,
    created_at
FROM icehouse.bronze.github_events 
WHERE type = 'PushEvent' 
ORDER BY created_at DESC 
LIMIT 10;