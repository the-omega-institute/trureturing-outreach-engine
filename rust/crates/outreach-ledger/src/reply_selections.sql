SELECT json_object(
    'kind', kind, 'state', state,
    'request', json_object(
        'owner', json_extract(request, '$.owner'),
        'inputs', json_object(
            'thread_ref', json_object('thread_id', json_extract(request, '$.inputs.thread_ref.thread_id')),
            'thread_record', CASE WHEN json_type(request, '$.inputs.thread_record') = 'object'
                THEN json_object('id', json_extract(request, '$.inputs.thread_record.id')) END,
            'thread_id', json_extract(request, '$.inputs.thread_id'))),
    'data', json_object('thread_inputs',
        CASE WHEN json_type(data, '$.thread_inputs.thread_id') IS NOT NULL
            THEN json_object('thread_id', json_extract(data, '$.thread_inputs.thread_id')) END))
FROM tasks
WHERE kind = 'reply' AND (json_type(request, '$.inputs.thread_record') = 'object'
                         OR json_type(request, '$.inputs.thread_ref.thread_id') = 'text')
ORDER BY rowid
