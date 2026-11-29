SELECT id, COALESCE(json_extract(data,'$.owner_question_opened_at'),
                (SELECT MIN(e.at) FROM task_events e WHERE e.id=tasks.id AND e.state='awaiting-user'),
                (SELECT MIN(e.at) FROM task_events e WHERE e.id=tasks.id))
                AS opened_at, (SELECT count(*) FROM json_each(data,'$.result.routing.questions') q
                 WHERE NOT EXISTS (SELECT 1 FROM json_each(data,'$.resolved_holding_questions') c
                                   WHERE c.value=json_extract(q.value,'$.id'))) AS question_count
            FROM tasks
            WHERE state='awaiting-user' AND (
                NOT ? OR (kind IN ('reply','research')
                          AND json_array_length(data,'$.result.routing.questions') > 0))
            ORDER BY opened_at NULLS LAST,id
