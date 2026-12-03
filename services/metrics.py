from prometheus_client import Counter, Histogram

TASKS_COMPLETED = Counter(
    "ares_tasks_completed_total", "Tasks that finished successfully"
)
TASKS_DEAD_LETTERED = Counter(
    "ares_tasks_dead_lettered_total", "Tasks sent to the dead-letter queue"
)
TASKS_RESUMED = Counter(
    "ares_tasks_resumed_total", "Task runs that resumed from a checkpoint"
)
TASK_ATTEMPT_FAILURES = Counter(
    "ares_task_attempt_failures_total", "Failed task attempts, before retry"
)
TASK_END_TO_END = Histogram(
    "ares_task_end_to_end_seconds",
    "Time from publish to completion, including any crash recovery",
    buckets=[10, 15, 20, 30, 45, 60, 90, 120, 180, 300, 600, 900],
)
MODEL_CALLS = Counter(
    "ares_model_calls_total", "Model calls by model and outcome", ["model", "outcome"]
)