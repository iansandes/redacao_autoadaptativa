RABBITMQ_HOST = "localhost"

QUEUE_SUBMISSIONS = "submissions_queue"
QUEUE_RESULTS = "corrections_result"

EXCHANGE_METRICS = "mapek.channel.metrics"
EXCHANGE_PREDICTIONS = "mapek.channel.predictions"
EXCHANGE_DIAGNOSTICS = "mapek.channel.diagnostics"
EXCHANGE_PLANS = "mapek.channel.plans"
EXCHANGE_AUDIT = "mapek.channel.audit"

THRESHOLDS = {
    "queue_overload": "15",
    "avg_correction_time": "20.0",
    "error_rate": "0.15",
    "idle_seconds": "30",
    "min_workers": "1",
    "max_workers": "10",
    "scale_up_step": "2",
    "scale_down_step": "1",
    "scaling_cooldown": "15",
}

MONITOR_INTERVAL = 5
WORKER_SIM_MIN_TIME = 1.0
WORKER_SIM_MAX_TIME = 3.0
WORKER_ERROR_RATE = 0.05
WORKER_BRPOLL_TIMEOUT = 2