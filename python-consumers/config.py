import os

KAFKA_CONFIG = {
    'bootstrap_servers': [os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')],
    'group_id': os.getenv('KAFKA_GROUP_ID', 'analytics-consumer-group'),
    'auto_offset_reset': 'latest',
    'enable_auto_commit': True,
    'auto_commit_interval_ms': 5000,
    'session_timeout_ms': 30000,
    'heartbeat_interval_ms': 10000,
    'max_poll_records': 100,
    'fetch_max_wait_ms': 500
}


ANALYTICS_CONFIG = {
    'base_url': os.getenv('ANALYTICS_BASE_URL', 'http://localhost:3000'),
    'batch_size': int(os.getenv('ANALYTICS_BATCH_SIZE', '50')),
    'retry_attempts': int(os.getenv('ANALYTICS_RETRY_ATTEMPTS', '3')),
    'timeout': int(os.getenv('ANALYTICS_TIMEOUT', '30'))
}


LOGGING_CONFIG = {
    'level': os.getenv('LOG_LEVEL', 'INFO'),
    'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    'datefmt': '%Y-%m-%d %H:%M:%S'
}

REDIS_CONFIG = {
    'host': os.getenv('REDIS_HOST', 'localhost'),
    'port': int(os.getenv('REDIS_PORT', '6379')),
    'db': int(os.getenv('REDIS_DB', '1')),
    'password': os.getenv('REDIS_PASSWORD', None)
}