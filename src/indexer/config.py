import os

REDIS_PASSWORD = os.getenv('CODOPS_DEFAULT_REDIS_PASSWORD_V2', '')
CODOPS = os.getenv('CODOPS', '')  # active codops list is injected from peach-k8s repo  :  charts/events-partitioner/templates/worker.yaml
REDIS_TTL = int(os.getenv('REDIS_TTL',  4 * 60 * 60))
