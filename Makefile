.PHONY: up down logs restart ps

# override всегда подключается, но сервис minio внутри него активен
# только при COMPOSE_PROFILES=local (см. .env).
COMPOSE = docker compose -f deploy/docker-compose.yaml -f deploy/docker-compose.override.yaml --env-file .env

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

restart:
	$(COMPOSE) restart app

ps:
	$(COMPOSE) ps
