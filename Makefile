.PHONY: up down logs restart ps

# Файлы по умолчанию: docker-compose.yml + docker-compose.override.yml
# compose подключает автоматически; seaweedfs из override активен только
# при COMPOSE_PROFILES=local (см. .env).
COMPOSE = docker compose --env-file .env

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

restart:
	$(COMPOSE) restart transcoder

ps:
	$(COMPOSE) ps
