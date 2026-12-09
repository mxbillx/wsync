.PHONY: up down logs restart ps

COMPOSE = docker compose -f deploy/docker-compose.yaml --env-file .env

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
