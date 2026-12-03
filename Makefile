.PHONY: up down test lint bench lag

GROUP ?= lagkit
TOPIC ?= orders
HOST_DESC ?= $(shell sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)
export HOST_DESC

up:
	docker compose up -d --wait kafka

down:
	docker compose down -v

test: up
	uv run pytest -v

lint:
	uv run ruff check . && uv run ruff format --check .

# The runner runs in a container on the Compose network, not on the host.
bench: up
	docker compose run --rm --build bench

lag:
	uv run klag show --group $(GROUP) --topic $(TOPIC)
