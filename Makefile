.DEFAULT_GOAL := up

COMPOSE ?= docker compose
PYTHON ?= python3
GO ?= go
LINT ?= golangci-lint

.PHONY: up down logs smoke build run check lint bench

up:
	$(COMPOSE) up --build --wait

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs --follow --tail=100 app db

smoke:
	$(PYTHON) scripts/smoke.py --url "http://$$($(COMPOSE) port app 8080)"

build:
	mkdir -p dist
	$(GO) build -trimpath -o dist/sentrybell ./cmd/sentrybell

run:
	$(GO) run ./cmd/sentrybell

check:
	$(GO) build ./...
	$(GO) vet ./...
	$(GO) test -race -count=1 ./...

lint:
	$(LINT) run

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./internal/engine
