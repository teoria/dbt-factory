# Shortcuts for `uv run factory`. Run `make` to list them.
.DEFAULT_GOAL := help
.PHONY: help setup demo run replay review approve ship watch status test

RAW ?= raw_data
export T BY RAW

need-ticket = @[ -n "$$T" ] || { echo "Name a ticket, for example: make $@ T=DATA-101"; exit 1; }

help: ## List these commands
	@awk -F ':.*## ' '/^[a-z]+:.*## / { printf "  make %-9s %s\n", $$1, $$2 }' Makefile

setup: ## Install everything (once)
	@./factory.sh setup

demo: ## Replay the three example tickets, for free
	@uv run factory demo

run: ## Work on a ticket with Claude: make run T=DATA-101
	$(need-ticket)
	@uv run factory run "$$T"

replay: ## Replay a recorded ticket, for free: make replay T=DATA-101
	$(need-ticket)
	@uv run factory replay "$$T"

review: ## Read what an approver needs to know: make review T=DATA-102
	$(need-ticket)
	@uv run factory review "$$T"

approve: ## Approve a waiting change and ship it: make approve T=DATA-102 BY=you
	$(need-ticket)
	@[ -n "$$BY" ] || { echo "Say who approves: make approve T=$$T BY=your-name"; exit 1; }
	@uv run factory approve "$$T" --by "$$BY"

ship: ## Ship a change that is ready: make ship T=DATA-101
	$(need-ticket)
	@uv run factory ship "$$T"

watch: ## Test new data and open draft tickets: make watch RAW=raw_data_incident
	@uv run factory watch --raw "$$RAW"

status: ## List every run
	@uv run factory status

test: ## Run the factory's own tests (about 2 minutes)
	@uv run pytest -q -n 4 tests
