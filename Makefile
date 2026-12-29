# Shortcuts for ./factory.sh. Run `make` to list them.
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
	@for t in DATA-101 DATA-102 DATA-103; do ./factory.sh run $$t --agent replay || exit 1; done

run: ## Work on a ticket with Claude: make run T=DATA-101
	$(need-ticket)
	@./factory.sh run "$$T"

replay: ## Replay a recorded ticket, for free: make replay T=DATA-101
	$(need-ticket)
	@./factory.sh run "$$T" --agent replay

review: ## Read what an approver needs to know: make review T=DATA-102
	$(need-ticket)
	@cat ".factory/runs/$$T/review.md"

approve: ## Approve a waiting change and ship it: make approve T=DATA-102 BY=you
	$(need-ticket)
	@[ -n "$$BY" ] || { echo "Say who approves: make approve T=$$T BY=your-name"; exit 1; }
	@./factory.sh approve "$$T" --by "$$BY"

ship: ## Ship a change that is ready: make ship T=DATA-101
	$(need-ticket)
	@./factory.sh ship "$$T"

watch: ## Test new data and open draft tickets: make watch RAW=raw_data_incident
	@./factory.sh watch --raw "$$RAW"

status: ## List every run
	@./factory.sh status

test: ## Run the factory's own tests (about 2 minutes)
	@uv run pytest -q -n 4 tests
