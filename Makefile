.DEFAULT_GOAL := help

# The Lightdash CLI calls a bare `dbt`, which only exists in the uv environment.
export PATH := $(CURDIR)/.venv/bin:$(PATH)

LIGHTDASH_CLI_VERSION ?= 3.240.5
DBT := uv run dbt
DBT_FLAGS := --project-dir . --profiles-dir profiles
# Only the readmissions models are built from here. The charges models are views that Lightdash reads as they are.
DBT_SELECT := --select path:models/readmissions resource_type:seed
LD := lightdash
LIGHTDASH_DIR := lightdash
# Always name the project, so a deploy never lands in whichever project the CLI last used.
# Set it to your project UUID: export LIGHTDASH_PROJECT=... (the weekly job sets it from a repo secret).
LIGHTDASH_PROJECT ?=
# The Google Cloud project that holds the BigQuery datasets.
GCP_PROJECT ?= lightdash-analytics
export GCP_PROJECT
SOURCE ?=
FORCE ?=

.PHONY: help
help: ## Show this help
	@printf "\n\033[1mHealthcare demo: available commands\033[0m\n\n"
	@grep -E '^[a-zA-Z_-]+:.*##' $(MAKEFILE_LIST) | \
		awk -F ':.*## ' '{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'
	@echo ""

.PHONY: install
install: ## Install Python deps, dbt packages and the Lightdash CLI
	uv sync
	$(DBT) deps $(DBT_FLAGS)
	npm install -g @lightdash/cli@$(LIGHTDASH_CLI_VERSION)

.PHONY: auth
auth: ## Sign in to Google Cloud (opens a browser)
	gcloud auth application-default login

.PHONY: test
test: ## Run the loader unit tests
	uv run pytest -q

.PHONY: load
load: ## Load sources into BigQuery (SOURCE=id for one, FORCE=1 to reload unchanged)
	uv run python -m loaders.run $(if $(SOURCE),--source $(SOURCE)) $(if $(FORCE),--force)

.PHONY: registry
registry: ## Write the source registry seed from sources.yml
	uv run python -m loaders.registry

.PHONY: build
build: registry ## Seed, run and test the readmissions models
	$(DBT) build $(DBT_FLAGS) $(DBT_SELECT) --no-partial-parse

.PHONY: parse
parse: registry ## Parse the dbt project
	$(DBT) parse $(DBT_FLAGS) --no-partial-parse

.PHONY: lint
lint: ## Lint Lightdash charts and dashboards
	@if ls $(LIGHTDASH_DIR)/*/*.yml >/dev/null 2>&1; then $(LD) lint ./$(LIGHTDASH_DIR); else echo "no Lightdash content yet"; fi

.PHONY: require-project
require-project:
	@test -n "$(LIGHTDASH_PROJECT)" || { echo "Set LIGHTDASH_PROJECT to the UUID of your Lightdash project (see the README)"; exit 1; }

.PHONY: deploy
deploy: require-project registry ## Deploy the semantic layer to Lightdash
	$(LD) deploy --project $(LIGHTDASH_PROJECT) --project-dir . --profiles-dir profiles --select tag:lightdash

.PHONY: upload
upload: require-project ## Upload charts and dashboards to Lightdash
	@if ls $(LIGHTDASH_DIR)/*/*.yml >/dev/null 2>&1; then $(LD) upload --force --allow-custom-dependencies --project $(LIGHTDASH_PROJECT) -p ./$(LIGHTDASH_DIR); else echo "no Lightdash content yet"; fi

.PHONY: validate
validate: parse lint ## Parse dbt and lint Lightdash content (same as CI)

.PHONY: full
full: load build deploy upload ## Load, build, deploy and upload
