.DEFAULT_GOAL := help

# Lightdash credentials, loaded only by the recipes that call Lightdash. CI sets LIGHTDASH_URL and LIGHTDASH_API_KEY
# as secrets. Locally the key is this showcase's own service account token (written by showcase.py) and the URL
# comes from the factory's env file, so no recipe holds the factory's personal token.
LIGHTDASH_ENV := $(HOME)/.config/lightdash-showcases/env
LIGHTDASH_TOKEN := $(HOME)/.config/lightdash-demo-healthcare/lightdash-token
LD_AUTH = if [ -z "$$LIGHTDASH_API_KEY" ]; then \
	  [ -f $(LIGHTDASH_TOKEN) ] || { echo "no Lightdash token: run showcase.py token healthcare" >&2; exit 1; }; \
	  LIGHTDASH_API_KEY="$$(cat $(LIGHTDASH_TOKEN))"; export LIGHTDASH_API_KEY; \
	  LIGHTDASH_URL="$${LIGHTDASH_URL:-$$(sed -n 's/^LIGHTDASH_URL=//p' $(LIGHTDASH_ENV) 2>/dev/null)}"; \
	  export LIGHTDASH_URL="$${LIGHTDASH_URL:-https://analytics.lightdash.cloud}"; \
	fi;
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
LIGHTDASH_PROJECT ?= adfffac7-5cb1-48fe-bda1-3520df5a581c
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
	uv sync --locked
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
	uv run python -m loaders.run $(if $(SOURCE),--source '$(SOURCE)') $(if $(FORCE),--force)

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

.PHONY: deploy
.PHONY: deploy-once
deploy-once: registry
	@$(LD_AUTH) $(LD) deploy --project $(LIGHTDASH_PROJECT) --project-dir . --profiles-dir profiles --select tag:lightdash

# A deploy that cannot read the warehouse column types types every column as text and still succeeds, which
# breaks date and boolean filters. Check the deployed types and deploy once more if they were lost.
deploy: ## Deploy the semantic layer to Lightdash
	@$(MAKE) --no-print-directory -f $(firstword $(MAKEFILE_LIST)) deploy-once
	@$(LD_AUTH) python3 $(LIGHTDASH_DIR)/check_deploy_types.py "$(LIGHTDASH_PROJECT)" || { echo "the deploy lost the warehouse column types; deploying again" >&2; \
	  $(MAKE) --no-print-directory -f $(firstword $(MAKEFILE_LIST)) deploy-once && python3 $(LIGHTDASH_DIR)/check_deploy_types.py "$(LIGHTDASH_PROJECT)"; }

.PHONY: upload
upload: ## Upload charts and dashboards to Lightdash
	@$(LD_AUTH) if ls $(LIGHTDASH_DIR)/*/*.yml >/dev/null 2>&1; then $(LD) upload --force --skip-homepages --allow-custom-dependencies --project $(LIGHTDASH_PROJECT) -p ./$(LIGHTDASH_DIR); else echo "no Lightdash content yet"; fi
	@# Pinning is not part of content as code, so pin the lead dashboard to the home page through the API.
	@$(LD_AUTH) python3 $(LIGHTDASH_DIR)/pin_home.py $(LIGHTDASH_PROJECT)

.PHONY: validate
validate: parse lint ## Parse dbt and lint Lightdash content (same as CI)

.PHONY: full
full: load build deploy upload ## Load, build, deploy and upload
