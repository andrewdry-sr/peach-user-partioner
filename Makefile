
SERVICE := partitioner_python

# HELP
# This will output the help for each task
# thanks to https://marmelab.com/blog/2016/02/29/auto-documented-makefile.html
.PHONY: help

help: ## This help.
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.DEFAULT_GOAL := help


# Build the container
build-re: ## Build the release
	docker-compose build --no-cache $(filter-out $@,$(MAKECMDGOALS))

build: ## Build the development container
	docker-compose build $(filter-out $@,$(MAKECMDGOALS))

dev: ## Build and launch test payload
	$(eval SERVICE := $(filter-out $@,$(MAKECMDGOALS)))
	docker-compose build $(SERVICE)
	time cat docker-compose.yml \
		| sed 's?__events_file_path__?'$(EVENTS_FILE_PATH)'?' \
		| docker-compose -f /dev/stdin up $(SERVICE)

# Build and run the container
up: ## Spin up the project
	docker-compose up --build $(APP_NAME)

down: ## Stop running containers
	docker-compose down $(filter-out $@,$(MAKECMDGOALS))

rm:  ## Stop and remove running containers
	docker rm  $(filter-out $@,$(MAKECMDGOALS))

EVENTS_FILE_PATH := src/deardraw/2022-05-2/deard00000000045_raw0000805509.json.gz
#EVENTS_FILE_PATH := src/plt/2022-05-03/plt.json.gz
#EVENTS_FILE_PATH := src/debr23/2022-05-2/deard46raw3.json.gz
test: ## Launch test payload 
	$(eval SERVICE := $(filter-out $@,$(MAKECMDGOALS)))
	time cat docker-compose.yml \
		| sed 's?__events_file_path__?'$(EVENTS_FILE_PATH)'?' \
		| docker-compose -f /dev/stdin up $(SERVICE)


clean: ## Clean the generated/compiles files
	$(eval SERVICE := $(filter-out $@,$(MAKECMDGOALS)))
	echo $(SERVICE)

%:
	@:

