include ../Makefile.common

WORKERS ?= 10
# Maximum age of a topic's last backup before verify-backups calls it stale.
MAX_AGE_HOURS ?= 25

LIST_TOPICS = $(KUBECTL_KAFKA) -n $(KAFKA_NAMESPACE) get kafkatopics.kafka.strimzi.io --no-headers
TOPICS ?= $(shell $(LIST_TOPICS) 2>/dev/null | awk '{print $$1}' | sort | tr '\n' ',' | sed 's/,$$//')

# TOPICS comes from a $(shell ...) that cannot signal failure -- if the kubectl wrapper
# is missing from PATH, or the cluster is unreachable, it expands to the empty string.
# Backing up "no topics" then looks like a clean run. Refuse instead.
.PHONY: require-topics
require-topics:
	$(require_cluster)
	@if [ -z "$(TOPICS)" ]; then \
		echo 'ERROR: no topics resolved from $(KUBECTL_KAFKA).' >&2; \
		echo '  Is $(KUBECTL_KAFKA) on PATH and the cluster reachable?' >&2; \
		echo '  Or pass the list explicitly: make backup CLUSTER=$(CLUSTER) TOPICS=a,b,c' >&2; \
		exit 1; \
	fi

.PHONY: require-jq
require-jq:
	@command -v jq >/dev/null 2>&1 || { echo 'ERROR: jq is required by this target -- brew install jq' >&2; exit 1; }

.PHONY: backup
backup: require-topics
	@echo "Backing up all ${CLUSTER} topics with ${WORKERS} workers..."
	@echo "Found $$(echo "$(TOPICS)" | tr ',' '\n' | wc -l | tr -d ' ') topics"
	@go run -mod=mod main.go \
		-kafka-brokers="${KAFKA_BROKERS}" \
		-backup-topics="${TOPICS}" \
		-datadir="${DATADIR}" \
		-workers="${WORKERS}" \
		-skip-corrupt=true \
		-v=2

# Backup single topic
.PHONY: backup-topic
backup-topic: TOPIC=develop-core-candle-v1-event
backup-topic:
	$(require_cluster)
	@echo "=== Backing up ${TOPIC} ==="
	@go run -mod=mod main.go \
		-kafka-brokers="${KAFKA_BROKERS}" \
		-backup-topics="${TOPIC}" \
		-datadir="${DATADIR}" \
		-workers="${WORKERS}" \
		-skip-corrupt=true \
		-v=2

# List/count helpers
.PHONY: list-topics
list-topics:
	$(require_cluster)
	@$(LIST_TOPICS) | awk '{print $$1}' | sort

.PHONY: count-topics
count-topics:
	$(require_cluster)
	@echo "Topics: $$($(LIST_TOPICS) | wc -l | tr -d ' ')"

# Verify that every topic of CLUSTER has a successful backup younger than
# MAX_AGE_HOURS. Driven by the live topic list, not by the directories in the store:
# the store is shared by all clusters and keeps deleted topics. Age matters because
# stats.json keeps its last success -- without it a run that never happened passes.
# completed_at has fractional seconds, which fromdateiso8601 rejects, hence [0:19].
.PHONY: verify-backups
verify-backups: require-jq require-topics
	@[ -d "${DATADIR}" ] || { echo 'ERROR: ${DATADIR} does not exist -- is the backup volume mounted?' >&2; exit 1; }
	@echo "Verifying ${CLUSTER} backups in ${DATADIR}..."
	@total=0; complete=0; failed=0; \
	for topic in $$(echo "$(TOPICS)" | tr ',' ' '); do \
		found=0; \
		for part_dir in "${DATADIR}/$$topic"/*/; do \
			[ -d "$$part_dir" ] || continue; \
			found=1; total=$$((total+1)); \
			part=$$(basename "$$part_dir"); \
			state=$$(jq -r --argjson max $(MAX_AGE_HOURS) \
				'if .success != true then "failed" \
				elif (now - (.completed_at[0:19] + "Z" | fromdateiso8601)) > $$max * 3600 then "stale since " + .completed_at \
				else "ok" end' "$$part_dir/stats.json" 2>/dev/null) || state="no readable stats.json"; \
			if [ "$$state" = "ok" ]; then \
				complete=$$((complete+1)); \
			else \
				failed=$$((failed+1)); \
				printf "✗ %s:%s %s\n" "$$topic" "$$part" "$${state:-empty stats.json}"; \
			fi; \
		done; \
		if [ "$$found" -eq 0 ]; then \
			total=$$((total+1)); failed=$$((failed+1)); \
			printf "✗ %s no backup\n" "$$topic"; \
		fi; \
	done; \
	echo "Summary: $$complete/$$total complete, $$failed failed"; \
	[ "$$failed" -eq 0 ]
