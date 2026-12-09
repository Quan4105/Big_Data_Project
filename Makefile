# Thin wrappers around the cross-platform task runner (Plan 2, D-04).
# The primary interface is `python scripts/tasks.py <target>` (Windows PowerShell)
# or `python3 scripts/tasks.py <target>` (macOS). `make <target>` is an alias on macOS/Linux.

TASKS ?= python3 scripts/tasks.py
RATE ?= 10

.PHONY: install check kafka-check hdfs-check cassandra-check up down ps build test-unit test-unit-host sample-fixture batch-fixture batch-sample \
        seed-cassandra replay-sample stream-sample stream-start stream-stop api api-run api-sample \
        e2e-fixture e2e-sample sample ui-dev ui-build clean

# Optional host install for editors and host-only tests; Spark jobs run in spark-runner (D-03).
install:
	python3 -m pip install -e .

check:          ; $(TASKS) check
kafka-check:    ; $(TASKS) kafka-check
hdfs-check:     ; $(TASKS) hdfs-check
cassandra-check: ; $(TASKS) cassandra-check
up:             ; $(TASKS) up
down:           ; $(TASKS) down
ps:             ; $(TASKS) ps
build:          ; $(TASKS) build
test-unit:      ; $(TASKS) test-unit
test-unit-host: ; $(TASKS) test-unit --host
sample-fixture: ; $(TASKS) sample-fixture
batch-fixture:  ; $(TASKS) batch-fixture
seed-cassandra: ; $(TASKS) seed-cassandra
replay-sample:  ; $(TASKS) replay --rate $(RATE)
stream-sample:  ; $(TASKS) stream-once
stream-start:   ; $(TASKS) stream-start
stream-stop:    ; $(TASKS) stream-stop
api:            ; $(TASKS) api
api-sample:     ; $(TASKS) api-sample
e2e-fixture:    ; $(TASKS) e2e-fixture
ui-dev:         ; $(TASKS) ui-dev
ui-build:       ; $(TASKS) ui-build

# Backwards-compatible names from Plan1A
batch-sample: batch-fixture
api-run: api
e2e-sample: e2e-fixture
sample: sample-fixture batch-fixture api-sample

clean:
	rm -rf data/generated/silver data/generated/gold data/generated/manifests data/generated/als_model data/checkpoints
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
