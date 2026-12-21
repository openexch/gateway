.PHONY: test fast full
test fast:
	python3 -I .github/scripts/test_package_manifest.py
	python3 -I scripts/check-sbe-schema-ids.py --self-test
	python3 -I scripts/check-sbe-schema-ids.py --root . --owner gateway \
	  --lock-key dependencies.lock:money_schema_id=com.openexchange.core.infrastructure.generated \
	  --constant RECORD_SCHEMA_ID=com.openexchange.core.infrastructure.orderjournal.generated
	@tmp=$$(mktemp -d) || exit 1; trap 'rm -rf "$$tmp"' EXIT; \
	  bash tests/lock/lock_test.sh "$(CURDIR)" "$$(command -v cmake)" "$$tmp/lock" && \
	  $(CXX) -std=c++20 -pthread -Icommon/include \
	    tests/unit/TestMain.cpp tests/unit/LatencyHistogramTest.cpp -o "$$tmp/unit" && "$$tmp/unit"

# Use the configured integration build, including the pinned dependencies.
BUILD_DIR ?= build
full:
	cmake --build "$(BUILD_DIR)" --parallel
	ctest --test-dir "$(BUILD_DIR)" --output-on-failure --no-tests=error
