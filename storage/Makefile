# storage/ helper targets (run from commerce-ml-platform/storage)
PY ?= python
CMAKE ?= cmake
BUILD ?= lsmkv/build
JOBS ?= 4

.PHONY: lsm test-engine test-py test bench clean

lsm:           ## build the LSM engine + liblsmkv_c.so (needs g++ >= 9, cmake; GoogleTest is fetched if missing)
	$(CMAKE) -S lsmkv -B $(BUILD) -DCMAKE_BUILD_TYPE=Release
	$(CMAKE) --build $(BUILD) -j$(JOBS)

test-engine: lsm
	$(CMAKE) --build $(BUILD) --target test -- ARGS=--output-on-failure

test-py: lsm
	cd .. && LSMKV_LIB=$(abspath $(BUILD))/liblsmkv_c.so PYTHONPATH=recsys:storage $(PY) -m pytest --capture=sys -q storage/tests

test: test-engine test-py

bench: lsm
	cd .. && PYTHONPATH=storage $(PY) storage/bench/bench_feature_store.py --pairs 2000000 --requests 5000
	cd lsmkv && bash scripts/run_bench.sh

clean:
	rm -rf lsmkv/build lsmkv/build-asan results
