help:		## Show this help.
	@sed -ne '/@sed/!s/## //p' $(MAKEFILE_LIST)

.PHONY: develop
develop:	## Install the package in development mode.
	# uv reads the package indexes from pyproject.toml; maturin and pip do not.
	uv pip install -r pyproject.toml --extra tests --extra dev --extra embeddings
	maturin develop

.PHONY: format
format:		## Format the code.
	cargo fmt
	ruff format python

.PHONY: check
check:		## Check formatting and lints.
	cargo fmt --check
	ruff format --check python
	cargo clippy
	ruff check python

.PHONY: fix
fix:		## Fix python lints
	ruff check python --fix

.PHONY: typecheck
typecheck:	## Run type checking with pyright.
	pyright

.PHONY: doctest
doctest:	## Run documentation tests.
	pytest --doctest-modules python/lancedb

.PHONY: test
test:		## Run tests.
	pytest python/tests -vv --durations=10 -m "not slow and not s3_test"

.PHONY: clean
clean:
	rm -rf data
