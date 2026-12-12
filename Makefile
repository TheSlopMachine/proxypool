PACKAGE ?= ./...
PATHS ?= .

MUTATION_PACKAGES ?=
MUTATION_DIFF ?=
MUTATION_DRY_RUN ?=
MUTATION_TEST_SELECTION ?=
MUTATION_THRESHOLD ?=
MUTATION_STATUSES ?=
MUTATION_DIFF_STATUSES ?=
MUTATION_MUTANT ?=
MUTATION_OUTPUT ?=
export MUTATION_PACKAGES MUTATION_DIFF MUTATION_DRY_RUN MUTATION_TEST_SELECTION MUTATION_THRESHOLD MUTATION_STATUSES MUTATION_DIFF_STATUSES MUTATION_MUTANT MUTATION_OUTPUT

.PHONY: go-vet go-test go-test-race go-fmt go-fmt-check go-tidy mutation-test check-go

go-vet:
	go vet $(PACKAGE)
	GOOS=linux go vet $(PACKAGE)
	GOOS=darwin go vet $(PACKAGE)
	GOOS=freebsd go vet $(PACKAGE)
	GOOS=windows go vet $(PACKAGE)
	cd scripts && GOWORK=off go vet ./...

go-test:
	go test -count=1 $(PACKAGE)

go-test-race:
	go test -count=1 -race $(PACKAGE)

go-fmt:
	gofmt -w $(PATHS)

go-fmt-check:
	@unformatted="$$(gofmt -l $(PATHS))"; \
	if [ -n "$$unformatted" ]; then echo "Files need gofmt:"; echo "$$unformatted"; exit 1; fi

go-tidy:
	go mod tidy
	cd scripts && GOWORK=off go mod tidy

mutation-test:
	@cd scripts && GOWORK=off go run ./mutation

check-go: go-fmt-check go-vet go-test
	cd scripts && GOWORK=off go test ./...
