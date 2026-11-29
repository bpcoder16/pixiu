GO ?= go

.PHONY: test test-race

test:
	$(GO) test ./...
	$(GO) test -tags=with_openapi ./infra/ginx

test-race:
	$(GO) test -race ./...
	$(GO) test -race -tags=with_openapi ./infra/ginx
