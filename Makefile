.PHONY: vet test build clean

GOPRIVATE ?= github.com/zefzhou/*
GOTOOLCHAIN ?= local

vet:
	GOTOOLCHAIN=$(GOTOOLCHAIN) go vet ./...

test:
	GOTOOLCHAIN=$(GOTOOLCHAIN) go test -race -count=1 ./...

build:
	GOTOOLCHAIN=$(GOTOOLCHAIN) GOPRIVATE=$(GOPRIVATE) CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/meme-radar .

clean:
	rm -rf bin/ coverage.out
