.PHONY: test race lint vuln check ui

test:
	go test ./... -count=1

race:
	go test ./... -race -count=1

lint:
	go vet ./...
	go run honnef.co/go/tools/cmd/staticcheck@2025.1.1 ./...

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@v1.1.4 ./...

check: lint race vuln

ui:
	cd ui && npm ci && npm run build
