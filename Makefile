APP_NAME="marketsub-getBNTime"

.PHONY: arm
arm:
	go env -w GOOS=linux GOARCH=arm64
	go build -o ${APP_NAME}-arm .
	go env -w GOOS=windows GOARCH=amd64

.PHONY: amd
amd:
	go env -w GOOS=linux GOARCH=amd64
	go build -o ${APP_NAME}-amd .
	go env -w GOOS=windows GOARCH=amd64

.PHONY: win
win:
	go env -w GOOS=windows GOARCH=amd64
	go build .
	
.PHONY: run
run:
	go run main.go