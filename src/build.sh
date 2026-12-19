set -eu
root="$PWD/.cache"
mkdir -p "$root/image"
cd "$root"
if [ ! -x go/bin/go ]; then
  curl --fail --silent --show-error -L --retry 3 https://go.dev/dl/go1.27.5.darwin-arm64.tar.gz -o go.tar.gz
  echo 'fc3e42ad253316ca380b8c79650e5949a2070035240bcba14020400eef19d2b0  go.tar.gz' | shasum -a 256 -c -
  tar -xzf go.tar.gz
fi
export PATH="$root/go/bin:$PATH" GOPATH="$root/gopath" GOCACHE="$root/gocache" GOPROXY=https://proxy.golang.org
mod=github.com/minio/minio@v0.0.0-20260212201848-7aac2a2c5b7c
go mod download "$mod"
cd "$GOPATH/pkg/mod/$mod"
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -p 4 -trimpath -ldflags="-s -w" -o "$root/image/minio" .
