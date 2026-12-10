// Утилита генерации upload JWT для проверки /upload.
//
//	go run ./cmd/generate_token -secret <SECRET> -ttl 1800 -max-mb 2.5
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/mxbillx/wsync-transcoder/internal/upload_jwt"
)

func main() {
	secret := flag.String("secret", "", "HMAC-секрет, тот же, что UPLOAD_SECRET сервиса")
	ttlSec := flag.Int64("ttl", 1800, "время жизни токена в секундах")
	maxMB := flag.Float64("max-mb", 10, "лимит размера загрузки в мегабайтах (можно дробный)")
	flag.Parse()

	if *secret == "" {
		fmt.Fprintln(os.Stderr, "usage: generate_token -secret <SECRET> [-ttl SEC] [-max-mb MB]")
		os.Exit(2)
	}

	token, err := upload_jwt.GenerateUploadToken(*secret, int64(*maxMB*(1<<20)), time.Duration(*ttlSec)*time.Second)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	fmt.Println(token)
}
