package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	chronexis "github.com/Alraies97/chronexis-go"
)

func main() {
	apiKey := os.Getenv("CHRONEXIS_API_KEY")
	ingestURL := os.Getenv("CHRONEXIS_INGEST_URL")

	service := chronexis.New(apiKey, ingestURL)
	handler := chronexis.Middleware(apiKey, ingestURL)(http.DefaultServeMux)

	http.HandleFunc("/crash", func(w http.ResponseWriter, r *http.Request) {
		panic("something broke")
	})
	http.HandleFunc("/healthy", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	srv := &http.Server{Addr: ":8080", Handler: handler}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	log.Println("listening on :8080")

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	srv.Shutdown(ctx)
	service.Flush(ctx)
	log.Println("shut down cleanly")
}
