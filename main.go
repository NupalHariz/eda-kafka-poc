package main

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/NupalHariz/eda-kafka-poc/consumer"
	"github.com/NupalHariz/eda-kafka-poc/kafka"
	"github.com/NupalHariz/eda-kafka-poc/producer"

	"github.com/gin-gonic/gin"
)

func main() {
	r := gin.Default()

	prodConn := kafka.ConnectProducer()
	consConn := kafka.ConnectConsumer()

	prod := producer.InitProducer(prodConn)
	cons := consumer.InitConsumer(consConn)

	r.POST("/comments", prod.CreateComment)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		cons.ListenTopicComment(ctx)
	}()

	srv := &http.Server{Addr: ":8080", Handler: r}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("http server error: %v", err)
		}
		stop()
	}()

	<-ctx.Done()
	log.Print("shutting down...")

	srv.Shutdown(context.Background())
}
