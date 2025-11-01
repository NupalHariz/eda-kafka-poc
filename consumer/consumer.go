package consumer

import (
	"context"
	"log"

	"github.com/IBM/sarama"
)

type consumer struct {
	worker sarama.Consumer
}

func InitConsumer(worker sarama.Consumer) *consumer {
	return &consumer{worker: worker}
}

func (c *consumer) ListenTopicComment(ctx context.Context) {
	topic := "comment"
	consumer, err := c.worker.ConsumePartition(topic, 0, sarama.OffsetOldest)
	if err != nil {
		panic(err)
	}

	log.Printf("Start Consumer")

	defer func() {
		if err := consumer.Close(); err != nil {
			panic(err)
		}

		if err := c.worker.Close(); err != nil {
			panic(err)
		}
	}()

	for {
		select {
		case err := <-consumer.Errors():
			log.Printf("Error occured when consume message: %v", err)
		case msg := <-consumer.Messages():
			log.Printf("Received message: | Topic(%s) | Message(%s) \n", string(msg.Topic), string(msg.Value))
		case <-ctx.Done():
			log.Println("Consumer shutting down")
			return
		}
	}

}
