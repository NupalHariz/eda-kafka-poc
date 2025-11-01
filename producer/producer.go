package producer

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/IBM/sarama"
	"github.com/gin-gonic/gin"
)

type producer struct {
	kafka sarama.SyncProducer
}

type comment struct {
	Text string `json:"text"`
}

func InitProducer(kafka sarama.SyncProducer) *producer {
	return &producer{kafka: kafka}
}

func (p *producer) CreateComment(c *gin.Context) {
	var comment comment

	err := c.ShouldBindJSON(&comment)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	commentInBytes, err := json.Marshal(comment)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	p.PushCommentToQueue("comment", commentInBytes)

	c.JSON(200, gin.H{"message": "success to create comment"})
}

func (p *producer) PushCommentToQueue(topic string, message []byte) {
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(message),
	}

	partition, offset, err := p.kafka.SendMessage(msg)
	if err != nil {
		log.Printf("failed to push message to queue: %v", err)
	}

	log.Printf("Message is stored in topic(%s)/partition(%d)/offset(%d)\n", topic, partition, offset)
}
