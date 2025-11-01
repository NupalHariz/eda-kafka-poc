package kafka

import "github.com/IBM/sarama"

var (
	brokersUrl = []string{"127.0.0.1:29092"}
)

func ConnectProducer() (sarama.SyncProducer){
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5
	config.Consumer.Return.Errors = true

	prodConn, err := sarama.NewSyncProducer(brokersUrl, config)
	if err != nil {
		panic(err)
	}

	return prodConn
}

func ConnectConsumer() (sarama.Consumer){
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true

	consumerConn, err := sarama.NewConsumer(brokersUrl, config)
	if err != nil {
		panic(err)
	}

	return consumerConn
}

