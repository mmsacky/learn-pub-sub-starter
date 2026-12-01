package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril server...")

	const connectionURL = "amqp://guest:guest@localhost:5672/"
	connection, err := amqp.Dial(connectionURL)
	if err != nil {
		log.Fatalf("could not connect to RabbitMQ: %v", err)
	}
	defer connection.Close()
	fmt.Println("Successful connection to RabbitMQ on", connectionURL)

	publishCh, err := connection.Channel()
	if err != nil {
		log.Fatalf("could not create new RabbitMQ channel: %v", err)
	}
	defer publishCh.Close()

	err = pubsub.SubscribeGob(connection, routing.ExchangePerilTopic, routing.GameLogSlug, fmt.Sprintf("%s.*", routing.GameLogSlug), pubsub.Durable, handlerGameLogs())
	if err != nil {
		log.Fatalf("could not subscribe to game logs: %v", err)
	}

	fmt.Println()
	gamelogic.PrintServerHelp()
InfiniteLoop:
	for {
		input := gamelogic.GetInput()
		if len(input) == 0 {
			continue
		}
		switch input[0] {
		case "pause":
			fmt.Println("Publisher is sending a pause message..")
			err = pubsub.PublishJSON(publishCh, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: true})
			if err != nil {
				log.Printf("failed to publish pause message: %v", err)
			}
		case "resume":
			fmt.Println("Publisher is sending a resume message..")
			err = pubsub.PublishJSON(publishCh, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: false})
			if err != nil {
				log.Printf("failed to publish resume message: %v", err)
			}
		case "quit":
			fmt.Println("Exiting the game..")
			break InfiniteLoop
		default:
			fmt.Println("Invalid command")
		}

	}
	fmt.Println("Shutting down program and closing the connection on", connectionURL)

}

func handlerGameLogs() func(routing.GameLog) pubsub.AckType {
	return func(gamelog routing.GameLog) pubsub.AckType {
		defer fmt.Print("> ")
		err := gamelogic.WriteLog(gamelog)
		if err != nil {
			return pubsub.NackRequeue
		}
		return pubsub.Ack
	}
}
