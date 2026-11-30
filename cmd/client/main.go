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
	fmt.Println("Starting Peril client...")
	const connectionURL = "amqp://guest:guest@localhost:5672/"
	conn, err := amqp.Dial(connectionURL)
	if err != nil {
		log.Fatalf("could not connect to RabbitMQ: %v", err)
	}
	defer conn.Close()
	fmt.Println("Successful connection to RabbitMQ on", connectionURL)
	fmt.Println()

	publishCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not create new RabbitMQ channel: %v", err)
	}
	defer publishCh.Close()

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Fatalf("could not set client username: %v", err)
	}

	gamestate := gamelogic.NewGameState(username)

	pauseQueueName := fmt.Sprintf("%s.%s", routing.PauseKey, username)

	moveQueueName := fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, username)
	moveQueueRoutingKey := fmt.Sprintf("%s.*", routing.ArmyMovesPrefix)

	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilDirect, pauseQueueName, routing.PauseKey, pubsub.Transient, handlerPause(gamestate))
	if err != nil {
		log.Fatalf("could not subscribe to pause: %v", err)
	}

	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilTopic, moveQueueName, moveQueueRoutingKey, pubsub.Transient, handlerMove(gamestate, publishCh))
	if err != nil {
		log.Fatalf("could not subscribe to move: %v", err)
	}
	warBindingKey := routing.WarRecognitionsPrefix + ".*"
	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilTopic, "war", warBindingKey, pubsub.Durable, handlerWar(gamestate))
	if err != nil {
		log.Fatalf("could not subscribe to war: %v", err)
	}
InfiniteLoop:
	for {
		input := gamelogic.GetInput()
		if len(input) == 0 {
			continue
		}
		switch input[0] {
		case "spawn":
			err = gamestate.CommandSpawn(input)
			if err != nil {
				log.Printf("failed to spawn unit: %v", err)
			}
		case "move":
			armyMove, err := gamestate.CommandMove(input)
			if err != nil {
				log.Printf("failed to move unit: %v", err)
			} else {
				err = pubsub.PublishJSON(publishCh, routing.ExchangePerilTopic, moveQueueName, armyMove)
				if err != nil {
					log.Printf("failed to publish move message: %v", err)
					continue
				}
				fmt.Println("Moved unit successfully", armyMove.ToLocation)
			}
		case "status":
			gamestate.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			fmt.Println("Spamming not allowed yet!")
		case "quit":
			gamelogic.PrintQuit()
			break InfiniteLoop
		default:
			fmt.Println("Invalid command")
		}

	}

}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	return func(ps routing.PlayingState) pubsub.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
		return pubsub.Ack
	}
}

func handlerMove(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AckType {
	return func(move gamelogic.ArmyMove) pubsub.AckType {
		defer fmt.Print("> ")
		warKey := fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, gs.GetUsername())
		moveOutcome := gs.HandleMove(move)

		switch moveOutcome {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			err := pubsub.PublishJSON(ch, routing.ExchangePerilTopic, warKey, gamelogic.RecognitionOfWar{
				Attacker: move.Player,
				Defender: gs.GetPlayerSnap(),
			})
			if err != nil {
				log.Printf("failed to publish war recognition: %v", err)
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.MoveOutcomeSamePlayer:
			return pubsub.NackDiscard
		default:
			return pubsub.NackDiscard
		}
	}
}

func handlerWar(gs *gamelogic.GameState) func(gamelogic.RecognitionOfWar) pubsub.AckType {
	return func(rw gamelogic.RecognitionOfWar) pubsub.AckType {
		defer fmt.Print("> ")
		outcome, _, _ := gs.HandleWar(rw)
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon, gamelogic.WarOutcomeDraw:
			return pubsub.Ack
		default:
			fmt.Printf("error: unknown war outcome %v\n", outcome)
			return pubsub.NackDiscard
		}

	}

}

// signalChan := make(chan os.Signal, 1)
// signal.Notify(signalChan, os.Interrupt)
// <-signalChan
// fmt.Println("Exiting client and closing the connection on", connectionURL)
