// Command echo answers the Gossip Glomers "echo" workload (challenge 1):
// every echo request is returned with its payload unchanged.
package main

import (
	"log"

	"github.com/Tuhin-SnapD/commitlog/internal/maelstrom"
)

func main() {
	n := maelstrom.New()
	n.On("echo", func(req maelstrom.Body) maelstrom.Body {
		return maelstrom.Body{"type": "echo_ok", "echo": req["echo"]}
	})
	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
