// Command uniqid answers the Gossip Glomers "unique-ids" workload (challenge
// 2): a node ID plus a per-node counter, which stays unique and available
// under any partition because no coordination happens at all.
package main

import (
	"fmt"
	"log"
	"sync/atomic"

	"github.com/Tuhin-SnapD/commitlog/internal/maelstrom"
)

func main() {
	n := maelstrom.New()
	var counter atomic.Int64
	n.On("generate", func(req maelstrom.Body) maelstrom.Body {
		return maelstrom.Body{
			"type": "generate_ok",
			"id":   fmt.Sprintf("%s-%d", n.ID, counter.Add(1)),
		}
	})
	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
