package docker

import (
	"context"
	"fmt"
	"net"
	"strconv"
)

type Adder interface {
	Add(ctx context.Context, service string, peers []Peer) error
}

func Spawn(ctx context.Context, adder Adder, prefix string, count int) ([]Peer, error) {
	peers := make([]Peer, 0, count)

	for number := 1; number <= count; number++ {
		id := prefix + strconv.Itoa(number)
		peers = append(peers, Peer{ID: id, Addr: net.JoinHostPort(id, PeerPort)})
	}

	for _, peer := range peers {
		if err := adder.Add(ctx, peer.ID, peers); err != nil {
			return nil, fmt.Errorf("start %s: %w", peer.ID, err)
		}
	}

	return peers, nil
}
