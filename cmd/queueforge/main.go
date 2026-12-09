package main

import (
	"flag"
	"log"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	flag.Parse()

	log.Printf("queueforge: starting on %s", *addr)
}
