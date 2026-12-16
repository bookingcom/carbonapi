// Generate the TSDB source blocks used by the release smoke.
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	fixture "github.com/bookingcom/carbonapi/prom/cmd/promreader/testdata/release"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: generate <empty-output-directory>")
	}
	_, later, err := fixture.Write(context.Background(), os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(later.Path)
}
