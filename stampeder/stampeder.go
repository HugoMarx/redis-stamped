package stampeder

import (
	"bufio"
	"fmt"
	"net/http"
	"os"
	"sync"
)

var (
	waitGroup    sync.WaitGroup
	starter      = make(chan struct{})
	releaseReady = make(chan struct{})
)

func LoadWaitGroup(count int) {
	for range count {
		waitGroup.Go(
			func() {
				<-starter
				_, err := http.Get("http://localhost:8080/data?foo=bar&baz=hello")
				if err != nil {
					fmt.Println(err.Error())
				}
			},
		)
	}
	fmt.Printf("Ready to release %d concurent requests", count)
	close(releaseReady)
	waitGroup.Wait()
}

func Release() {
	r := bufio.NewReader(os.Stdin)
	<-releaseReady
	fmt.Println("\nPress enter to release")
	input, err := r.ReadString('\n')
	if err != nil {
		panic(err.Error())
	}

	if input == "\n" {
		close(starter)
	}
}
