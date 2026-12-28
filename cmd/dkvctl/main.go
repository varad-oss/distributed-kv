// Command dkvctl is a command-line client.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/varad-oss/distributed-kv/client"
)

const usage = `usage: dkvctl [-endpoints host:port,...] [-timeout 10s] command

  get KEY
  put KEY VALUE        use - to read the value from stdin
  cas KEY VERSION VAL  write only if KEY is at VERSION (0: must not exist)
  del KEY
  scan [PREFIX]
  status
  ready                exit 0 if every endpoint knows a leader
`

func main() {
	endpoints := flag.String("endpoints", "localhost:8001,localhost:8002,localhost:8003", "nodes to contact")
	timeout := flag.Duration("timeout", 10*time.Second, "overall deadline")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := run(ctx, strings.Split(*endpoints, ","), flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, "dkvctl:", err)
		os.Exit(1)
	}
}

func value(arg string) ([]byte, error) {
	if arg == "-" {
		return io.ReadAll(os.Stdin)
	}
	return []byte(arg), nil
}

func run(ctx context.Context, endpoints, args []string) error {
	c := client.New(endpoints...)
	switch {
	case len(args) == 2 && args[0] == "get":
		it, err := c.Get(ctx, args[1])
		if err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "version %d\n", it.Version)
		_, err = os.Stdout.Write(append(it.Value, '\n'))
		return err
	case len(args) == 3 && args[0] == "put":
		v, err := value(args[2])
		if err != nil {
			return err
		}
		ver, err := c.Put(ctx, args[1], v)
		if err == nil {
			fmt.Println("version", ver)
		}
		return err
	case len(args) == 4 && args[0] == "cas":
		var want uint64
		if _, err := fmt.Sscan(args[2], &want); err != nil {
			return fmt.Errorf("bad version %q", args[2])
		}
		v, err := value(args[3])
		if err != nil {
			return err
		}
		ver, err := c.PutIf(ctx, args[1], v, want)
		if err == nil {
			fmt.Println("version", ver)
		}
		return err
	case len(args) == 2 && args[0] == "del":
		return c.Delete(ctx, args[1])
	case len(args) >= 1 && len(args) <= 2 && args[0] == "scan":
		prefix, after := strings.Join(args[1:], ""), ""
		for more := true; more; {
			items, m, err := c.Scan(ctx, prefix, after, 500)
			if err != nil {
				return err
			}
			for _, it := range items {
				fmt.Printf("%s\t%d\t%q\n", it.Key, it.Version, it.Value)
				after = it.Key
			}
			more = m
		}
		return nil
	case len(args) == 1 && args[0] == "ready":
		h := http.Client{Timeout: 2 * time.Second}
		for _, e := range endpoints {
			resp, err := h.Get("http://" + e + "/readyz")
			if err != nil {
				return err
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("%s: not ready", e)
			}
		}
		return nil
	case len(args) == 1 && args[0] == "status":
		h := http.Client{Timeout: 2 * time.Second}
		for _, e := range endpoints {
			resp, err := h.Get("http://" + e + "/v1/status")
			if err != nil {
				fmt.Printf("%s: unreachable\n", e)
				continue
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			fmt.Printf("%s: %s", e, b)
		}
		return nil
	}
	fmt.Fprint(os.Stderr, usage)
	return errors.New("bad arguments")
}
