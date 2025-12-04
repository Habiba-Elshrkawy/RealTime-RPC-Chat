package main

import (
    "bufio"
    "flag"
    "fmt"
    "log"
    "net"
    "net/rpc"
    "os"
    "os/signal"
    "syscall"
)

type Message struct {
    From string
    Text string
}

type ClientInfo struct {
    ID   string
    Addr string
}

type Client struct {
    ID string
}

func (c *Client) Receive(msg Message, reply *bool) error {
    fmt.Println(msg.Text)
    *reply = true
    return nil
}

func main() {
    id := flag.String("id", "guest", "client id")
    port := flag.Int("port", 6001, "port for local rpc listener")
    serverAddr := flag.String("server", "127.0.0.1:1234", "server rpc address")
    flag.Parse()

    clientRPC := new(Client)
    clientRPC.ID = *id
    err := rpc.Register(clientRPC)
    if err != nil {
        log.Fatalf("rpc.Register error: %v", err)
    }

    listenAddr := fmt.Sprintf("127.0.0.1:%d", *port)
    l, err := net.Listen("tcp", listenAddr)
    if err != nil {
        log.Fatalf("client listen error: %v", err)
    }
    log.Printf("Client %s listening on %s\n", *id, listenAddr)

    go func() {
        for {
            conn, err := l.Accept()
            if err != nil {
                log.Printf("client accept error: %v", err)
                continue
            }
            go rpc.ServeConn(conn)
        }
    }()

    srv, err := rpc.Dial("tcp", *serverAddr)
    if err != nil {
        log.Fatalf("Failed to dial server: %v", err)
    }
    defer srv.Close()

    var ok bool
    ci := ClientInfo{ID: *id, Addr: listenAddr}
    err = srv.Call("Server.Register", ci, &ok)
    if err != nil {
        log.Fatalf("Register failed: %v", err)
    }

    sigc := make(chan os.Signal, 1)
    signal.Notify(sigc, syscall.SIGINT, syscall.SIGTERM)
    go func() {
        <-sigc
        log.Println("Shutting down...")
        srv.Call("Server.Unregister", ci, &ok)
        os.Exit(0)
    }()

    scanner := bufio.NewScanner(os.Stdin)
    fmt.Println("Type message and press Enter:")
    for scanner.Scan() {
        text := scanner.Text()
        if text == "" {
            continue
        }
        msg := Message{From: *id, Text: text}
        srv.Call("Server.SendMessage", msg, &ok)
    }
}
