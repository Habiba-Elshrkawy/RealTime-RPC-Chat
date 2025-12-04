package main

import (
    "fmt"
    "log"
    "net"
    "net/rpc"
    "sync"
)

type Message struct {
    From string
    Text string
}

type ClientInfo struct {
    ID   string
    Addr string
}

type broadcastMsg struct {
    From string
    Text string
}

type Server struct {
    mu        sync.Mutex
    clients   map[string]string
    broadcast chan broadcastMsg
}

func NewServer() *Server {
    s := &Server{
        clients:   make(map[string]string),
        broadcast: make(chan broadcastMsg, 16),
    }
    go s.startBroadcaster()
    return s
}

func (s *Server) Register(ci ClientInfo, reply *bool) error {
    s.mu.Lock()
    s.clients[ci.ID] = ci.Addr
    s.mu.Unlock()

    s.broadcast <- broadcastMsg{From: ci.ID, Text: fmt.Sprintf("User %s joined", ci.ID)}
    *reply = true
    log.Printf("Registered client %s at %s\n", ci.ID, ci.Addr)
    return nil
}

func (s *Server) Unregister(ci ClientInfo, reply *bool) error {
    s.mu.Lock()
    delete(s.clients, ci.ID)
    s.mu.Unlock()

    s.broadcast <- broadcastMsg{From: ci.ID, Text: fmt.Sprintf("User %s left", ci.ID)}
    *reply = true
    log.Printf("Unregistered client %s\n", ci.ID)
    return nil
}

func (s *Server) SendMessage(msg Message, reply *bool) error {
    s.broadcast <- broadcastMsg{From: msg.From, Text: fmt.Sprintf("User %s: %s", msg.From, msg.Text)}
    *reply = true
    return nil
}

func (s *Server) startBroadcaster() {
    for bm := range s.broadcast {
        s.mu.Lock()
        clients := make(map[string]string, len(s.clients))
        for id, addr := range s.clients {
            clients[id] = addr
        }
        s.mu.Unlock()

        for id, addr := range clients {
            if id == bm.From {
                continue
            }

            go func(clientID, clientAddr string) {
                c, err := rpc.Dial("tcp", clientAddr)
                if err != nil {
                    log.Printf("Failed dialing %s at %s: %v", clientID, clientAddr, err)
                    return
                }
                defer c.Close()

                var ok bool
                err = c.Call("Client.Receive", Message{From: bm.From, Text: bm.Text}, &ok)
                if err != nil {
                    log.Printf("Error calling Receive on %s: %v", clientID, err)
                }
            }(id, addr)
        }
    }
}

func main() {
    srv := NewServer()
    err := rpc.Register(srv)
    if err != nil {
        log.Fatalf("rpc.Register error: %v", err)
    }

    l, err := net.Listen("tcp", ":1234")
    if err != nil {
        log.Fatalf("listen error: %v", err)
    }
    log.Println("Server listening on :1234")

    for {
        conn, err := l.Accept()
        if err != nil {
            log.Printf("accept error: %v", err)
            continue
        }
        go rpc.ServeConn(conn)
    }
}
