package main

import (
	"container/list"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

// queue — одна именованная очередь: накопленные сообщения и получатели, ждущие
// сообщение, в порядке их обращения. Непуст всегда только один из двух списков.
type queue struct {
	messages []string
	waiters  *list.List // chan string на каждого ждущего
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func newBroker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func (b *broker) at(name string) *queue {
	q := b.queues[name]
	if q == nil {
		q = &queue{waiters: list.New()}
		b.queues[name] = q
	}
	return q
}

// deliver отдаёт сообщение первому ждущему получателю, а если таких нет — копит его.
// Вызывается под mu.
func (b *broker) deliver(name, msg string) {
	q := b.at(name)
	if e := q.waiters.Front(); e != nil {
		q.waiters.Remove(e)
		e.Value.(chan string) <- msg
		return
	}
	q.messages = append(q.messages, msg)
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deliver(name, msg)
}

func (b *broker) take(name string, timeout time.Duration, done <-chan struct{}) (string, bool) {
	b.mu.Lock()
	q := b.at(name)
	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		b.mu.Unlock()
		return msg, true
	}
	if timeout == 0 {
		b.mu.Unlock()
		return "", false
	}

	ch := make(chan string, 1)
	e := q.waiters.PushBack(ch)
	b.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	case <-time.After(timeout):
		b.mu.Lock()
		defer b.mu.Unlock()
		// На стыке с deliver сообщение могло уже уйти в ch — тогда отдаём его клиенту.
		if msg, ok := pull(ch); ok {
			return msg, true
		}
		q.waiters.Remove(e)
		return "", false
	case <-done:
		b.mu.Lock()
		defer b.mu.Unlock()
		// Клиент отключился: уже назначенное сообщение возвращаем в очередь, чтобы не потерять.
		if msg, ok := pull(ch); ok {
			b.deliver(name, msg)
		} else {
			q.waiters.Remove(e)
		}
		return "", false
	}
}

func pull(ch chan string) (string, bool) {
	select {
	case msg := <-ch:
		return msg, true
	default:
		return "", false
	}
}

func main() {
	if len(os.Args) < 2 {
		os.Stderr.WriteString("usage: " + os.Args[0] + " <port>\n")
		os.Exit(1)
	}

	b := newBroker()
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Path[1:]
		if name == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch r.Method {
		case http.MethodPut:
			v, ok := r.URL.Query()["v"]
			if !ok {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			b.put(name, v[0])
		case http.MethodGet:
			timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
			msg, ok := b.take(name, time.Duration(timeout)*time.Second, r.Context().Done())
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Write([]byte(msg))
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	if err := http.ListenAndServe(":"+os.Args[1], nil); err != nil {
		os.Stderr.WriteString(err.Error() + "\n")
		os.Exit(1)
	}
}
