package sender

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/4upokabra/go-notify/internal/retry"
)

// Telegram sends with the Bot API's sendMessage. BaseURL is configurable so
// tests (and local runs) can point it at a fake server.
type Telegram struct {
	Client  *http.Client
	BaseURL string
	Token   string
}

func (t Telegram) Send(ctx context.Context, msg Message) error {
	if t.Token == "" {
		return retry.Permanent{Err: fmt.Errorf("telegram token is not configured")}
	}
	chatID, err := strconv.ParseInt(msg.Subscription.Target, 10, 64)
	if err != nil {
		return retry.Permanent{Err: fmt.Errorf("bad chat id %q", msg.Subscription.Target)}
	}
	body, _ := json.Marshal(map[string]any{"chat_id": chatID, "text": msg.Text()})
	url := fmt.Sprintf("%s/bot%s/sendMessage", t.BaseURL, t.Token)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return retry.Permanent{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.Client.Do(req)
	if err != nil {
		return err // network error or timeout: retry
	}
	defer resp.Body.Close()
	text, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return classify(resp.StatusCode, string(text))
}
