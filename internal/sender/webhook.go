package sender

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"

	"github.com/4upokabra/go-notify/internal/retry"
)

// Webhook POSTs JSON to the subscriber's URL, signed with HMAC-SHA256 so the
// receiver can check the request came from us and was not altered.
type Webhook struct {
	Client *http.Client
	Secret string
}

type webhookPayload struct {
	SubscriptionID string `json:"subscription_id"`
	EventID        string `json:"event_id"`
	EventType      string `json:"event_type"`
	VideoID        string `json:"video_id"`
	Text           string `json:"text"`
}

func Sign(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func (w Webhook) Send(ctx context.Context, msg Message) error {
	body, _ := json.Marshal(webhookPayload{
		SubscriptionID: msg.Subscription.ID,
		EventID:        msg.Event.EventID,
		EventType:      msg.Event.EventType,
		VideoID:        msg.Event.VideoID,
		Text:           msg.Text(),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, msg.Subscription.Target, bytes.NewReader(body))
	if err != nil {
		return retry.Permanent{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", Sign(w.Secret, body))
	// The receiver can use it to drop duplicates: delivery is at-least-once.
	req.Header.Set("Idempotency-Key", msg.Event.EventID+":"+msg.Subscription.ID)
	resp, err := w.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	text, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return classify(resp.StatusCode, string(text))
}
