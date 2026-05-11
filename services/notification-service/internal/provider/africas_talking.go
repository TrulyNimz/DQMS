package provider

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type AfricasTalking struct {
	apiKey   string
	username string
	from     string
	client   *http.Client
}

func NewAfricasTalking(apiKey, username, from string) *AfricasTalking {
	return &AfricasTalking{
		apiKey:   apiKey,
		username: username,
		from:     from,
		client:   &http.Client{Timeout: 10 * time.Second},
	}
}

func (p *AfricasTalking) Name() string { return "africas_talking" }

func (p *AfricasTalking) HealthCheck(ctx context.Context) error {
	req, _ := http.NewRequestWithContext(ctx, "GET",
		"https://api.africastalking.com/version1/user?username="+p.username, nil)
	req.Header.Set("apiKey", p.apiKey)
	req.Header.Set("Accept", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check status: %d", resp.StatusCode)
	}
	return nil
}

func (p *AfricasTalking) Send(ctx context.Context, msg SMSMessage) error {
	data := url.Values{}
	data.Set("username", p.username)
	data.Set("to", msg.To)
	data.Set("message", msg.Body)
	if p.from != "" {
		data.Set("from", p.from)
	}

	req, err := http.NewRequestWithContext(ctx, "POST",
		"https://api.africastalking.com/version1/messaging",
		strings.NewReader(data.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("apiKey", p.apiKey)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("send SMS: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("AT error %d: %s", resp.StatusCode, string(body))
	}
	return nil
}
