package modelcatalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"unicode"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

const (
	maxBody     = 4 << 20
	maxModels   = 2000
	maxPages    = 20
	anthropicV  = "2023-06-01"
	listPageCap = "1000"
)

var errRedirect = errors.New("redirects are not followed")

func (c *Catalog) discover(ctx context.Context, name string, ep config.ModelEndpoint) ([]config.EndpointModel, error) {
	// The same check as config load, before any request.
	base, err := egress.CheckEndpointURL(ep.EffectiveBaseURL())
	if err != nil {
		return nil, fmt.Errorf("endpoint %q: base_url: %w", name, err)
	}
	cred := config.EndpointSecret(c.namespace, name, ep)
	ref := cred.Secret
	key, annotations, err := c.secrets.GetSecretWithAnnotations(ctx, ref.Namespace, ref.Secret, ref.Key)
	if err != nil {
		return nil, fmt.Errorf("endpoint %q: read API key: %w", name, err)
	}
	if c.bridgeNS != "" && !kube.SecretAllows(annotations, c.bridgeNS, cred.Hosts[0]) {
		return nil, fmt.Errorf("endpoint %q: secret %s/%s does not allow namespace %q and host %q (annotations %s, %s)",
			name, ref.Namespace, ref.Secret, c.bridgeNS, cred.Hosts[0], kube.AllowedNamespacesAnnotation, kube.AllowedHostsAnnotation)
	}
	key = strings.TrimSpace(key)
	if key == "" || strings.ContainsAny(key, "\r\n\x00") {
		return nil, fmt.Errorf("endpoint %q: API key in secret %s/%s key %q is empty or malformed", name, ref.Namespace, ref.Secret, ref.Key)
	}
	f := fetcher{c: c, name: name, base: base, header: cred.Header, value: cred.Prefix + key}
	if ep.Type == agentapi.EndpointAnthropic {
		f.extra = map[string]string{"anthropic-version": anthropicV}
	}

	var models []config.EndpointModel
	switch ep.Type {
	case agentapi.EndpointOpenAIResponses, agentapi.EndpointOpenAIChat:
		models, err = f.openai(ctx)
	case agentapi.EndpointAnthropic:
		models, err = f.anthropic(ctx)
	case agentapi.EndpointGoogle:
		models, err = f.google(ctx)
	default:
		err = fmt.Errorf("endpoint %q: unsupported type %q", name, ep.Type)
	}
	if err != nil {
		return nil, err
	}
	return finish(models, ep.Include), nil
}

// finish filters by include globs, drops empty, repeated and unsafe ids and
// caps the list.
func finish(models []config.EndpointModel, include []string) []config.EndpointModel {
	out := models[:0]
	seen := map[string]bool{}
	for _, m := range models {
		if m.ID == "" || seen[m.ID] || agentapi.ValidateModel(m.ID) != nil || strings.ContainsFunc(m.Label, unicode.IsControl) {
			continue
		}
		if len(include) > 0 && !slices.ContainsFunc(include, func(g string) bool {
			ok, _ := path.Match(g, m.ID)
			return ok
		}) {
			continue
		}
		seen[m.ID] = true
		out = append(out, m)
	}
	if len(out) > maxModels {
		out = out[:maxModels]
	}
	return slices.Clip(out)
}

type fetcher struct {
	c      *Catalog
	name   string
	base   *url.URL
	header string
	value  string
	extra  map[string]string
}

// get's errors name the endpoint, host, path and status only, never the key.
func (f fetcher) get(ctx context.Context, suffix string, query url.Values, out any) error {
	u := *f.base
	u.Path = strings.TrimRight(u.Path, "/") + suffix
	u.RawPath = ""
	u.RawQuery = query.Encode()
	where := fmt.Sprintf("endpoint %q: GET https://%s%s", f.name, u.Host, u.Path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return fmt.Errorf("%s: build request", where)
	}
	req.Header.Set(f.header, f.value)
	req.Header.Set("Accept", "application/json")
	for k, v := range f.extra {
		req.Header.Set(k, v)
	}
	resp, err := f.c.client.Do(req)
	if err != nil {
		if ue, ok := errors.AsType[*url.Error](err); ok {
			err = ue.Err
		}
		return fmt.Errorf("%s: %w", where, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxBody))
		return fmt.Errorf("%s: status %d", where, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return fmt.Errorf("%s: read body: %w", where, err)
	}
	if len(body) > maxBody {
		return fmt.Errorf("%s: response exceeds %d bytes", where, maxBody)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%s: response is not a model list", where)
	}
	return nil
}

func (f fetcher) openai(ctx context.Context) ([]config.EndpointModel, error) {
	var resp struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := f.get(ctx, "/models", nil, &resp); err != nil {
		return nil, err
	}
	out := make([]config.EndpointModel, 0, len(resp.Data))
	for _, m := range resp.Data {
		out = append(out, config.EndpointModel{ID: m.ID})
	}
	return out, nil
}

func (f fetcher) anthropic(ctx context.Context) ([]config.EndpointModel, error) {
	var out []config.EndpointModel
	after := ""
	for range maxPages {
		q := url.Values{"limit": {listPageCap}}
		if after != "" {
			q.Set("after_id", after)
		}
		var resp struct {
			Data []struct {
				ID          string `json:"id"`
				DisplayName string `json:"display_name"`
			} `json:"data"`
			HasMore bool   `json:"has_more"`
			LastID  string `json:"last_id"`
		}
		if err := f.get(ctx, "/v1/models", q, &resp); err != nil {
			return nil, err
		}
		for _, m := range resp.Data {
			out = append(out, config.EndpointModel{ID: m.ID, Label: m.DisplayName})
		}
		if !resp.HasMore || resp.LastID == "" || resp.LastID == after {
			break
		}
		after = resp.LastID
	}
	return out, nil
}

func (f fetcher) google(ctx context.Context) ([]config.EndpointModel, error) {
	var out []config.EndpointModel
	token := ""
	for range maxPages {
		q := url.Values{"pageSize": {listPageCap}}
		if token != "" {
			q.Set("pageToken", token)
		}
		var resp struct {
			Models []struct {
				Name                       string   `json:"name"`
				DisplayName                string   `json:"displayName"`
				SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
			} `json:"models"`
			NextPageToken string `json:"nextPageToken"`
		}
		if err := f.get(ctx, "/models", q, &resp); err != nil {
			return nil, err
		}
		for _, m := range resp.Models {
			if !slices.Contains(m.SupportedGenerationMethods, "generateContent") {
				continue
			}
			out = append(out, config.EndpointModel{ID: strings.TrimPrefix(m.Name, "models/"), Label: m.DisplayName})
		}
		if resp.NextPageToken == "" || resp.NextPageToken == token {
			break
		}
		token = resp.NextPageToken
	}
	return out, nil
}
