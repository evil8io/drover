package rotate

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
)

const mergePatchType = "application/merge-patch+json"

func (r *rotator) secretRef() string {
	return r.cfg.Namespace + "/" + r.cfg.Secret
}

func (r *rotator) secretPath() string {
	return "/api/v1/namespaces/" + url.PathEscape(r.cfg.Namespace) + "/secrets/" + url.PathEscape(r.cfg.Secret)
}

func (r *rotator) kubeDo(ctx context.Context, method, path, contentType string, body any) (int, []byte, error) {
	bearer, err := r.kubeToken()
	if err != nil {
		return 0, nil, err
	}
	data, err := marshal(body)
	if err != nil {
		return 0, nil, err
	}
	return r.do(ctx, call{
		client:      r.cfg.KubeClient,
		method:      method,
		url:         r.cfg.Kube.String() + path,
		bearer:      bearer,
		contentType: contentType,
		body:        data,
	})
}

func (r *rotator) kubeToken() (string, error) {
	data, err := os.ReadFile(r.cfg.KubeTokenFile)
	if err != nil {
		return "", fmt.Errorf("read the ServiceAccount token: %w", err)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("the ServiceAccount token file %s is empty", r.cfg.KubeTokenFile)
	}
	return token, nil
}

// secretToken returns the token in the Secret and the resourceVersion of the
// Secret. The token is empty when the key is absent or empty.
func (r *rotator) secretToken(ctx context.Context) (_, _ string, err error) {
	ctx, end := r.step(ctx, stepSecretGet)
	var outcome string
	defer func() { end(outcome, err) }()

	status, data, err := r.kubeDo(ctx, http.MethodGet, r.secretPath(), "", nil)
	if err != nil {
		return "", "", fmt.Errorf("read the Secret %s: %w", r.secretRef(), err)
	}
	switch status {
	case http.StatusOK:
	case http.StatusNotFound:
		return "", "", fmt.Errorf("the Secret %s does not exist, and the install of drover creates it", r.secretRef())
	default:
		return "", "", fmt.Errorf("read the Secret %s: status %d", r.secretRef(), status)
	}

	var secret struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Data map[string]string `json:"data"`
	}
	if err := json.Unmarshal(data, &secret); err != nil {
		return "", "", fmt.Errorf("decode the Secret %s: %w", r.secretRef(), err)
	}

	if secret.Metadata.ResourceVersion == "" {
		return "", "", fmt.Errorf("the Secret %s has no resourceVersion", r.secretRef())
	}

	token := ""
	if encoded := secret.Data[r.cfg.Key]; encoded != "" {
		raw, decodeErr := base64.StdEncoding.DecodeString(encoded)
		if decodeErr != nil {
			return "", "", fmt.Errorf("decode the key %s of the Secret %s: %w", r.cfg.Key, r.secretRef(), decodeErr)
		}
		token = strings.TrimSpace(string(raw))
	}

	outcome = "empty"
	if token != "" {
		outcome = "present"
	}
	r.logger.InfoContext(ctx, "read the token Secret", "step", stepSecretGet, "outcome", outcome, "secret", r.secretRef())
	return token, secret.Metadata.ResourceVersion, nil
}

// patchSecret writes the token into the Secret when the Secret still has the
// resourceVersion of the read. The API server answers 409 for a merge patch
// with a metadata.resourceVersion that is not the current one. The result
// conflict is true after that answer, and the Secret is not changed.
func (r *rotator) patchSecret(ctx context.Context, token, resourceVersion string) (conflict bool, err error) {
	ctx, end := r.step(ctx, stepSecretPatch)
	outcome := outcomeOK
	defer func() { end(outcome, err) }()

	body := map[string]map[string]string{
		"metadata":   {"resourceVersion": resourceVersion},
		"stringData": {r.cfg.Key: token},
	}
	status, _, err := r.kubeDo(ctx, http.MethodPatch, r.secretPath(), mergePatchType, body)
	if err != nil {
		return false, fmt.Errorf("patch the Secret %s: %w", r.secretRef(), err)
	}
	switch status {
	case http.StatusOK:
	case http.StatusConflict:
		outcome = outcomeConflict
		r.logger.WarnContext(ctx, "another run changed the token Secret after the read", "step", stepSecretPatch,
			"outcome", outcomeConflict, "secret", r.secretRef())
		return true, nil
	default:
		return false, fmt.Errorf("patch the Secret %s: status %d", r.secretRef(), status)
	}
	r.logger.InfoContext(ctx, "patched the token Secret", "step", stepSecretPatch, "outcome", outcomeOK, "secret", r.secretRef())
	return false, nil
}
